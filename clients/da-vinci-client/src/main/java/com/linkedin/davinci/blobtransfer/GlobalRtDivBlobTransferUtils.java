package com.linkedin.davinci.blobtransfer;

import com.linkedin.davinci.kafka.consumer.LeaderFollowerStoreIngestionTask;
import com.linkedin.davinci.storage.StorageMetadataService;
import com.linkedin.davinci.storage.chunking.ChunkingUtils;
import com.linkedin.davinci.store.StorageEngine;
import com.linkedin.davinci.store.record.ValueRecord;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.serialization.avro.ChunkedKeySuffixSerializer;
import com.linkedin.venice.serializer.AvroSpecificDeserializer;
import com.linkedin.venice.storage.protocol.ChunkedKeySuffix;
import com.linkedin.venice.storage.protocol.ChunkedValueManifest;
import com.linkedin.venice.utils.ByteUtils;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * Moves a partition's Global RT DIV state alongside a blob transfer.
 *
 * <p>Global RT DIV state (producer states paired with the RT position they are valid at) lives in the store version's
 * metadata partition, outside the data partition that blob transfer ships. A receiver must therefore drop any local
 * state it held for the partition and adopt the donor's state, otherwise a later promotion would pair the restored
 * data with producer state from an unrelated, older lineage.
 *
 * <p>Each per-broker state is stored as a top-level record under the non-chunked key; when chunked, that record is a
 * {@link ChunkedValueManifest} referencing chunk records under their own keys.
 */
public final class GlobalRtDivBlobTransferUtils {
  private static final Logger LOGGER = LogManager.getLogger(GlobalRtDivBlobTransferUtils.class);

  private static final ChunkedKeySuffixSerializer CHUNKED_KEY_SUFFIX_SERIALIZER = new ChunkedKeySuffixSerializer();
  private static final AvroSpecificDeserializer<ChunkedKeySuffix> CHUNKED_KEY_SUFFIX_DESERIALIZER =
      new AvroSpecificDeserializer<>(new SpecificDatumReader<>(ChunkedKeySuffix.class));

  private GlobalRtDivBlobTransferUtils() {
  }

  /**
   * Mirrors the version-level activation used by ingestion: Global RT DIV only applies to versions that enable it and
   * have a hybrid config, so batch-only versions never carry state.
   */
  public static boolean isGlobalRtDivActive(Store store, Version version) {
    if (store == null || version == null || !version.isGlobalRtDivEnabled()) {
      return false;
    }
    return (version.isUseVersionLevelHybridConfig()
        ? version.getHybridStoreConfig()
        : store.getHybridStoreConfig()) != null;
  }

  /**
   * Upper bound on the raw key and value bytes of the Global RT DIV records shipped with one blob transfer. The records
   * travel base64-encoded (4/3 expansion) inside the metadata response, which receivers cap at 100 MiB; 32 MiB of raw
   * bytes encodes to under 43 MiB, leaving ample headroom for the offset record, store version state and JSON framing.
   */
  public static final long MAX_TRANSFER_BYTES = 32L * 1024 * 1024;

  /**
   * Same as {@link #readEntries(StorageEngine, int, Collection, long)} bounded by {@link #MAX_TRANSFER_BYTES}.
   */
  public static List<BlobTransferMetadataEntry> readEntries(
      StorageEngine storageEngine,
      int partition,
      Collection<String> brokerUrls) {
    return readEntries(storageEngine, partition, brokerUrls, MAX_TRANSFER_BYTES);
  }

  /**
   * Reads the raw stored records of every complete per-broker Global RT DIV state of the partition. Chunk records
   * precede their manifest so that writing the entries in order never exposes a manifest with missing chunks. A
   * broker whose chunks are not all present (e.g. a concurrent update deleted them) is skipped, leaving the receiver
   * without state for that broker rather than with a partial one. Likewise, a broker whose records would push the
   * total key and value bytes over {@code maxTotalBytes} is skipped as a whole.
   */
  static List<BlobTransferMetadataEntry> readEntries(
      StorageEngine storageEngine,
      int partition,
      Collection<String> brokerUrls,
      long maxTotalBytes) {
    if (storageEngine == null || brokerUrls == null || brokerUrls.isEmpty()) {
      return Collections.emptyList();
    }
    List<BlobTransferMetadataEntry> entries = new ArrayList<>();
    long totalBytes = 0;
    for (String brokerUrl: brokerUrls) {
      byte[] topLevelKey = getTopLevelKey(partition, brokerUrl);
      byte[] topLevelValue = storageEngine.getGlobalRtDivMetadata(topLevelKey);
      if (topLevelValue == null) {
        continue;
      }
      List<BlobTransferMetadataEntry> brokerEntries =
          readBrokerEntries(storageEngine, topLevelKey, topLevelValue, maxTotalBytes - totalBytes);
      if (brokerEntries == null) {
        LOGGER.warn(
            "Skipping incomplete Global RT DIV state for blob transfer of {} partition {} broker {}",
            storageEngine.getStoreVersionName(),
            partition,
            brokerUrl);
        continue;
      }
      if (brokerEntries == OVER_BUDGET) {
        LOGGER.warn(
            "Skipping Global RT DIV state for blob transfer of {} partition {} broker {}: it would exceed the {} byte"
                + " limit with {} bytes already included",
            storageEngine.getStoreVersionName(),
            partition,
            brokerUrl,
            maxTotalBytes,
            totalBytes);
        continue;
      }
      long brokerBytes = 0;
      for (BlobTransferMetadataEntry entry: brokerEntries) {
        brokerBytes += entry.getKey().remaining() + entry.getValue().remaining();
      }
      totalBytes += brokerBytes;
      entries.addAll(brokerEntries);
    }
    return entries;
  }

  /**
   * Returned by {@link #readBrokerEntries} when the broker's records exceed the remaining budget.
   */
  private static final List<BlobTransferMetadataEntry> OVER_BUDGET = Collections.unmodifiableList(new ArrayList<>());

  /**
   * Stops reading as soon as the broker's records are known to exceed {@code budgetBytes}: a manifest's declared value
   * size is checked before any chunk is read, and the actual chunk bytes are accumulated as they are read.
   *
   * @return the broker's chunk records followed by its top-level record, null if any chunk is missing, or
   *         {@link #OVER_BUDGET} if the records exceed {@code budgetBytes}
   */
  private static List<BlobTransferMetadataEntry> readBrokerEntries(
      StorageEngine storageEngine,
      byte[] topLevelKey,
      byte[] topLevelValue,
      long budgetBytes) {
    long brokerBytes = (long) topLevelKey.length + topLevelValue.length;
    ChunkedValueManifest manifest = getManifest(topLevelValue);
    if (brokerBytes + (manifest == null ? 0 : manifest.getSize()) > budgetBytes) {
      return OVER_BUDGET;
    }
    List<BlobTransferMetadataEntry> brokerEntries = new ArrayList<>();
    if (manifest != null) {
      for (ByteBuffer chunkKeyBuffer: manifest.getKeysWithChunkIdSuffix()) {
        byte[] chunkKey = ByteUtils.extractByteArray(chunkKeyBuffer);
        byte[] chunkValue = storageEngine.getGlobalRtDivMetadata(chunkKey);
        if (chunkValue == null) {
          return null;
        }
        brokerBytes += chunkKey.length + chunkValue.length;
        if (brokerBytes > budgetBytes) {
          return OVER_BUDGET;
        }
        brokerEntries.add(new BlobTransferMetadataEntry(ByteBuffer.wrap(chunkKey), ByteBuffer.wrap(chunkValue)));
      }
    }
    brokerEntries.add(new BlobTransferMetadataEntry(ByteBuffer.wrap(topLevelKey), ByteBuffer.wrap(topLevelValue)));
    return brokerEntries;
  }

  /**
   * Deletes every per-broker Global RT DIV state of the partition. The top-level record is removed before its chunks
   * so a concurrent or interrupted reader never finds a manifest whose chunks are gone.
   */
  public static void deleteState(StorageEngine storageEngine, int partition, Collection<String> brokerUrls) {
    if (storageEngine == null) {
      return;
    }
    deleteState(
        storageEngine.getStoreVersionName(),
        partition,
        brokerUrls,
        storageEngine::getGlobalRtDivMetadata,
        storageEngine::deleteGlobalRtDivMetadata);
  }

  /**
   * Same as {@link #deleteState(StorageEngine, int, Collection)}, through the {@link StorageMetadataService}.
   */
  public static void deleteState(
      StorageMetadataService storageMetadataService,
      String topicName,
      int partition,
      Collection<String> brokerUrls) {
    deleteState(
        topicName,
        partition,
        brokerUrls,
        key -> storageMetadataService.getGlobalRtDivMetadata(topicName, key),
        key -> storageMetadataService.deleteGlobalRtDivMetadata(topicName, key));
  }

  private static void deleteState(
      String topicName,
      int partition,
      Collection<String> brokerUrls,
      Function<byte[], byte[]> getter,
      Consumer<byte[]> deleter) {
    if (brokerUrls == null) {
      return;
    }
    for (String brokerUrl: brokerUrls) {
      byte[] topLevelKey = getTopLevelKey(partition, brokerUrl);
      byte[] topLevelValue = getter.apply(topLevelKey);
      if (topLevelValue == null) {
        continue;
      }
      deleter.accept(topLevelKey);
      for (ByteBuffer chunkKey: getChunkKeys(topLevelValue)) {
        deleter.accept(ByteUtils.extractByteArray(chunkKey));
      }
      LOGGER.info("Deleted local Global RT DIV state of {} partition {} broker {}", topicName, partition, brokerUrl);
    }
  }

  /**
   * Validates donor-supplied records before any of them is written to the shared metadata partition. Every top-level
   * record must be a configured broker's Global RT DIV key for {@code partition}, and every other record must be a
   * chunk referenced by one of those records' manifests and keyed under that broker's Global RT DIV key. Anything else,
   * such as another partition's offset record or the store version state, is rejected.
   *
   * @throws VeniceException if any record falls outside that set
   */
  public static void validateEntries(
      List<BlobTransferMetadataEntry> entries,
      int partition,
      Collection<String> brokerUrls) {
    Map<ByteBuffer, byte[]> rawKeyByTopLevelKey = new HashMap<>();
    for (String brokerUrl: brokerUrls) {
      rawKeyByTopLevelKey.put(
          ByteBuffer.wrap(getTopLevelKey(partition, brokerUrl)),
          LeaderFollowerStoreIngestionTask.getGlobalRtDivKeyName(partition, brokerUrl)
              .getBytes(StandardCharsets.UTF_8));
    }
    Set<ByteBuffer> allowedChunkKeys = new HashSet<>();
    for (BlobTransferMetadataEntry entry: entries) {
      byte[] rawKey = rawKeyByTopLevelKey.get(ByteBuffer.wrap(ByteUtils.extractByteArray(entry.getKey())));
      if (rawKey == null) {
        continue;
      }
      for (ByteBuffer chunkKeyBuffer: getChunkKeys(ByteUtils.extractByteArray(entry.getValue()))) {
        byte[] chunkKey = ByteUtils.extractByteArray(chunkKeyBuffer);
        if (!isChunkKeyOf(chunkKey, rawKey)) {
          throw new VeniceException(
              "Rejecting Global RT DIV chunk outside its broker key namespace for partition " + partition);
        }
        allowedChunkKeys.add(ByteBuffer.wrap(chunkKey));
      }
    }
    for (BlobTransferMetadataEntry entry: entries) {
      ByteBuffer key = ByteBuffer.wrap(ByteUtils.extractByteArray(entry.getKey()));
      if (!rawKeyByTopLevelKey.containsKey(key) && !allowedChunkKeys.contains(key)) {
        throw new VeniceException("Rejecting unexpected Global RT DIV record key for partition " + partition);
      }
    }
  }

  /**
   * @return true if {@code chunkKey} is {@code rawKey} followed by exactly one canonical chunk suffix, as written by
   *         chunked Global RT DIV produces. This excludes other keys that merely share the prefix, such as the top-level
   *         key of a broker whose URL extends this one.
   */
  private static boolean isChunkKeyOf(byte[] chunkKey, byte[] rawKey) {
    if (chunkKey.length <= rawKey.length || !Arrays.equals(Arrays.copyOf(chunkKey, rawKey.length), rawKey)) {
      return false;
    }
    byte[] suffix = Arrays.copyOfRange(chunkKey, rawKey.length, chunkKey.length);
    ChunkedKeySuffix decoded;
    try {
      decoded = CHUNKED_KEY_SUFFIX_DESERIALIZER.deserialize(suffix);
    } catch (Exception e) {
      return false;
    }
    return decoded.isChunk && decoded.chunkId != null
        && Arrays.equals(CHUNKED_KEY_SUFFIX_SERIALIZER.serialize(null, decoded), suffix);
  }

  static byte[] getTopLevelKey(int partition, String brokerUrl) {
    byte[] keyBytes =
        LeaderFollowerStoreIngestionTask.getGlobalRtDivKeyName(partition, brokerUrl).getBytes(StandardCharsets.UTF_8);
    return ChunkingUtils.KEY_WITH_CHUNKING_SUFFIX_SERIALIZER.serializeNonChunkedKey(keyBytes);
  }

  private static List<ByteBuffer> getChunkKeys(byte[] topLevelValue) {
    ChunkedValueManifest manifest = getManifest(topLevelValue);
    return manifest == null ? Collections.emptyList() : manifest.getKeysWithChunkIdSuffix();
  }

  /**
   * @return the manifest if the top-level record is chunked, otherwise null
   */
  private static ChunkedValueManifest getManifest(byte[] topLevelValue) {
    if (topLevelValue.length < ValueRecord.SCHEMA_HEADER_LENGTH) {
      return null;
    }
    int schemaId = ValueRecord.parseSchemaId(topLevelValue);
    if (schemaId != AvroProtocolDefinition.CHUNKED_VALUE_MANIFEST.getCurrentProtocolVersion()) {
      return null;
    }
    return ChunkingUtils.CHUNKED_VALUE_MANIFEST_SERIALIZER.deserialize(topLevelValue, schemaId);
  }
}
