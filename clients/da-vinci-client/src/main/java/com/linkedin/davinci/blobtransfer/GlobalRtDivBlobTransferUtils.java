package com.linkedin.davinci.blobtransfer;

import com.linkedin.davinci.kafka.consumer.LeaderFollowerStoreIngestionTask;
import com.linkedin.davinci.storage.StorageMetadataService;
import com.linkedin.davinci.storage.chunking.ChunkingUtils;
import com.linkedin.davinci.store.record.ValueRecord;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.serialization.KeyWithChunkingSuffixSerializer;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.serialization.avro.ChunkedKeySuffixSerializer;
import com.linkedin.venice.serializer.RecordDeserializer;
import com.linkedin.venice.serializer.SerializerDeserializerFactory;
import com.linkedin.venice.storage.protocol.ChunkedKeySuffix;
import com.linkedin.venice.storage.protocol.ChunkedValueManifest;
import com.linkedin.venice.utils.ByteUtils;
import com.linkedin.venice.utils.Utils;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * Global RT DIV state lives outside the data snapshot, in the version's metadata partition.
 * Transfer each broker's records and chunks as stored so a promoted receiver can replace them.
 */
public final class GlobalRtDivBlobTransferUtils {
  private static final Logger LOGGER = LogManager.getLogger(GlobalRtDivBlobTransferUtils.class);

  // 32 MiB expands to under 43 MiB in base64, leaving room for other metadata in the 100 MiB response.
  public static final long MAX_TRANSFER_BYTES = 32L * 1024 * 1024;

  private static final ChunkedKeySuffixSerializer SUFFIX_SERIALIZER = new ChunkedKeySuffixSerializer();
  private static final RecordDeserializer<ChunkedKeySuffix> SUFFIX_DESERIALIZER =
      SerializerDeserializerFactory.getAvroSpecificDeserializer(ChunkedKeySuffix.class);
  private static final byte[] NON_CHUNK_SUFFIX =
      SUFFIX_SERIALIZER.serialize(null, KeyWithChunkingSuffixSerializer.NON_CHUNK_KEY_SUFFIX);

  private GlobalRtDivBlobTransferUtils() {
  }

  public static List<BlobTransferMetadataEntry> readEntries(
      StorageMetadataService storageMetadataService,
      String topicName,
      int partition) {
    return readEntries(storageMetadataService, topicName, partition, MAX_TRANSFER_BYTES);
  }

  /**
   * Read from one snapshot and omit all state if the raw keys and values exceed {@code maxTotalBytes}.
   */
  static List<BlobTransferMetadataEntry> readEntries(
      StorageMetadataService storageMetadataService,
      String topicName,
      int partition,
      long maxTotalBytes) {
    List<BlobTransferMetadataEntry> entries = new ArrayList<>();
    Set<ByteBuffer> chunkKeys = new HashSet<>();
    long[] totalBytes = { 0 };
    storageMetadataService.forEachGlobalRtDivMetadata(topicName, getKeyPrefix(partition), (key, value) -> {
      totalBytes[0] += (long) key.length + value.length;
      if (totalBytes[0] > maxTotalBytes) {
        entries.clear();
        chunkKeys.clear();
        return;
      }
      ByteBuffer keyBuffer = ByteBuffer.wrap(key);
      entries.add(new BlobTransferMetadataEntry(keyBuffer, ByteBuffer.wrap(value)));
      if (isChunk(value)) {
        chunkKeys.add(keyBuffer);
      }
    });
    if (totalBytes[0] > maxTotalBytes) {
      LOGGER.warn(
          "Skipping Global RT DIV state for blob transfer of {}: its {} bytes exceed the {} byte limit",
          Utils.getReplicaId(topicName, partition),
          totalBytes[0],
          maxTotalBytes);
      return entries;
    }
    // Keep standalone chunks for replay, but omit manifests that the receiver would reject as incomplete.
    entries.removeIf(entry -> {
      ChunkedValueManifest manifest = ChunkingUtils.getManifestIfChunked(ByteUtils.extractByteArray(entry.getValue()));
      if (manifest != null && !chunkKeys.containsAll(manifest.getKeysWithChunkIdSuffix())) {
        LOGGER.warn(
            "Omitting incomplete Global RT DIV manifest for blob transfer of {}",
            Utils.getReplicaId(topicName, partition));
        return true;
      }
      return false;
    });
    return entries;
  }

  /**
   * Delete top-level records before chunks so interrupted cleanup never leaves a manifest with missing chunks.
   */
  public static void deleteState(StorageMetadataService storageMetadataService, String topicName, int partition) {
    List<byte[]> topLevelKeys = new ArrayList<>();
    List<byte[]> chunkKeys = new ArrayList<>();
    storageMetadataService.forEachGlobalRtDivMetadata(
        topicName,
        getKeyPrefix(partition),
        (key, value) -> (isChunk(value) ? chunkKeys : topLevelKeys).add(key));
    Consumer<byte[]> deleteKey = key -> storageMetadataService.deleteGlobalRtDivMetadata(topicName, key);
    topLevelKeys.forEach(deleteKey);
    chunkKeys.forEach(deleteKey);
    int count = topLevelKeys.size() + chunkKeys.size();
    if (count > 0) {
      LOGGER.info("Deleted {} local Global RT DIV records of {}", count, Utils.getReplicaId(topicName, partition));
    }
  }

  /**
   * Require unique keys in this partition. Each manifest may reference only its own broker's chunks.
   * A promoted receiver deletes the referenced chunks when it replaces the manifest.
   */
  public static void validateEntries(List<BlobTransferMetadataEntry> entries, int partition) {
    byte[] keyPrefix = getKeyPrefix(partition);
    Map<ByteBuffer, Boolean> isChunkByKey = new HashMap<>();
    for (BlobTransferMetadataEntry entry: entries) {
      byte[] key = ByteUtils.extractByteArray(entry.getKey());
      if (key.length < keyPrefix.length || !Arrays.equals(key, 0, keyPrefix.length, keyPrefix, 0, keyPrefix.length)) {
        throw new VeniceException("Rejecting Global RT DIV record keyed outside partition " + partition);
      }
      boolean chunk = isChunk(ByteUtils.extractByteArray(entry.getValue()));
      if (isChunkByKey.put(entry.getKey(), chunk) != null) {
        throw new VeniceException("Rejecting duplicate Global RT DIV record key for partition " + partition);
      }
    }
    for (BlobTransferMetadataEntry entry: entries) {
      ChunkedValueManifest manifest = ChunkingUtils.getManifestIfChunked(ByteUtils.extractByteArray(entry.getValue()));
      if (manifest == null) {
        continue;
      }
      byte[] ownerKey = ByteUtils.extractByteArray(entry.getKey());
      for (ByteBuffer chunkKey: manifest.getKeysWithChunkIdSuffix()) {
        if (!isChunkByKey.getOrDefault(chunkKey, false)
            || !isChunkKeyOf(ByteUtils.extractByteArray(chunkKey), ownerKey)) {
          throw new VeniceException(
              "Rejecting Global RT DIV manifest referencing a record other than its own chunk for partition "
                  + partition);
        }
      }
    }
  }

  /**
   * Require an exact suffix match because one broker URL can be a prefix of another.
   */
  private static boolean isChunkKeyOf(byte[] chunkKey, byte[] ownerKey) {
    int rawKeyLength = ownerKey.length - NON_CHUNK_SUFFIX.length;
    if (rawKeyLength < 0 || chunkKey.length <= rawKeyLength
        || !Arrays.equals(ownerKey, rawKeyLength, ownerKey.length, NON_CHUNK_SUFFIX, 0, NON_CHUNK_SUFFIX.length)
        || !Arrays.equals(chunkKey, 0, rawKeyLength, ownerKey, 0, rawKeyLength)) {
      return false;
    }
    ByteBuffer suffix = ByteBuffer.wrap(chunkKey, rawKeyLength, chunkKey.length - rawKeyLength);
    try {
      ChunkedKeySuffix decoded = SUFFIX_DESERIALIZER.deserialize(suffix);
      return decoded.isChunk && decoded.chunkId != null && SUFFIX_SERIALIZER.serialize(decoded).equals(suffix);
    } catch (VeniceException e) {
      return false;
    }
  }

  private static boolean isChunk(byte[] value) {
    return value.length >= ValueRecord.SCHEMA_HEADER_LENGTH
        && ValueRecord.parseSchemaId(value) == AvroProtocolDefinition.CHUNK.getCurrentProtocolVersion();
  }

  static byte[] getKeyPrefix(int partition) {
    return LeaderFollowerStoreIngestionTask.getGlobalRtDivKeyName(partition, "").getBytes(StandardCharsets.UTF_8);
  }
}
