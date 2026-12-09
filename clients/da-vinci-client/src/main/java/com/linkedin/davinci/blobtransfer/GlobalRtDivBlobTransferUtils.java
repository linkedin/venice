package com.linkedin.davinci.blobtransfer;

import com.linkedin.davinci.kafka.consumer.LeaderFollowerStoreIngestionTask;
import com.linkedin.davinci.storage.StorageMetadataService;
import com.linkedin.davinci.storage.chunking.ChunkingUtils;
import com.linkedin.davinci.store.record.ValueRecord;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.serialization.KeyWithChunkingSuffixSerializer;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.serialization.avro.ChunkedKeySuffixSerializer;
import com.linkedin.venice.serializer.AvroSpecificDeserializer;
import com.linkedin.venice.storage.protocol.ChunkedKeySuffix;
import com.linkedin.venice.storage.protocol.ChunkedValueManifest;
import com.linkedin.venice.utils.ByteArray;
import com.linkedin.venice.utils.ByteUtils;
import com.linkedin.venice.utils.Utils;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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
 * <p>The partition's state is every metadata record keyed under its Global RT DIV key prefix: each broker's top-level
 * record and, when that record is a {@link ChunkedValueManifest}, the chunk records it references. The records move as
 * stored, so a receiver that becomes leader can still delete the chunks of the state it replaces.
 */
public final class GlobalRtDivBlobTransferUtils {
  private static final Logger LOGGER = LogManager.getLogger(GlobalRtDivBlobTransferUtils.class);

  /**
   * Upper bound on the raw key and value bytes of the Global RT DIV records shipped with one blob transfer. The records
   * travel base64-encoded (4/3 expansion) inside the metadata response, which receivers cap at 100 MiB; 32 MiB of raw
   * bytes encodes to under 43 MiB, leaving ample headroom for the offset record, store version state and JSON framing.
   */
  public static final long MAX_TRANSFER_BYTES = 32L * 1024 * 1024;

  private static final ChunkedKeySuffixSerializer CHUNKED_KEY_SUFFIX_SERIALIZER = new ChunkedKeySuffixSerializer();
  private static final AvroSpecificDeserializer<ChunkedKeySuffix> CHUNKED_KEY_SUFFIX_DESERIALIZER =
      new AvroSpecificDeserializer<>(new SpecificDatumReader<>(ChunkedKeySuffix.class));
  private static final byte[] NON_CHUNKED_KEY_SUFFIX =
      CHUNKED_KEY_SUFFIX_SERIALIZER.serialize(null, KeyWithChunkingSuffixSerializer.NON_CHUNK_KEY_SUFFIX);

  private GlobalRtDivBlobTransferUtils() {
  }

  public static List<BlobTransferMetadataEntry> readEntries(
      StorageMetadataService storageMetadataService,
      String topicName,
      int partition) {
    return readEntries(storageMetadataService, topicName, partition, MAX_TRANSFER_BYTES);
  }

  /**
   * Reads every Global RT DIV record of the partition from one consistent view of the metadata partition, so each
   * manifest comes with the chunks it references. If the records exceed {@code maxTotalBytes} of keys and values, none
   * are returned, leaving the receiver without state rather than with part of it.
   */
  static List<BlobTransferMetadataEntry> readEntries(
      StorageMetadataService storageMetadataService,
      String topicName,
      int partition,
      long maxTotalBytes) {
    List<BlobTransferMetadataEntry> entries = new ArrayList<>();
    long[] totalBytes = { 0 };
    storageMetadataService.forEachGlobalRtDivMetadata(topicName, getKeyPrefix(partition), (key, value) -> {
      totalBytes[0] += key.length + value.length;
      if (totalBytes[0] > maxTotalBytes) {
        entries.clear();
      } else {
        entries.add(new BlobTransferMetadataEntry(ByteBuffer.wrap(key), ByteBuffer.wrap(value)));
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
    Set<ByteBuffer> chunkKeys = new HashSet<>();
    for (BlobTransferMetadataEntry entry: entries) {
      if (isChunk(ByteUtils.extractByteArray(entry.getValue()))) {
        chunkKeys.add(entry.getKey());
      }
    }
    // Omit manifests whose chunks are not all present (e.g. after replay started mid-checkpoint), while keeping
    // standalone chunks that subsequent replay can still assemble; otherwise receiver validation rejects the snapshot.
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
   * Deletes every Global RT DIV record of the partition, including chunks that no manifest references any more.
   * Top-level records are deleted before chunks, so an interrupted cleanup never leaves a manifest whose chunks are gone.
   */
  public static void deleteState(StorageMetadataService storageMetadataService, String topicName, int partition) {
    List<byte[]> keys = new ArrayList<>();
    List<byte[]> chunkKeys = new ArrayList<>();
    storageMetadataService.forEachGlobalRtDivMetadata(
        topicName,
        getKeyPrefix(partition),
        (key, value) -> (isChunk(value) ? chunkKeys : keys).add(key));
    keys.addAll(chunkKeys);
    for (byte[] key: keys) {
      storageMetadataService.deleteGlobalRtDivMetadata(topicName, key);
    }
    if (!keys.isEmpty()) {
      LOGGER
          .info("Deleted {} local Global RT DIV records of {}", keys.size(), Utils.getReplicaId(topicName, partition));
    }
  }

  /**
   * Validates donor-supplied records before any of them is written to the shared metadata partition. Every record must
   * have a distinct key under the partition's Global RT DIV key prefix, and every key a manifest references must be a
   * chunk record among them, keyed as one of that manifest's own broker's chunks. A later leader deletes its previous
   * manifest's chunks when it checkpoints, so this keeps that cleanup from deleting another broker's checkpoint, even one
   * that version-topic replay restores later, or any other metadata such as another partition's offset record or the
   * store version state.
   *
   * @throws VeniceException if any record breaks these rules
   */
  public static void validateEntries(List<BlobTransferMetadataEntry> entries, int partition) {
    byte[] keyPrefix = getKeyPrefix(partition);
    Set<ByteBuffer> keys = new HashSet<>();
    Set<ByteBuffer> chunkKeys = new HashSet<>();
    for (BlobTransferMetadataEntry entry: entries) {
      byte[] key = ByteUtils.extractByteArray(entry.getKey());
      if (!new ByteArray(key).startsWith(keyPrefix)) {
        throw new VeniceException("Rejecting Global RT DIV record keyed outside partition " + partition);
      }
      ByteBuffer keyBuffer = ByteBuffer.wrap(key);
      if (!keys.add(keyBuffer)) {
        throw new VeniceException("Rejecting duplicate Global RT DIV record key for partition " + partition);
      }
      if (isChunk(ByteUtils.extractByteArray(entry.getValue()))) {
        chunkKeys.add(keyBuffer);
      }
    }
    for (BlobTransferMetadataEntry entry: entries) {
      ChunkedValueManifest manifest = ChunkingUtils.getManifestIfChunked(ByteUtils.extractByteArray(entry.getValue()));
      if (manifest == null) {
        continue;
      }
      byte[] ownerKey = ByteUtils.extractByteArray(entry.getKey());
      for (ByteBuffer chunkKey: manifest.getKeysWithChunkIdSuffix()) {
        if (!chunkKeys.contains(chunkKey) || !isChunkKeyOf(ByteUtils.extractByteArray(chunkKey), ownerKey)) {
          throw new VeniceException(
              "Rejecting Global RT DIV manifest referencing a record other than its own chunk for partition "
                  + partition);
        }
      }
    }
  }

  /**
   * @return true if {@code ownerKey} is a top-level key and {@code chunkKey} is its raw key followed by exactly one
   *         canonical chunk suffix, as VeniceWriter writes chunk keys. This excludes every other broker's keys, including
   *         those of a broker whose URL extends the owner's.
   */
  private static boolean isChunkKeyOf(byte[] chunkKey, byte[] ownerKey) {
    int rawKeyLength = ownerKey.length - NON_CHUNKED_KEY_SUFFIX.length;
    if (rawKeyLength < 0 || chunkKey.length <= rawKeyLength
        || !Arrays
            .equals(ownerKey, rawKeyLength, ownerKey.length, NON_CHUNKED_KEY_SUFFIX, 0, NON_CHUNKED_KEY_SUFFIX.length)
        || !Arrays.equals(chunkKey, 0, rawKeyLength, ownerKey, 0, rawKeyLength)) {
      return false;
    }
    byte[] suffix = Arrays.copyOfRange(chunkKey, rawKeyLength, chunkKey.length);
    try {
      ChunkedKeySuffix decoded = CHUNKED_KEY_SUFFIX_DESERIALIZER.deserialize(suffix);
      return decoded.isChunk && decoded.chunkId != null
          && Arrays.equals(CHUNKED_KEY_SUFFIX_SERIALIZER.serialize(null, decoded), suffix);
    } catch (Exception e) {
      return false;
    }
  }

  private static boolean isChunk(byte[] value) {
    return value.length >= ValueRecord.SCHEMA_HEADER_LENGTH
        && ValueRecord.parseSchemaId(value) == AvroProtocolDefinition.CHUNK.getCurrentProtocolVersion();
  }

  /**
   * Every broker's Global RT DIV key for the partition, and therefore each of its chunk keys, extends this prefix.
   */
  static byte[] getKeyPrefix(int partition) {
    return LeaderFollowerStoreIngestionTask.getGlobalRtDivKeyName(partition, "").getBytes(StandardCharsets.UTF_8);
  }
}
