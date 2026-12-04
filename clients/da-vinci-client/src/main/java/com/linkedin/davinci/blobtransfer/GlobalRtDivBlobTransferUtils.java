package com.linkedin.davinci.blobtransfer;

import com.linkedin.davinci.kafka.consumer.LeaderFollowerStoreIngestionTask;
import com.linkedin.davinci.storage.chunking.ChunkingUtils;
import com.linkedin.davinci.store.StorageEngine;
import com.linkedin.davinci.store.record.ValueRecord;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.storage.protocol.ChunkedValueManifest;
import com.linkedin.venice.utils.ByteUtils;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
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
   * Reads the raw stored records of every complete per-broker Global RT DIV state of the partition. Chunk records
   * precede their manifest so that writing the entries in order never exposes a manifest with missing chunks. A
   * broker whose chunks are not all present (e.g. a concurrent update deleted them) is skipped, leaving the receiver
   * without state for that broker rather than with a partial one.
   */
  public static List<BlobTransferMetadataEntry> readEntries(
      StorageEngine storageEngine,
      int partition,
      Collection<String> brokerUrls) {
    if (storageEngine == null || brokerUrls == null || brokerUrls.isEmpty()) {
      return Collections.emptyList();
    }
    List<BlobTransferMetadataEntry> entries = new ArrayList<>();
    for (String brokerUrl: brokerUrls) {
      byte[] topLevelKey = getTopLevelKey(partition, brokerUrl);
      byte[] topLevelValue = storageEngine.getGlobalRtDivMetadata(topLevelKey);
      if (topLevelValue == null) {
        continue;
      }
      List<BlobTransferMetadataEntry> brokerEntries = readBrokerEntries(storageEngine, topLevelKey, topLevelValue);
      if (brokerEntries == null) {
        LOGGER.warn(
            "Skipping incomplete Global RT DIV state for blob transfer of {} partition {} broker {}",
            storageEngine.getStoreVersionName(),
            partition,
            brokerUrl);
        continue;
      }
      entries.addAll(brokerEntries);
    }
    return entries;
  }

  /**
   * @return the broker's chunk records followed by its top-level record, or null if any chunk is missing
   */
  private static List<BlobTransferMetadataEntry> readBrokerEntries(
      StorageEngine storageEngine,
      byte[] topLevelKey,
      byte[] topLevelValue) {
    List<BlobTransferMetadataEntry> brokerEntries = new ArrayList<>();
    for (ByteBuffer chunkKeyBuffer: getChunkKeys(topLevelValue)) {
      byte[] chunkKey = ByteUtils.extractByteArray(chunkKeyBuffer);
      byte[] chunkValue = storageEngine.getGlobalRtDivMetadata(chunkKey);
      if (chunkValue == null) {
        return null;
      }
      brokerEntries.add(new BlobTransferMetadataEntry(ByteBuffer.wrap(chunkKey), ByteBuffer.wrap(chunkValue)));
    }
    brokerEntries.add(new BlobTransferMetadataEntry(ByteBuffer.wrap(topLevelKey), ByteBuffer.wrap(topLevelValue)));
    return brokerEntries;
  }

  /**
   * Deletes every per-broker Global RT DIV state of the partition. The top-level record is removed before its chunks
   * so a concurrent or interrupted reader never finds a manifest whose chunks are gone.
   */
  public static void deleteState(StorageEngine storageEngine, int partition, Collection<String> brokerUrls) {
    if (storageEngine == null || brokerUrls == null) {
      return;
    }
    for (String brokerUrl: brokerUrls) {
      byte[] topLevelKey = getTopLevelKey(partition, brokerUrl);
      byte[] topLevelValue = storageEngine.getGlobalRtDivMetadata(topLevelKey);
      if (topLevelValue == null) {
        continue;
      }
      storageEngine.deleteGlobalRtDivMetadata(topLevelKey);
      for (ByteBuffer chunkKey: getChunkKeys(topLevelValue)) {
        storageEngine.deleteGlobalRtDivMetadata(ByteUtils.extractByteArray(chunkKey));
      }
      LOGGER.info(
          "Deleted local Global RT DIV state of {} partition {} broker {} before blob transfer",
          storageEngine.getStoreVersionName(),
          partition,
          brokerUrl);
    }
  }

  static byte[] getTopLevelKey(int partition, String brokerUrl) {
    byte[] keyBytes =
        LeaderFollowerStoreIngestionTask.getGlobalRtDivKeyName(partition, brokerUrl).getBytes(StandardCharsets.UTF_8);
    return ChunkingUtils.KEY_WITH_CHUNKING_SUFFIX_SERIALIZER.serializeNonChunkedKey(keyBytes);
  }

  private static List<ByteBuffer> getChunkKeys(byte[] topLevelValue) {
    if (topLevelValue.length < ValueRecord.SCHEMA_HEADER_LENGTH) {
      return Collections.emptyList();
    }
    int schemaId = ValueRecord.parseSchemaId(topLevelValue);
    if (schemaId != AvroProtocolDefinition.CHUNKED_VALUE_MANIFEST.getCurrentProtocolVersion()) {
      return Collections.emptyList();
    }
    ChunkedValueManifest manifest =
        ChunkingUtils.CHUNKED_VALUE_MANIFEST_SERIALIZER.deserialize(topLevelValue, schemaId);
    return manifest.getKeysWithChunkIdSuffix();
  }
}
