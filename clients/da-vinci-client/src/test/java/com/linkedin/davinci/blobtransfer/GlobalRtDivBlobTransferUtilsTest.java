package com.linkedin.davinci.blobtransfer;

import static com.linkedin.davinci.blobtransfer.BlobTransferUtils.BlobTransferTableFormat.BLOCK_BASED_TABLE;
import static com.linkedin.venice.utils.TestUtils.DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.davinci.blobtransfer.client.P2PMetadataTransferHandler;
import com.linkedin.davinci.kafka.consumer.LeaderFollowerStoreIngestionTask;
import com.linkedin.davinci.storage.StorageEngineMetadataService;
import com.linkedin.davinci.storage.StorageEngineRepository;
import com.linkedin.davinci.storage.StorageMetadataService;
import com.linkedin.davinci.storage.chunking.ChunkingUtils;
import com.linkedin.davinci.store.memory.InMemoryStorageEngine;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.kafka.protocol.state.StoreVersionState;
import com.linkedin.venice.meta.HybridStoreConfig;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.offsets.OffsetRecord;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.storage.protocol.ChunkedValueManifest;
import com.linkedin.venice.utils.ByteUtils;
import com.linkedin.venice.utils.ObjectMapperFactory;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import org.testng.annotations.Test;


public class GlobalRtDivBlobTransferUtilsTest {
  private static final String STORE_NAME = "test_store";
  private static final int VERSION = 1;
  private static final String TOPIC = STORE_NAME + "_v" + VERSION;
  private static final int PARTITION = 1;
  // Partition 12's key shares the "GLOBAL_RT_DIV_KEY.1" text prefix and must never be touched for partition 1
  private static final int OTHER_PARTITION = 12;
  private static final String BROKER_A = "broker-a:1234";
  private static final String BROKER_B = "broker-b:1234";
  private static final List<String> BROKERS = Arrays.asList(BROKER_A, BROKER_B);
  private static final ObjectMapper OBJECT_MAPPER = ObjectMapperFactory.getInstance();

  /**
   * A replica that previously led the partition still holds its own Global RT DIV checkpoint when it bootstraps the
   * partition from a peer. After the transfer it must hold exactly the donor's checkpoint, never its own stale one.
   */
  @Test
  public void testBlobTransferReplacesStaleLocalGlobalRtDivState() throws Exception {
    InMemoryStorageEngine receiver = new InMemoryStorageEngine(TOPIC);
    byte[] staleChunkA = putChunkedState(receiver, PARTITION, BROKER_A, "stale-a", 2);
    putState(receiver, PARTITION, BROKER_B, "stale-b");
    byte[] otherPartitionState = putState(receiver, OTHER_PARTITION, BROKER_A, "other-partition");

    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putChunkedState(donor, PARTITION, BROKER_A, "donor-a", 3);
    List<BlobTransferMetadataEntry> donorEntries = GlobalRtDivBlobTransferUtils.readEntries(donor, PARTITION, BROKERS);
    assertEquals(donorEntries.size(), 4, "3 chunks followed by the manifest");

    BlobTransferPartitionMetadata metadata = roundTrip(prepareDonorMetadata(donor, BROKERS));

    GlobalRtDivBlobTransferUtils.deleteState(receiver, PARTITION, BROKERS);
    newMetadataHandler(BROKERS).updateStorePartitionMetadata(newReceiverMetadataService(receiver), metadata);

    for (BlobTransferMetadataEntry entry: donorEntries) {
      assertEquals(receiver.getGlobalRtDivMetadata(bytes(entry.getKey())), bytes(entry.getValue()));
    }
    assertNull(receiver.getGlobalRtDivMetadata(staleChunkA), "stale chunk must not survive");
    assertNull(getState(receiver, PARTITION, BROKER_B));
    assertEquals(getState(receiver, OTHER_PARTITION, BROKER_A), otherPartitionState);
  }

  /**
   * A donor that predates Global RT DIV transfer sends metadata without the field. The receiver must then hold no
   * Global RT DIV state for the partition, which makes promotion take the existing missing-state path instead of
   * pairing its stale checkpoint with the donor's newer offset record.
   */
  @Test
  public void testDonorWithoutGlobalRtDivStateLeavesReceiverWithoutStaleState() throws Exception {
    InMemoryStorageEngine receiver = new InMemoryStorageEngine(TOPIC);
    byte[] staleChunkA = putChunkedState(receiver, PARTITION, BROKER_A, "stale-a", 2);

    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putState(donor, PARTITION, BROKER_A, "donor-a");
    ObjectNode legacyJson = OBJECT_MAPPER.valueToTree(prepareDonorMetadata(donor, BROKERS));
    legacyJson.remove("globalRtDivState");
    BlobTransferPartitionMetadata legacyMetadata =
        OBJECT_MAPPER.readValue(OBJECT_MAPPER.writeValueAsBytes(legacyJson), BlobTransferPartitionMetadata.class);
    assertNull(legacyMetadata.getGlobalRtDivState());

    GlobalRtDivBlobTransferUtils.deleteState(receiver, PARTITION, BROKERS);
    newMetadataHandler(BROKERS).updateStorePartitionMetadata(newReceiverMetadataService(receiver), legacyMetadata);

    assertTrue(GlobalRtDivBlobTransferUtils.readEntries(receiver, PARTITION, BROKERS).isEmpty());
    assertNull(receiver.getGlobalRtDivMetadata(staleChunkA));
  }

  /**
   * Peers are tried in turn, and a donor's metadata is installed before its files are validated. When donor A installs
   * its checkpoint and then fails, donor B's metadata must leave none of A's checkpoint behind, even when B sends no
   * state at all, otherwise A's checkpoint would be paired with B's data and offset record.
   */
  @Test
  public void testRetriedDonorReplacesFailedDonorGlobalRtDivState() throws Exception {
    InMemoryStorageEngine donorA = new InMemoryStorageEngine(TOPIC);
    putChunkedState(donorA, PARTITION, BROKER_A, "donor-a", 2);
    putState(donorA, PARTITION, BROKER_B, "donor-a-b");
    BlobTransferPartitionMetadata metadataA = roundTrip(prepareDonorMetadata(donorA, BROKERS));

    BlobTransferPartitionMetadata metadataWithoutField = roundTrip(prepareDonorMetadata(donorA, BROKERS));
    metadataWithoutField.setGlobalRtDivState(null);
    BlobTransferPartitionMetadata metadataWithEmptyState = roundTrip(prepareDonorMetadata(donorA, BROKERS));
    metadataWithEmptyState.setGlobalRtDivState(Collections.emptyList());

    for (BlobTransferPartitionMetadata metadataB: Arrays.asList(metadataWithoutField, metadataWithEmptyState)) {
      InMemoryStorageEngine receiver = new InMemoryStorageEngine(TOPIC);
      byte[] otherPartitionState = putState(receiver, OTHER_PARTITION, BROKER_A, "other-partition");
      StorageEngineMetadataService receiverMetadataService = newReceiverMetadataService(receiver);

      newMetadataHandler(BROKERS).updateStorePartitionMetadata(receiverMetadataService, metadataA);
      List<BlobTransferMetadataEntry> installedByA = metadataA.getGlobalRtDivState();
      assertEquals(installedByA.size(), 4, "2 chunks and a manifest for broker A, one record for broker B");
      for (BlobTransferMetadataEntry entry: installedByA) {
        assertEquals(receiver.getGlobalRtDivMetadata(bytes(entry.getKey())), bytes(entry.getValue()));
      }

      newMetadataHandler(BROKERS).updateStorePartitionMetadata(receiverMetadataService, metadataB);
      for (BlobTransferMetadataEntry entry: installedByA) {
        assertNull(receiver.getGlobalRtDivMetadata(bytes(entry.getKey())), "failed donor's record must not survive");
      }
      assertEquals(getState(receiver, OTHER_PARTITION, BROKER_A), otherPartitionState);
    }
  }

  /**
   * Donor-supplied records are written into the shared metadata partition, so anything outside this partition's Global
   * RT DIV key space (offset records, store version state, other partitions, unreferenced chunks) must be rejected
   * before any write.
   */
  @Test
  public void testMetadataWithForeignGlobalRtDivKeysIsRejectedBeforeAnyWrite() throws Exception {
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putChunkedState(donor, PARTITION, BROKER_A, "donor-a", 2);
    List<BlobTransferMetadataEntry> validEntries = GlobalRtDivBlobTransferUtils.readEntries(donor, PARTITION, BROKERS);
    GlobalRtDivBlobTransferUtils.validateEntries(validEntries, PARTITION, BROKERS);

    byte[] value = withSchemaHeader(1, "x".getBytes(StandardCharsets.UTF_8));
    List<byte[]> foreignKeys = Arrays.asList(
        "VERSION_METADATA".getBytes(StandardCharsets.UTF_8),
        GlobalRtDivBlobTransferUtils.getTopLevelKey(OTHER_PARTITION, BROKER_A),
        GlobalRtDivBlobTransferUtils.getTopLevelKey(PARTITION, "unconfigured-broker:1234"),
        (LeaderFollowerStoreIngestionTask.getGlobalRtDivKeyName(PARTITION, BROKER_A) + ".unreferenced-chunk")
            .getBytes(StandardCharsets.UTF_8));
    for (byte[] foreignKey: foreignKeys) {
      List<BlobTransferMetadataEntry> entries = new ArrayList<>(validEntries);
      entries.add(new BlobTransferMetadataEntry(ByteBuffer.wrap(foreignKey), ByteBuffer.wrap(value)));
      assertThrows(
          VeniceException.class,
          () -> GlobalRtDivBlobTransferUtils.validateEntries(entries, PARTITION, BROKERS));
    }

    // A manifest may only reference chunks keyed under its own broker's Global RT DIV key
    InMemoryStorageEngine foreignChunkDonor = new InMemoryStorageEngine(TOPIC);
    putChunkedState(foreignChunkDonor, OTHER_PARTITION, BROKER_A, "donor-a", 1);
    byte[] foreignManifest = getState(foreignChunkDonor, OTHER_PARTITION, BROKER_A);
    List<BlobTransferMetadataEntry> foreignChunkEntries = Collections.singletonList(
        new BlobTransferMetadataEntry(
            ByteBuffer.wrap(GlobalRtDivBlobTransferUtils.getTopLevelKey(PARTITION, BROKER_A)),
            ByteBuffer.wrap(foreignManifest)));
    assertThrows(
        VeniceException.class,
        () -> GlobalRtDivBlobTransferUtils.validateEntries(foreignChunkEntries, PARTITION, BROKERS));

    BlobTransferPartitionMetadata metadata = roundTrip(prepareDonorMetadata(donor, BROKERS));
    List<BlobTransferMetadataEntry> withForeign = new ArrayList<>(metadata.getGlobalRtDivState());
    withForeign.add(
        new BlobTransferMetadataEntry(
            ByteBuffer.wrap(GlobalRtDivBlobTransferUtils.getTopLevelKey(OTHER_PARTITION, BROKER_A)),
            ByteBuffer.wrap(value)));
    metadata.setGlobalRtDivState(withForeign);
    InMemoryStorageEngine receiver = new InMemoryStorageEngine(TOPIC);
    byte[] otherPartitionState = putState(receiver, OTHER_PARTITION, BROKER_A, "other-partition");
    StorageEngineMetadataService receiverMetadataService = newReceiverMetadataService(receiver);
    assertThrows(
        VeniceException.class,
        () -> newMetadataHandler(BROKERS).updateStorePartitionMetadata(receiverMetadataService, metadata));
    assertEquals(getState(receiver, OTHER_PARTITION, BROKER_A), otherPartitionState);
    assertNull(getState(receiver, PARTITION, BROKER_A));
  }

  @Test
  public void testReadEntriesSkipsBrokerWithMissingChunk() {
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    byte[] chunkKey = putChunkedState(donor, PARTITION, BROKER_A, "donor-a", 2);
    byte[] completeB = putState(donor, PARTITION, BROKER_B, "donor-b");
    donor.deleteGlobalRtDivMetadata(chunkKey);

    List<BlobTransferMetadataEntry> entries = GlobalRtDivBlobTransferUtils.readEntries(donor, PARTITION, BROKERS);

    assertEquals(entries.size(), 1);
    assertEquals(bytes(entries.get(0).getKey()), GlobalRtDivBlobTransferUtils.getTopLevelKey(PARTITION, BROKER_B));
    assertEquals(bytes(entries.get(0).getValue()), completeB);
  }

  /**
   * Batch-only, non-enabled and Da Vinci versions resolve no broker URLs: the donor must not ship the field at all, and
   * a receiver with restore disabled must not write any Global RT DIV record even if a donor sends some.
   */
  @Test
  public void testInactiveVersionNeitherShipsNorRestoresGlobalRtDivState() throws Exception {
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putState(donor, PARTITION, BROKER_A, "donor-a");

    BlobTransferPartitionMetadata inactiveMetadata = prepareDonorMetadata(donor, Collections.emptyList());
    assertNull(inactiveMetadata.getGlobalRtDivState());
    assertFalse(OBJECT_MAPPER.valueToTree(inactiveMetadata).has("globalRtDivState"));

    InMemoryStorageEngine receiver = new InMemoryStorageEngine(TOPIC);
    BlobTransferPartitionMetadata activeMetadata = roundTrip(prepareDonorMetadata(donor, BROKERS));
    newMetadataHandler(Collections.emptyList())
        .updateStorePartitionMetadata(newReceiverMetadataService(receiver), activeMetadata);
    assertNull(getState(receiver, PARTITION, BROKER_A));
  }

  @Test
  public void testIsGlobalRtDivActiveRequiresEnabledHybridVersion() {
    HybridStoreConfig hybridConfig = mock(HybridStoreConfig.class);
    Store store = mock(Store.class);
    assertTrue(GlobalRtDivBlobTransferUtils.isGlobalRtDivActive(store, mockVersion(true, true, hybridConfig)));
    assertFalse(GlobalRtDivBlobTransferUtils.isGlobalRtDivActive(store, mockVersion(true, true, null)), "batch-only");
    assertFalse(GlobalRtDivBlobTransferUtils.isGlobalRtDivActive(store, mockVersion(false, true, hybridConfig)));
    assertFalse(GlobalRtDivBlobTransferUtils.isGlobalRtDivActive(store, null));

    // Store-level hybrid config applies when the version does not carry its own
    assertFalse(GlobalRtDivBlobTransferUtils.isGlobalRtDivActive(store, mockVersion(true, false, hybridConfig)));
    doReturn(hybridConfig).when(store).getHybridStoreConfig();
    assertTrue(GlobalRtDivBlobTransferUtils.isGlobalRtDivActive(store, mockVersion(true, false, null)));
  }

  private static Version mockVersion(
      boolean globalRtDivEnabled,
      boolean useVersionLevelHybridConfig,
      HybridStoreConfig versionHybridConfig) {
    Version version = mock(Version.class);
    doReturn(globalRtDivEnabled).when(version).isGlobalRtDivEnabled();
    doReturn(useVersionLevelHybridConfig).when(version).isUseVersionLevelHybridConfig();
    doReturn(versionHybridConfig).when(version).getHybridStoreConfig();
    return version;
  }

  private static BlobTransferPartitionMetadata prepareDonorMetadata(
      InMemoryStorageEngine donor,
      Collection<String> globalRtDivBrokerUrls) {
    StorageEngineRepository repository = mock(StorageEngineRepository.class);
    doReturn(donor).when(repository).getLocalStorageEngine(TOPIC);
    StorageMetadataService donorMetadataService = mock(StorageMetadataService.class);
    doReturn(new StoreVersionState()).when(donorMetadataService).getStoreVersionState(any());
    OffsetRecord offsetRecord = new OffsetRecord(
        AvroProtocolDefinition.PARTITION_STATE.getSerializer(),
        DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING);
    doReturn(offsetRecord).when(donorMetadataService).getLastOffset(any(), anyInt(), any());
    BlobSnapshotManager snapshotManager = new BlobSnapshotManager(
        repository,
        donorMetadataService,
        60,
        BLOCK_BASED_TABLE,
        60,
        null,
        Thread.NORM_PRIORITY,
        topic -> globalRtDivBrokerUrls);
    try {
      return snapshotManager.withGlobalRtDivState(
          snapshotManager
              .prepareMetadata(new BlobTransferPayload("/tmp", STORE_NAME, VERSION, PARTITION, BLOCK_BASED_TABLE)));
    } finally {
      snapshotManager.shutdown();
    }
  }

  private static BlobTransferPartitionMetadata roundTrip(BlobTransferPartitionMetadata metadata) throws Exception {
    return OBJECT_MAPPER.readValue(OBJECT_MAPPER.writeValueAsBytes(metadata), BlobTransferPartitionMetadata.class);
  }

  private static StorageEngineMetadataService newReceiverMetadataService(InMemoryStorageEngine receiver) {
    StorageEngineRepository repository = mock(StorageEngineRepository.class);
    doReturn(receiver).when(repository).getLocalStorageEngine(TOPIC);
    return new StorageEngineMetadataService(repository, AvroProtocolDefinition.PARTITION_STATE.getSerializer());
  }

  private static P2PMetadataTransferHandler newMetadataHandler(Collection<String> globalRtDivBrokerUrls) {
    return new P2PMetadataTransferHandler(
        null,
        "/tmp",
        STORE_NAME,
        VERSION,
        PARTITION,
        BLOCK_BASED_TABLE,
        () -> null,
        globalRtDivBrokerUrls);
  }

  private static byte[] putState(InMemoryStorageEngine engine, int partition, String brokerUrl, String payload) {
    byte[] value = withSchemaHeader(1, payload.getBytes(StandardCharsets.UTF_8));
    engine.putGlobalRtDivMetadata(GlobalRtDivBlobTransferUtils.getTopLevelKey(partition, brokerUrl), value);
    return value;
  }

  private static byte[] getState(InMemoryStorageEngine engine, int partition, String brokerUrl) {
    return engine.getGlobalRtDivMetadata(GlobalRtDivBlobTransferUtils.getTopLevelKey(partition, brokerUrl));
  }

  private static byte[] bytes(ByteBuffer buffer) {
    return ByteUtils.extractByteArray(buffer);
  }

  /** @return the key of the first chunk */
  private static byte[] putChunkedState(
      InMemoryStorageEngine engine,
      int partition,
      String brokerUrl,
      String payload,
      int numChunks) {
    ChunkedValueManifest manifest = new ChunkedValueManifest();
    manifest.schemaId = 1;
    manifest.size = 0;
    manifest.keysWithChunkIdSuffix = new ArrayList<>();
    for (int i = 0; i < numChunks; i++) {
      byte[] chunkKey =
          (LeaderFollowerStoreIngestionTask.getGlobalRtDivKeyName(partition, brokerUrl) + "." + payload + "-chunk-" + i)
              .getBytes(StandardCharsets.UTF_8);
      engine.putGlobalRtDivMetadata(chunkKey, withSchemaHeader(-10, (payload + i).getBytes(StandardCharsets.UTF_8)));
      manifest.keysWithChunkIdSuffix.add(ByteBuffer.wrap(chunkKey));
    }
    int manifestSchemaId = AvroProtocolDefinition.CHUNKED_VALUE_MANIFEST.getCurrentProtocolVersion();
    byte[] manifestBytes = ChunkingUtils.CHUNKED_VALUE_MANIFEST_SERIALIZER.serialize(null, manifest);
    ByteUtils.writeInt(manifestBytes, manifestSchemaId, 0);
    engine.putGlobalRtDivMetadata(GlobalRtDivBlobTransferUtils.getTopLevelKey(partition, brokerUrl), manifestBytes);
    return bytes(manifest.keysWithChunkIdSuffix.get(0));
  }

  private static byte[] withSchemaHeader(int schemaId, byte[] payload) {
    return ByteUtils.prependIntHeaderToByteBuffer(ByteBuffer.wrap(payload), schemaId, false).array();
  }
}
