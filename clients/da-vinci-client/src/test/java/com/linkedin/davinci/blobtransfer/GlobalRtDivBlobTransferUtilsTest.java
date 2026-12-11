package com.linkedin.davinci.blobtransfer;

import static com.linkedin.davinci.blobtransfer.BlobTransferUtils.BlobTransferTableFormat.BLOCK_BASED_TABLE;
import static com.linkedin.venice.utils.TestUtils.DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.davinci.blobtransfer.client.P2PMetadataTransferHandler;
import com.linkedin.davinci.kafka.consumer.LeaderFollowerStoreIngestionTask;
import com.linkedin.davinci.storage.StorageEngineMetadataService;
import com.linkedin.davinci.storage.StorageEngineRepository;
import com.linkedin.davinci.storage.chunking.ChunkingUtils;
import com.linkedin.davinci.store.StoragePartitionConfig;
import com.linkedin.davinci.store.memory.InMemoryStorageEngine;
import com.linkedin.davinci.store.memory.InMemoryStoragePartition;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.kafka.protocol.GUID;
import com.linkedin.venice.kafka.protocol.state.StoreVersionState;
import com.linkedin.venice.offsets.OffsetRecord;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.storage.protocol.ChunkId;
import com.linkedin.venice.storage.protocol.ChunkedKeySuffix;
import com.linkedin.venice.storage.protocol.ChunkedValueManifest;
import com.linkedin.venice.utils.ByteUtils;
import com.linkedin.venice.utils.ObjectMapperFactory;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.mockito.InOrder;
import org.testng.annotations.Test;


public class GlobalRtDivBlobTransferUtilsTest {
  private static final String STORE_NAME = "test_store";
  private static final int VERSION = 1;
  private static final String TOPIC = STORE_NAME + "_v" + VERSION;
  private static final int PARTITION = 1;
  // Partition 12's keys share the "GLOBAL_RT_DIV_KEY.1" text prefix and must never be touched for partition 1
  private static final int OTHER_PARTITION = 12;
  private static final String BROKER_A = "broker-a:1234";
  private static final String BROKER_B = "broker-b:1234";
  private static final ObjectMapper OBJECT_MAPPER = ObjectMapperFactory.getInstance();

  /**
   * The receiver's partition state, including chunks no manifest references any more, is replaced by the donor's,
   * whether it came from an older lineage or a donor attempt that later failed. A donor that sends no state (older
   * version, or nothing to send) leaves none behind, even when its metadata update fails partway.
   */
  @Test
  public void testReceiverReplacesStaleStateWithDonorState() throws Exception {
    InMemoryStorageEngine receiver = new InMemoryStorageEngine(TOPIC);
    putState(receiver, PARTITION, BROKER_A, "stale", 2, 8);
    putState(receiver, PARTITION, BROKER_B, "stale", 0, 8);
    byte[] orphanChunkKey = chunkKey(PARTITION, BROKER_B, "orphan", 0);
    receiver.putGlobalRtDivMetadata(orphanChunkKey, withSchemaHeader(-10, new byte[8]));
    byte[] otherPartitionState = putState(receiver, OTHER_PARTITION, BROKER_A, "other", 0, 8);
    StorageEngineMetadataService receiverMetadataService = spy(newMetadataService(receiver));

    InMemoryStorageEngine donor = newDonor();
    putState(donor, PARTITION, BROKER_A, "donor", 3, 8);
    BlobTransferPartitionMetadata metadata = donorMetadata(donor);
    newMetadataHandler().updateStorePartitionMetadata(receiverMetadataService, metadata);

    assertEquals(readEntries(receiver).size(), 4);
    for (BlobTransferMetadataEntry entry: metadata.getGlobalRtDivState()) {
      assertEquals(receiver.getGlobalRtDivMetadata(bytes(entry.getKey())), bytes(entry.getValue()));
    }
    assertNull(receiver.getGlobalRtDivMetadata(chunkKey(PARTITION, BROKER_A, "stale", 0)));
    assertNull(receiver.getGlobalRtDivMetadata(orphanChunkKey));
    // A manifest is deleted before its chunks, so an interrupted cleanup never leaves it with missing chunks
    InOrder deletionOrder = inOrder(receiverMetadataService);
    deletionOrder.verify(receiverMetadataService).deleteGlobalRtDivMetadata(TOPIC, topLevelKey(PARTITION, BROKER_A));
    deletionOrder.verify(receiverMetadataService)
        .deleteGlobalRtDivMetadata(TOPIC, chunkKey(PARTITION, BROKER_A, "stale", 0));

    // The previous donor's state is dropped before this donor's offset record is written, even if a later step fails
    doThrow(new VeniceException("SVS update failed")).when(receiverMetadataService)
        .computeStoreVersionState(any(), any());
    metadata.setGlobalRtDivState(null);
    assertThrows(
        VeniceException.class,
        () -> newMetadataHandler().updateStorePartitionMetadata(receiverMetadataService, metadata));

    assertTrue(readEntries(receiver).isEmpty());
    assertFalse(receiver.getPartitionOffset(PARTITION, DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING).isPresent());
    assertEquals(getState(receiver, OTHER_PARTITION, BROKER_A), otherPartitionState);

    // A failed Global RT DIV write never publishes the donor's version-wide SVS, which rollback cannot undo
    clearInvocations(receiverMetadataService);
    doThrow(new VeniceException("DIV write failed")).when(receiverMetadataService)
        .putGlobalRtDivMetadata(any(), any(), any());
    BlobTransferPartitionMetadata failingMetadata = donorMetadata(donor);
    assertThrows(
        VeniceException.class,
        () -> newMetadataHandler().updateStorePartitionMetadata(receiverMetadataService, failingMetadata));
    verify(receiverMetadataService, never()).computeStoreVersionState(any(), any());
    assertTrue(readEntries(receiver).isEmpty());
    assertFalse(receiver.getPartitionOffset(PARTITION, DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING).isPresent());
  }

  /**
   * Records keyed outside the partition's Global RT DIV key range, and manifests referencing anything other than their
   * own shipped chunks, are rejected before the receiver's metadata changes.
   */
  @Test
  public void testRecordsOutsidePartitionKeySpaceAreRejectedBeforeAnyWrite() throws Exception {
    InMemoryStorageEngine receiver = new InMemoryStorageEngine(TOPIC);
    byte[] otherPartitionState = putState(receiver, OTHER_PARTITION, BROKER_A, "other", 0, 8);
    byte[] staleState = putState(receiver, PARTITION, BROKER_B, "stale", 0, 8);
    InMemoryStorageEngine donor = newDonor();
    putState(donor, PARTITION, BROKER_A, "donor", 2, 8);

    byte[] versionMetadataKey = "VERSION_METADATA".getBytes(StandardCharsets.UTF_8);
    List<BlobTransferMetadataEntry> foreignEntries = Arrays.asList(
        new BlobTransferMetadataEntry(ByteBuffer.wrap(versionMetadataKey), ByteBuffer.wrap(new byte[8])),
        new BlobTransferMetadataEntry(
            ByteBuffer.wrap(topLevelKey(OTHER_PARTITION, BROKER_A)),
            ByteBuffer.wrap(new byte[8])),
        new BlobTransferMetadataEntry(
            ByteBuffer.wrap(topLevelKey(PARTITION, BROKER_B)),
            ByteBuffer.wrap(manifestValue(manifestReferencing(versionMetadataKey)))),
        // Broker B's manifest may reference neither broker A's checkpoint nor a chunk of broker A's manifest
        new BlobTransferMetadataEntry(
            ByteBuffer.wrap(topLevelKey(PARTITION, BROKER_B)),
            ByteBuffer.wrap(manifestValue(manifestReferencing(topLevelKey(PARTITION, BROKER_A))))),
        new BlobTransferMetadataEntry(
            ByteBuffer.wrap(topLevelKey(PARTITION, BROKER_B)),
            ByteBuffer.wrap(manifestValue(manifestReferencing(chunkKey(PARTITION, BROKER_A, "donor", 0))))),
        // A second record under a shipped chunk's key would replace that chunk once written
        new BlobTransferMetadataEntry(
            ByteBuffer.wrap(chunkKey(PARTITION, BROKER_A, "donor", 0)),
            ByteBuffer.wrap(withSchemaHeader(1, new byte[8]))));
    for (BlobTransferMetadataEntry foreignEntry: foreignEntries) {
      BlobTransferPartitionMetadata metadata = donorMetadata(donor);
      List<BlobTransferMetadataEntry> entries = new ArrayList<>(metadata.getGlobalRtDivState());
      entries.add(foreignEntry);
      metadata.setGlobalRtDivState(entries);

      assertThrows(
          VeniceException.class,
          () -> newMetadataHandler().updateStorePartitionMetadata(newMetadataService(receiver), metadata));
      assertNull(getState(receiver, PARTITION, BROKER_A));
      assertEquals(getState(receiver, PARTITION, BROKER_B), staleState);
      assertEquals(getState(receiver, OTHER_PARTITION, BROKER_A), otherPartitionState);
    }

    // Broker A's manifest may not reference another broker's keys, even ones holding chunks while that broker's own
    // manifest is absent: version-topic replay can restore that broker's checkpoint under the same key
    for (byte[] otherBrokerKey: Arrays
        .asList(topLevelKey(PARTITION, BROKER_B), chunkKey(PARTITION, BROKER_A + "5", "other", 0))) {
      List<BlobTransferMetadataEntry> entries = Arrays.asList(
          new BlobTransferMetadataEntry(
              ByteBuffer.wrap(otherBrokerKey),
              ByteBuffer.wrap(withSchemaHeader(-10, new byte[8]))),
          new BlobTransferMetadataEntry(
              ByteBuffer.wrap(topLevelKey(PARTITION, BROKER_A)),
              ByteBuffer.wrap(manifestValue(manifestReferencing(otherBrokerKey)))));
      assertThrows(VeniceException.class, () -> GlobalRtDivBlobTransferUtils.validateEntries(entries, PARTITION));
    }
  }

  /**
   * A transfer of a Global RT DIV version ships the state captured with its snapshot, never newer state that the
   * snapshot's data may not cover. Client-origin transfers strip it without mutating the cached snapshot metadata.
   */
  @Test
  public void testDonorAttachesSnapshotTimeStateOnlyForActiveVersions() {
    InMemoryStorageEngine donor = newDonor();
    byte[] snapshotTimeState = putState(donor, PARTITION, BROKER_A, "donor", 0, 8);

    BlobSnapshotManager activeManager = newSnapshotManager(donor, true);
    BlobSnapshotManager inactiveManager = newSnapshotManager(donor, false);
    try {
      BlobTransferPartitionMetadata snapshotMetadata = transferMetadata(activeManager);
      putState(donor, PARTITION, BROKER_A, "newer", 0, 16);
      putState(donor, PARTITION, BROKER_B, "newer", 0, 8);

      List<BlobTransferMetadataEntry> shipped = transferMetadata(activeManager).getGlobalRtDivState();
      assertEquals(shipped.size(), 1);
      assertEquals(bytes(shipped.get(0).getValue()), snapshotTimeState);
      assertNull(snapshotMetadata.withoutGlobalRtDivState().getGlobalRtDivState());
      assertEquals(snapshotMetadata.getGlobalRtDivState().size(), 1);

      BlobTransferPartitionMetadata inactiveMetadata = transferMetadata(inactiveManager);
      assertNull(inactiveMetadata.getGlobalRtDivState());
      assertSame(inactiveMetadata.withoutGlobalRtDivState(), inactiveMetadata);
    } finally {
      activeManager.shutdown();
      inactiveManager.shutdown();
    }
  }

  @Test
  public void testSnapshotCreationFailureDoesNotLeakActiveUserCount() {
    InMemoryStorageEngine donor = newDonor();
    byte[] snapshotTimeState = putState(donor, PARTITION, BROKER_A, "donor", 0, 8);
    StorageEngineMetadataService metadataService = spy(newMetadataService(donor));
    doThrow(new VeniceException("metadata scan failed")).doCallRealMethod()
        .when(metadataService)
        .forEachGlobalRtDivMetadata(any(), any(), any());

    BlobSnapshotManager snapshotManager = newSnapshotManager(donor, metadataService, true);
    try {
      AtomicBoolean successCounted = new AtomicBoolean(false);
      assertThrows(VeniceException.class, () -> snapshotManager.getTransferMetadata(newPayload(), successCounted));
      assertFalse(successCounted.get());
      assertEquals(snapshotManager.getConcurrentSnapshotUsers(TOPIC, PARTITION), 0);

      BlobTransferPartitionMetadata metadata = snapshotManager.getTransferMetadata(newPayload(), successCounted);
      assertTrue(successCounted.get());
      assertEquals(snapshotManager.getConcurrentSnapshotUsers(TOPIC, PARTITION), 1);
      List<BlobTransferMetadataEntry> shipped = metadata.getGlobalRtDivState();
      assertEquals(shipped.size(), 1);
      assertEquals(bytes(shipped.get(0).getValue()), snapshotTimeState);
    } finally {
      snapshotManager.shutdown();
    }
  }

  @Test
  public void testReadEntriesOmitsAllStateOverBudget() {
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putState(donor, PARTITION, BROKER_A, "donor", 3, 600);
    putState(donor, PARTITION, BROKER_B, "donor", 0, 8);

    assertEquals(
        GlobalRtDivBlobTransferUtils.readEntries(newMetadataService(donor), TOPIC, PARTITION, 10000).size(),
        5);
    assertTrue(GlobalRtDivBlobTransferUtils.readEntries(newMetadataService(donor), TOPIC, PARTITION, 1000).isEmpty());
  }

  @Test
  public void testReadEntriesOmitsIncompleteManifestWhileKeepingChunksAndValidBrokers() {
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putState(donor, PARTITION, BROKER_A, "partial", 2, 8);
    donor.deleteGlobalRtDivMetadata(chunkKey(PARTITION, BROKER_A, "partial", 0));
    byte[] validState = putState(donor, PARTITION, BROKER_B, "valid", 0, 8);

    List<BlobTransferMetadataEntry> entries = readEntries(donor);

    // Broker A's incomplete manifest is omitted, while its remaining chunk and Broker B's valid state are kept.
    assertEquals(entries.size(), 2);
    GlobalRtDivBlobTransferUtils.validateEntries(entries, PARTITION);
    assertTrue(entries.stream().noneMatch(e -> Arrays.equals(bytes(e.getKey()), topLevelKey(PARTITION, BROKER_A))));
    assertTrue(
        entries.stream().anyMatch(e -> Arrays.equals(bytes(e.getKey()), chunkKey(PARTITION, BROKER_A, "partial", 1))));
    assertTrue(entries.stream().anyMatch(e -> Arrays.equals(bytes(e.getValue()), validState)));
  }

  private static List<BlobTransferMetadataEntry> readEntries(InMemoryStorageEngine engine) {
    return GlobalRtDivBlobTransferUtils.readEntries(newMetadataService(engine), TOPIC, PARTITION);
  }

  private static InMemoryStorageEngine newDonor() {
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC) {
      @Override
      public InMemoryStoragePartition createStoragePartition(StoragePartitionConfig storagePartitionConfig) {
        return new InMemoryStoragePartition(storagePartitionConfig.getPartitionId()) {
          @Override
          public void createSnapshot() {
          }
        };
      }
    };
    donor.addStoragePartitionIfAbsent(PARTITION);
    return donor;
  }

  private static BlobTransferPartitionMetadata transferMetadata(BlobSnapshotManager snapshotManager) {
    return snapshotManager.getTransferMetadata(newPayload(), new AtomicBoolean());
  }

  private static BlobSnapshotManager newSnapshotManager(InMemoryStorageEngine donor, boolean globalRtDivEnabled) {
    return newSnapshotManager(donor, spy(newMetadataService(donor)), globalRtDivEnabled);
  }

  private static BlobSnapshotManager newSnapshotManager(
      InMemoryStorageEngine donor,
      StorageEngineMetadataService metadataService,
      boolean globalRtDivEnabled) {
    StorageEngineRepository repository = mock(StorageEngineRepository.class);
    doReturn(donor).when(repository).getLocalStorageEngine(TOPIC);
    doReturn(new StoreVersionState()).when(metadataService).getStoreVersionState(any());
    OffsetRecord offsetRecord = new OffsetRecord(
        AvroProtocolDefinition.PARTITION_STATE.getSerializer(),
        DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING);
    offsetRecord.endOfPushReceived();
    doReturn(offsetRecord).when(metadataService).getLastOffset(any(), anyInt(), any());
    return new BlobSnapshotManager(
        repository,
        metadataService,
        60,
        BLOCK_BASED_TABLE,
        60,
        null,
        Thread.NORM_PRIORITY,
        topic -> globalRtDivEnabled);
  }

  private static BlobTransferPayload newPayload() {
    return new BlobTransferPayload("/tmp", STORE_NAME, VERSION, PARTITION, BLOCK_BASED_TABLE);
  }

  /** @return the metadata a donor sends for {@link #PARTITION}, after a JSON round trip */
  private static BlobTransferPartitionMetadata donorMetadata(InMemoryStorageEngine donor) throws Exception {
    BlobSnapshotManager snapshotManager = newSnapshotManager(donor, true);
    try {
      BlobTransferPartitionMetadata metadata = transferMetadata(snapshotManager);
      return OBJECT_MAPPER.readValue(OBJECT_MAPPER.writeValueAsBytes(metadata), BlobTransferPartitionMetadata.class);
    } finally {
      snapshotManager.shutdown();
    }
  }

  private static StorageEngineMetadataService newMetadataService(InMemoryStorageEngine engine) {
    StorageEngineRepository repository = mock(StorageEngineRepository.class);
    doReturn(engine).when(repository).getLocalStorageEngine(TOPIC);
    return new StorageEngineMetadataService(repository, AvroProtocolDefinition.PARTITION_STATE.getSerializer());
  }

  private static P2PMetadataTransferHandler newMetadataHandler() {
    return new P2PMetadataTransferHandler(
        null,
        "/tmp",
        STORE_NAME,
        VERSION,
        PARTITION,
        BLOCK_BASED_TABLE,
        () -> null,
        true);
  }

  /**
   * Stores a broker's state as one record when {@code numChunks} is 0, otherwise as a manifest referencing
   * {@code numChunks} chunks of {@code payloadSize} bytes each, keyed under the broker's key and {@code tag}.
   *
   * @return the top-level record
   */
  private static byte[] putState(
      InMemoryStorageEngine engine,
      int partition,
      String brokerUrl,
      String tag,
      int numChunks,
      int payloadSize) {
    byte[] topLevelValue;
    if (numChunks == 0) {
      topLevelValue = withSchemaHeader(1, new byte[payloadSize]);
    } else {
      ChunkedValueManifest manifest = new ChunkedValueManifest();
      manifest.schemaId = 1;
      manifest.size = numChunks * payloadSize;
      manifest.keysWithChunkIdSuffix = new ArrayList<>();
      for (int i = 0; i < numChunks; i++) {
        byte[] chunkKey = chunkKey(partition, brokerUrl, tag, i);
        engine.putGlobalRtDivMetadata(chunkKey, withSchemaHeader(-10, new byte[payloadSize]));
        manifest.keysWithChunkIdSuffix.add(ByteBuffer.wrap(chunkKey));
      }
      topLevelValue = manifestValue(manifest);
    }
    engine.putGlobalRtDivMetadata(topLevelKey(partition, brokerUrl), topLevelValue);
    return topLevelValue;
  }

  private static byte[] rawKey(int partition, String brokerUrl) {
    return LeaderFollowerStoreIngestionTask.getGlobalRtDivKeyName(partition, brokerUrl)
        .getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] topLevelKey(int partition, String brokerUrl) {
    return ChunkingUtils.KEY_WITH_CHUNKING_SUFFIX_SERIALIZER.serializeNonChunkedKey(rawKey(partition, brokerUrl));
  }

  /** @return a chunk key as VeniceWriter writes it: the broker's key plus a chunk suffix distinguished by {@code tag} */
  private static byte[] chunkKey(int partition, String brokerUrl, String tag, int chunkIndex) {
    GUID producerGuid = new GUID();
    producerGuid.bytes(new byte[16]);
    ChunkedKeySuffix suffix = new ChunkedKeySuffix();
    suffix.isChunk = true;
    suffix.chunkId = new ChunkId(producerGuid, tag.hashCode(), 0, chunkIndex);
    return ChunkingUtils.KEY_WITH_CHUNKING_SUFFIX_SERIALIZER.serializeChunkedKey(rawKey(partition, brokerUrl), suffix)
        .array();
  }

  private static ChunkedValueManifest manifestReferencing(byte[] key) {
    return new ChunkedValueManifest(Collections.singletonList(ByteBuffer.wrap(key)), 1, 8);
  }

  private static byte[] manifestValue(ChunkedValueManifest manifest) {
    byte[] value = ChunkingUtils.CHUNKED_VALUE_MANIFEST_SERIALIZER.serialize(null, manifest);
    ByteUtils.writeInt(value, AvroProtocolDefinition.CHUNKED_VALUE_MANIFEST.getCurrentProtocolVersion(), 0);
    return value;
  }

  private static byte[] getState(InMemoryStorageEngine engine, int partition, String brokerUrl) {
    return engine.getGlobalRtDivMetadata(topLevelKey(partition, brokerUrl));
  }

  private static byte[] bytes(ByteBuffer buffer) {
    return ByteUtils.extractByteArray(buffer);
  }

  private static byte[] withSchemaHeader(int schemaId, byte[] payload) {
    return ByteUtils.prependIntHeaderToByteBuffer(ByteBuffer.wrap(payload), schemaId, false).array();
  }
}
