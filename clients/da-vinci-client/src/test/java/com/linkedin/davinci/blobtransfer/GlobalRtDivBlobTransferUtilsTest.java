package com.linkedin.davinci.blobtransfer;

import static com.linkedin.davinci.blobtransfer.BlobTransferUtils.BlobTransferTableFormat.BLOCK_BASED_TABLE;
import static com.linkedin.venice.utils.TestUtils.DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.davinci.blobtransfer.client.P2PMetadataTransferHandler;
import com.linkedin.davinci.kafka.consumer.LeaderFollowerStoreIngestionTask;
import com.linkedin.davinci.storage.StorageEngineMetadataService;
import com.linkedin.davinci.storage.StorageEngineRepository;
import com.linkedin.davinci.storage.StorageMetadataService;
import com.linkedin.davinci.storage.chunking.ChunkingUtils;
import com.linkedin.davinci.store.memory.InMemoryStorageEngine;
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
  private static final String BROKER_C = "broker-c:1234";
  private static final List<String> BROKERS = Arrays.asList(BROKER_A, BROKER_B);
  private static final ObjectMapper OBJECT_MAPPER = ObjectMapperFactory.getInstance();

  /**
   * The receiver's partition state is replaced by the donor's, whether it came from an older lineage or a donor attempt
   * that later failed. A donor that sends no state (older version, or nothing to send) leaves none behind, even when its
   * metadata update fails partway.
   */
  @Test
  public void testReceiverReplacesStaleStateWithDonorState() throws Exception {
    InMemoryStorageEngine receiver = new InMemoryStorageEngine(TOPIC);
    putState(receiver, PARTITION, BROKER_A, "stale", 2, 8);
    putState(receiver, PARTITION, BROKER_B, "stale", 0, 8);
    byte[] otherPartitionState = putState(receiver, OTHER_PARTITION, BROKER_A, "other", 0, 8);
    StorageEngineMetadataService receiverMetadataService = newReceiverMetadataService(receiver);

    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putState(donor, PARTITION, BROKER_A, "donor", 3, 8);
    BlobTransferPartitionMetadata metadata = donorMetadata(donor);
    newMetadataHandler().updateStorePartitionMetadata(receiverMetadataService, metadata);

    assertEquals(GlobalRtDivBlobTransferUtils.readEntries(receiver, PARTITION, BROKERS).size(), 4);
    for (BlobTransferMetadataEntry entry: metadata.getGlobalRtDivState()) {
      assertEquals(receiver.getGlobalRtDivMetadata(bytes(entry.getKey())), bytes(entry.getValue()));
    }
    assertNull(receiver.getGlobalRtDivMetadata(chunkKey(PARTITION, BROKER_A, "stale", 0)));

    // The previous donor's state is dropped before this donor's offset record is written, even if a later step fails
    StorageEngineMetadataService failingMetadataService = spy(receiverMetadataService);
    doThrow(new VeniceException("SVS update failed")).when(failingMetadataService)
        .computeStoreVersionState(any(), any());
    metadata.setGlobalRtDivState(null);
    assertThrows(
        VeniceException.class,
        () -> newMetadataHandler().updateStorePartitionMetadata(failingMetadataService, metadata));

    assertTrue(GlobalRtDivBlobTransferUtils.readEntries(receiver, PARTITION, BROKERS).isEmpty());
    assertNull(receiver.getGlobalRtDivMetadata(chunkKey(PARTITION, BROKER_A, "donor", 0)));
    assertEquals(getState(receiver, OTHER_PARTITION, BROKER_A), otherPartitionState);
  }

  @Test
  public void testRecordsOutsidePartitionKeySpaceAreRejectedBeforeAnyWrite() throws Exception {
    InMemoryStorageEngine receiver = new InMemoryStorageEngine(TOPIC);
    byte[] otherPartitionState = putState(receiver, OTHER_PARTITION, BROKER_A, "other", 0, 8);
    byte[] staleState = putState(receiver, PARTITION, BROKER_B, "stale", 0, 8);
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putState(donor, PARTITION, BROKER_A, "donor", 2, 8);

    List<byte[]> foreignKeys = Arrays.asList(
        "VERSION_METADATA".getBytes(StandardCharsets.UTF_8),
        GlobalRtDivBlobTransferUtils.getTopLevelKey(OTHER_PARTITION, BROKER_A),
        GlobalRtDivBlobTransferUtils.getTopLevelKey(PARTITION, BROKER_C),
        chunkKey(PARTITION, BROKER_A, "unreferenced", 0));
    for (byte[] foreignKey: foreignKeys) {
      BlobTransferPartitionMetadata metadata = donorMetadata(donor);
      List<BlobTransferMetadataEntry> entries = new ArrayList<>(metadata.getGlobalRtDivState());
      entries.add(new BlobTransferMetadataEntry(ByteBuffer.wrap(foreignKey), ByteBuffer.wrap(new byte[8])));
      metadata.setGlobalRtDivState(entries);

      assertThrows(
          VeniceException.class,
          () -> newMetadataHandler().updateStorePartitionMetadata(newReceiverMetadataService(receiver), metadata));
      assertNull(getState(receiver, PARTITION, BROKER_A));
      assertEquals(getState(receiver, PARTITION, BROKER_B), staleState);
      assertEquals(getState(receiver, OTHER_PARTITION, BROKER_A), otherPartitionState);
    }

    // A manifest may not reference the key of another broker whose URL merely extends its own
    byte[] collidingKey = GlobalRtDivBlobTransferUtils.getTopLevelKey(PARTITION, BROKER_A + "5");
    ChunkedValueManifest manifest =
        new ChunkedValueManifest(Collections.singletonList(ByteBuffer.wrap(collidingKey)), 1, 8);
    List<BlobTransferMetadataEntry> collision = Arrays.asList(
        new BlobTransferMetadataEntry(ByteBuffer.wrap(collidingKey), ByteBuffer.wrap(new byte[8])),
        new BlobTransferMetadataEntry(
            ByteBuffer.wrap(GlobalRtDivBlobTransferUtils.getTopLevelKey(PARTITION, BROKER_A)),
            ByteBuffer.wrap(manifestValue(manifest))));
    assertThrows(
        VeniceException.class,
        () -> GlobalRtDivBlobTransferUtils.validateEntries(collision, PARTITION, BROKERS));
  }

  /**
   * The cached snapshot metadata never holds the records; each transfer of a Global RT DIV version gets its own copy.
   */
  @Test
  public void testDonorAttachesStatePerTransferOnlyForActiveVersions() {
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putState(donor, PARTITION, BROKER_A, "donor", 0, 8);

    BlobSnapshotManager activeManager = newSnapshotManager(donor, BROKERS);
    BlobSnapshotManager inactiveManager = newSnapshotManager(donor, Collections.emptyList());
    try {
      BlobTransferPartitionMetadata snapshotMetadata = activeManager.prepareMetadata(newPayload());
      assertEquals(activeManager.withGlobalRtDivState(snapshotMetadata).getGlobalRtDivState().size(), 1);
      assertNull(snapshotMetadata.getGlobalRtDivState());

      assertSame(inactiveManager.withGlobalRtDivState(snapshotMetadata), snapshotMetadata);
    } finally {
      activeManager.shutdown();
      inactiveManager.shutdown();
    }
  }

  /**
   * Over-budget and incomplete broker states are omitted whole; an oversized chunked state is rejected from its manifest
   * before any chunk is read.
   */
  @Test
  public void testReadEntriesOmitsOverBudgetAndIncompleteBrokersWhole() {
    InMemoryStorageEngine donor = spy(new InMemoryStorageEngine(TOPIC));
    putState(donor, PARTITION, BROKER_A, "donor", 3, 600);
    putState(donor, PARTITION, BROKER_B, "donor", 2, 8);
    donor.deleteGlobalRtDivMetadata(chunkKey(PARTITION, BROKER_B, "donor", 1));
    byte[] stateC = putState(donor, PARTITION, BROKER_C, "donor", 0, 8);

    List<BlobTransferMetadataEntry> entries =
        GlobalRtDivBlobTransferUtils.readEntries(donor, PARTITION, Arrays.asList(BROKER_A, BROKER_B, BROKER_C), 1000);

    assertEquals(entries.size(), 1);
    assertEquals(bytes(entries.get(0).getValue()), stateC);
    verify(donor, never()).getGlobalRtDivMetadata(chunkKey(PARTITION, BROKER_A, "donor", 0));
  }

  private static BlobSnapshotManager newSnapshotManager(InMemoryStorageEngine donor, Collection<String> brokerUrls) {
    StorageEngineRepository repository = mock(StorageEngineRepository.class);
    doReturn(donor).when(repository).getLocalStorageEngine(TOPIC);
    StorageMetadataService metadataService = mock(StorageMetadataService.class);
    doReturn(new StoreVersionState()).when(metadataService).getStoreVersionState(any());
    doReturn(
        new OffsetRecord(
            AvroProtocolDefinition.PARTITION_STATE.getSerializer(),
            DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING))
        .when(metadataService)
        .getLastOffset(any(), anyInt(), any());
    return new BlobSnapshotManager(
        repository,
        metadataService,
        60,
        BLOCK_BASED_TABLE,
        60,
        null,
        Thread.NORM_PRIORITY,
        topic -> brokerUrls);
  }

  private static BlobTransferPayload newPayload() {
    return new BlobTransferPayload("/tmp", STORE_NAME, VERSION, PARTITION, BLOCK_BASED_TABLE);
  }

  /** @return the metadata a donor sends for {@link #PARTITION}, after a JSON round trip */
  private static BlobTransferPartitionMetadata donorMetadata(InMemoryStorageEngine donor) throws Exception {
    BlobSnapshotManager snapshotManager = newSnapshotManager(donor, BROKERS);
    try {
      BlobTransferPartitionMetadata metadata =
          snapshotManager.withGlobalRtDivState(snapshotManager.prepareMetadata(newPayload()));
      return OBJECT_MAPPER.readValue(OBJECT_MAPPER.writeValueAsBytes(metadata), BlobTransferPartitionMetadata.class);
    } finally {
      snapshotManager.shutdown();
    }
  }

  private static StorageEngineMetadataService newReceiverMetadataService(InMemoryStorageEngine receiver) {
    StorageEngineRepository repository = mock(StorageEngineRepository.class);
    doReturn(receiver).when(repository).getLocalStorageEngine(TOPIC);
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
        BROKERS);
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
    engine.putGlobalRtDivMetadata(GlobalRtDivBlobTransferUtils.getTopLevelKey(partition, brokerUrl), topLevelValue);
    return topLevelValue;
  }

  /** @return a chunk key as VeniceWriter writes it: the broker's key plus a chunk suffix distinguished by {@code tag} */
  private static byte[] chunkKey(int partition, String brokerUrl, String tag, int chunkIndex) {
    GUID producerGuid = new GUID();
    producerGuid.bytes(new byte[16]);
    ChunkedKeySuffix suffix = new ChunkedKeySuffix();
    suffix.isChunk = true;
    suffix.chunkId = new ChunkId(producerGuid, tag.hashCode(), 0, chunkIndex);
    byte[] rawKey =
        LeaderFollowerStoreIngestionTask.getGlobalRtDivKeyName(partition, brokerUrl).getBytes(StandardCharsets.UTF_8);
    return ChunkingUtils.KEY_WITH_CHUNKING_SUFFIX_SERIALIZER.serializeChunkedKey(rawKey, suffix).array();
  }

  private static byte[] manifestValue(ChunkedValueManifest manifest) {
    byte[] value = ChunkingUtils.CHUNKED_VALUE_MANIFEST_SERIALIZER.serialize(null, manifest);
    ByteUtils.writeInt(value, AvroProtocolDefinition.CHUNKED_VALUE_MANIFEST.getCurrentProtocolVersion(), 0);
    return value;
  }

  private static byte[] getState(InMemoryStorageEngine engine, int partition, String brokerUrl) {
    return engine.getGlobalRtDivMetadata(GlobalRtDivBlobTransferUtils.getTopLevelKey(partition, brokerUrl));
  }

  private static byte[] bytes(ByteBuffer buffer) {
    return ByteUtils.extractByteArray(buffer);
  }

  private static byte[] withSchemaHeader(int schemaId, byte[] payload) {
    return ByteUtils.prependIntHeaderToByteBuffer(ByteBuffer.wrap(payload), schemaId, false).array();
  }
}
