package com.linkedin.davinci.blobtransfer;

import static com.linkedin.davinci.blobtransfer.BlobTransferUtils.BlobTransferTableFormat.BLOCK_BASED_TABLE;
import static com.linkedin.venice.utils.TestUtils.DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;

import com.linkedin.davinci.storage.StorageEngineRepository;
import com.linkedin.davinci.storage.StorageMetadataService;
import com.linkedin.davinci.storage.chunking.ChunkingUtils;
import com.linkedin.davinci.store.memory.InMemoryStorageEngine;
import com.linkedin.venice.kafka.protocol.state.StoreVersionState;
import com.linkedin.venice.offsets.OffsetRecord;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.storage.protocol.ChunkedValueManifest;
import com.linkedin.venice.utils.ByteUtils;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import org.testng.annotations.Test;


public class GlobalRtDivBlobTransferMetadataTest {
  private static final String STORE_NAME = "test_store";
  private static final int VERSION = 1;
  private static final String TOPIC = STORE_NAME + "_v" + VERSION;
  private static final int PARTITION = 1;
  private static final String BROKER_A = "broker-a:1234";
  private static final String BROKER_B = "broker-b:1234";
  private static final List<String> BROKERS = Arrays.asList(BROKER_A, BROKER_B);

  /**
   * Snapshot metadata is cached for the snapshot's lifetime and shared by concurrent transfers, so it must not hold the
   * Global RT DIV records; each transfer gets them on its own copy.
   */
  @Test
  public void testGlobalRtDivStateIsAttachedPerTransferWithoutMutatingSnapshotMetadata() {
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putState(donor, BROKER_A, 3, 8);
    putState(donor, BROKER_B, 0, 8);
    BlobSnapshotManager snapshotManager = newSnapshotManager(donor, BROKERS);
    try {
      BlobTransferPartitionMetadata snapshotMetadata = snapshotManager.prepareMetadata(newPayload());
      assertNull(snapshotMetadata.getGlobalRtDivState());

      BlobTransferPartitionMetadata first = snapshotManager.withGlobalRtDivState(snapshotMetadata);
      BlobTransferPartitionMetadata second = snapshotManager.withGlobalRtDivState(snapshotMetadata);

      assertNull(snapshotMetadata.getGlobalRtDivState());
      assertNotSame(first, snapshotMetadata);
      assertNotSame(first, second);
      assertNotSame(first.getGlobalRtDivState(), second.getGlobalRtDivState());
      assertEquals(first.getGlobalRtDivState().size(), 5, "3 chunks and a manifest for broker A, one record for B");
      assertSame(first.getOffsetRecord(), snapshotMetadata.getOffsetRecord());
      assertSame(first.getStoreVersionState(), snapshotMetadata.getStoreVersionState());
      assertEquals(first.getTopicName(), TOPIC);
      assertEquals(first.getPartitionId(), PARTITION);
    } finally {
      snapshotManager.shutdown();
    }
  }

  @Test
  public void testInactiveVersionSendsSnapshotMetadataUnchanged() {
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putState(donor, BROKER_A, 0, 8);
    BlobSnapshotManager snapshotManager = newSnapshotManager(donor, Collections.emptyList());
    try {
      BlobTransferPartitionMetadata snapshotMetadata = snapshotManager.prepareMetadata(newPayload());
      assertSame(snapshotManager.withGlobalRtDivState(snapshotMetadata), snapshotMetadata);
      assertNull(snapshotMetadata.getGlobalRtDivState());
    } finally {
      snapshotManager.shutdown();
    }
  }

  /**
   * A broker whose state would exceed the transfer budget is left out as a whole, never partially, while a later
   * broker that still fits is shipped.
   */
  @Test
  public void testReadEntriesOmitsWholeBrokerOverBudget() {
    InMemoryStorageEngine donor = new InMemoryStorageEngine(TOPIC);
    putState(donor, BROKER_A, 3, 600);
    byte[] stateB = putState(donor, BROKER_B, 0, 10);

    List<BlobTransferMetadataEntry> entries = GlobalRtDivBlobTransferUtils.readEntries(donor, PARTITION, BROKERS, 1000);

    assertEquals(entries.size(), 1);
    assertEquals(
        ByteUtils.extractByteArray(entries.get(0).getKey()),
        GlobalRtDivBlobTransferUtils.getTopLevelKey(PARTITION, BROKER_B));
    assertEquals(ByteUtils.extractByteArray(entries.get(0).getValue()), stateB);

    assertEquals(GlobalRtDivBlobTransferUtils.readEntries(donor, PARTITION, BROKERS, Long.MAX_VALUE).size(), 5);
  }

  /**
   * An oversized chunked state is rejected from its manifest's declared size, before any of its chunks are read.
   */
  @Test
  public void testReadEntriesRejectsOversizedChunkedStateBeforeReadingChunks() {
    InMemoryStorageEngine donor = spy(new InMemoryStorageEngine(TOPIC));
    putState(donor, BROKER_A, 3, 600);
    byte[] stateB = putState(donor, BROKER_B, 0, 10);

    List<BlobTransferMetadataEntry> entries = GlobalRtDivBlobTransferUtils.readEntries(donor, PARTITION, BROKERS, 1000);

    assertEquals(entries.size(), 1);
    assertEquals(ByteUtils.extractByteArray(entries.get(0).getValue()), stateB);
    for (int i = 0; i < 3; i++) {
      verify(donor, never()).getGlobalRtDivMetadata((BROKER_A + "-chunk-" + i).getBytes());
    }
  }

  private static BlobSnapshotManager newSnapshotManager(InMemoryStorageEngine donor, Collection<String> brokerUrls) {
    StorageEngineRepository repository = mock(StorageEngineRepository.class);
    doReturn(donor).when(repository).getLocalStorageEngine(TOPIC);
    StorageMetadataService metadataService = mock(StorageMetadataService.class);
    doReturn(new StoreVersionState()).when(metadataService).getStoreVersionState(any());
    OffsetRecord offsetRecord = new OffsetRecord(
        AvroProtocolDefinition.PARTITION_STATE.getSerializer(),
        DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING);
    doReturn(offsetRecord).when(metadataService).getLastOffset(any(), anyInt(), any());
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

  /**
   * Stores a broker's state as a single record when {@code numChunks} is 0, otherwise as a manifest referencing
   * {@code numChunks} chunks of {@code payloadSize} bytes each.
   *
   * @return the top-level record
   */
  private static byte[] putState(InMemoryStorageEngine engine, String brokerUrl, int numChunks, int payloadSize) {
    byte[] topLevelKey = GlobalRtDivBlobTransferUtils.getTopLevelKey(PARTITION, brokerUrl);
    byte[] topLevelValue;
    if (numChunks == 0) {
      topLevelValue = withSchemaHeader(1, new byte[payloadSize]);
    } else {
      ChunkedValueManifest manifest = new ChunkedValueManifest();
      manifest.schemaId = 1;
      manifest.size = numChunks * payloadSize;
      manifest.keysWithChunkIdSuffix = new ArrayList<>();
      for (int i = 0; i < numChunks; i++) {
        byte[] chunkKey = (brokerUrl + "-chunk-" + i).getBytes();
        engine.putGlobalRtDivMetadata(chunkKey, withSchemaHeader(-10, new byte[payloadSize]));
        manifest.keysWithChunkIdSuffix.add(ByteBuffer.wrap(chunkKey));
      }
      topLevelValue = ChunkingUtils.CHUNKED_VALUE_MANIFEST_SERIALIZER.serialize(null, manifest);
      ByteUtils.writeInt(topLevelValue, AvroProtocolDefinition.CHUNKED_VALUE_MANIFEST.getCurrentProtocolVersion(), 0);
    }
    engine.putGlobalRtDivMetadata(topLevelKey, topLevelValue);
    return topLevelValue;
  }

  private static byte[] withSchemaHeader(int schemaId, byte[] payload) {
    return ByteUtils.prependIntHeaderToByteBuffer(ByteBuffer.wrap(payload), schemaId, false).array();
  }
}
