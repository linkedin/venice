package com.linkedin.davinci.store.rocksdb;

import static com.linkedin.davinci.store.AbstractStorageEngine.METADATA_PARTITION_ID;
import static com.linkedin.venice.utils.TestUtils.DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.davinci.config.VeniceStoreVersionConfig;
import com.linkedin.davinci.stats.AggVersionedStorageEngineStats;
import com.linkedin.davinci.storage.StorageService;
import com.linkedin.davinci.store.AbstractStorageEngineTest;
import com.linkedin.davinci.store.StorageEngine;
import com.linkedin.davinci.store.StorageEngineAccessor;
import com.linkedin.venice.kafka.protocol.GUID;
import com.linkedin.venice.kafka.protocol.state.ProducerPartitionState;
import com.linkedin.venice.kafka.protocol.state.StoreVersionState;
import com.linkedin.venice.kafka.validation.SegmentStatus;
import com.linkedin.venice.kafka.validation.checksum.CheckSumType;
import com.linkedin.venice.meta.PersistenceType;
import com.linkedin.venice.meta.ReadOnlyStoreRepository;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.offsets.OffsetRecord;
import com.linkedin.venice.pubsub.adapter.kafka.common.ApacheKafkaOffsetPosition;
import com.linkedin.venice.pubsub.api.PubSubPosition;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.VeniceProperties;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Set;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;


public class RocksDBStorageEngineTest extends AbstractStorageEngineTest<RocksDBStorageEngine> {
  private static final int PARTITION_ID = 0;
  private StorageService storageService;
  private VeniceStoreVersionConfig storeConfig;
  private static final String storeName = Utils.getUniqueString("rocksdb_store_test");
  private final ReadOnlyStoreRepository mockReadOnlyStoreRepository = mock(ReadOnlyStoreRepository.class);
  private static final int versionNumber = 0;
  private static final String topicName = Version.composeKafkaTopic(storeName, versionNumber);
  private int testCount = 0;

  @Override
  public void createStorageEngineForTest() {
    Version mockVersion = mock(Version.class);
    when(mockVersion.isActiveActiveReplicationEnabled()).thenReturn(false);
    Store mockStore = mock(Store.class);
    when(mockStore.getVersion(versionNumber)).thenReturn(mockVersion);
    when(mockReadOnlyStoreRepository.getStoreOrThrow(storeName)).thenReturn(mockStore);

    VeniceProperties serverProps = AbstractStorageEngineTest.getServerProperties(PersistenceType.ROCKS_DB);
    storageService = new StorageService(
        AbstractStorageEngineTest.getVeniceConfigLoader(serverProps),
        mock(AggVersionedStorageEngineStats.class),
        null,
        AvroProtocolDefinition.STORE_VERSION_STATE.getSerializer(),
        AvroProtocolDefinition.PARTITION_STATE.getSerializer(),
        mockReadOnlyStoreRepository);
    storeConfig = new VeniceStoreVersionConfig(topicName, serverProps, PersistenceType.ROCKS_DB);
    testStoreEngine = StorageEngineAccessor
        .getInnerStorageEngine(storageService.openStoreForNewPartition(storeConfig, PARTITION_ID, () -> null));
    createStoreForTest();
  }

  @BeforeClass
  public void setUp() {
    createStorageEngineForTest();
  }

  @AfterClass
  public void cleanUp() throws Exception {
    storageService.dropStorePartition(storeConfig, PARTITION_ID);
    storageService.stop();
  }

  @AfterMethod
  public void testCounter() {
    this.testCount++;
  }

  /**
   * Some tests require a reset if other tests have run before them, as they are sensitive to contamination.
   *
   * Alternatively, we could make {@link #setUp()} have {@link org.testng.annotations.BeforeMethod} and
   * {@link #cleanUp()} have {@link AfterMethod}, though that makes the class take longer than the current approach.
   */
  private void reset() throws Exception {
    if (this.testCount > 0) {
      cleanUp();
      setUp();
    }
  }

  @Test
  public void testGetAndPut() {
    super.testGetAndPut();
  }

  @Test
  public void testGetByKeyPrefixManyKeys() {
    super.testGetByKeyPrefixManyKeys();
  }

  @Test
  public void testGetByKeyPrefixMaxSignedByte() {
    super.testGetByKeyPrefixMaxSignedByte();
  }

  @Test
  public void testGetByKeyPrefixMaxUnsignedByte() {
    super.testGetByKeyPrefixMaxUnsignedByte();
  }

  @Test
  public void testGetByKeyPrefixByteOverflow() {
    super.testGetByKeyPrefixByteOverflow();
  }

  @Test
  public void testGetAndPutPartitionOffset() {
    StorageEngine testStorageEngine = getTestStoreEngine();
    Assert.assertEquals(testStorageEngine.getType(), PersistenceType.ROCKS_DB);
    RocksDBStorageEngine rocksDBStorageEngine = (RocksDBStorageEngine) testStorageEngine;
    OffsetRecord offsetRecord = new OffsetRecord(
        AvroProtocolDefinition.PARTITION_STATE.getSerializer(),
        DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING);

    int segment = 0;
    int sequence = 10;
    String kafkaUrl = "kafkaUrl";
    ProducerPartitionState ppState = createProducerPartitionState(segment, sequence);
    GUID guid = new GUID();
    offsetRecord.setRealtimeTopicProducerState(kafkaUrl, guid, ppState);
    PubSubPosition p666 = ApacheKafkaOffsetPosition.of(666L);
    offsetRecord.checkpointLocalVtPosition(p666);
    rocksDBStorageEngine.putPartitionOffset(PARTITION_ID, offsetRecord);
    Assert.assertEquals(
        rocksDBStorageEngine.getPartitionOffset(PARTITION_ID, DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING)
            .get()
            .getCheckpointedLocalVtPosition(),
        p666);
    ProducerPartitionState ppStateFromRocksDB =
        rocksDBStorageEngine.getPartitionOffset(PARTITION_ID, DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING)
            .get()
            .getRealTimeProducerState(kafkaUrl, guid);
    Assert.assertEquals(ppStateFromRocksDB.getSegmentNumber(), segment);
    Assert.assertEquals(ppStateFromRocksDB.getMessageSequenceNumber(), sequence);
    RocksDBStoragePartition partition = rocksDBStorageEngine.getPartitionOrThrow(PARTITION_ID);
    long generation = partition.getOffsetResetGeneration();
    rocksDBStorageEngine.clearPartitionOffset(PARTITION_ID);
    Assert.assertSame(rocksDBStorageEngine.getPartitionOrThrow(PARTITION_ID), partition);
    Assert.assertNotEquals(partition.getOffsetResetGeneration(), generation);
    Assert.assertEquals(
        rocksDBStorageEngine.getPartitionOffset(PARTITION_ID, DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING).isPresent(),
        false);
  }

  private ProducerPartitionState createProducerPartitionState(int segment, int sequence) {
    ProducerPartitionState ppState = new ProducerPartitionState();
    ppState.segmentNumber = segment;
    ppState.segmentStatus = SegmentStatus.IN_PROGRESS.getValue();
    ppState.messageSequenceNumber = sequence;
    ppState.messageTimestamp = System.currentTimeMillis();
    ppState.checksumType = CheckSumType.NONE.getValue();
    ppState.checksumState = ByteBuffer.allocate(0);
    ppState.aggregates = new HashMap<>();
    ppState.debugInfo = new HashMap<>();
    return ppState;
  }

  @Test
  public void testGetAndPutStoreVersionState() {
    StorageEngine testStorageEngine = getTestStoreEngine();
    Assert.assertEquals(testStorageEngine.getType(), PersistenceType.ROCKS_DB);
    RocksDBStorageEngine rocksDBStorageEngine = (RocksDBStorageEngine) testStorageEngine;

    // Create a StoreVersionState record
    StoreVersionState storeVersionStateRecord = new StoreVersionState();
    storeVersionStateRecord.sorted = true;

    rocksDBStorageEngine.putStoreVersionState(storeVersionStateRecord);
    Assert.assertEquals(rocksDBStorageEngine.getStoreVersionState(), storeVersionStateRecord);

    // If no store version state is present in this metadata partition, null should be returned.
    rocksDBStorageEngine.clearStoreVersionState();
    Assert.assertNull(rocksDBStorageEngine.getStoreVersionState());
  }

  @Test
  public void testIllegalPartitionIdInGetAndPutPartitionOffset() {
    StorageEngine testStorageEngine = getTestStoreEngine();
    Assert.assertEquals(testStorageEngine.getType(), PersistenceType.ROCKS_DB);
    RocksDBStorageEngine rocksDBStorageEngine = (RocksDBStorageEngine) testStorageEngine;

    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> rocksDBStorageEngine.putPartitionOffset(
            -1,
            new OffsetRecord(
                AvroProtocolDefinition.PARTITION_STATE.getSerializer(),
                DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING)));

    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> rocksDBStorageEngine.getPartitionOffset(-1, DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING));
  }

  @Test
  public void testDelete() {
    super.testDelete();
  }

  @Test
  public void testUpdate() {
    super.testUpdate();
    StorageEngine testStorageEngine = getTestStoreEngine();
    Assert.assertEquals(testStorageEngine.getType(), PersistenceType.ROCKS_DB);
    RocksDBStorageEngine rocksDBStorageEngine = (RocksDBStorageEngine) testStorageEngine;
    Set<Integer> persistedPartitionIds = rocksDBStorageEngine.getPersistedPartitionIds();
    Assert.assertEquals(persistedPartitionIds.size(), 2);
    Assert.assertTrue(persistedPartitionIds.contains(PARTITION_ID));
    Assert.assertTrue(persistedPartitionIds.contains(METADATA_PARTITION_ID));
    Assert.assertEquals(2, rocksDBStorageEngine.getStats().getKeyCountEstimate());
  }

  @Test
  public void testGetInvalidKeys() {
    super.testGetInvalidKeys();
  }

  @Test
  public void testPartitioning() throws Exception {
    reset();
    super.testPartitioning();
  }

  @Test
  public void testAddingAPartitionTwice() throws Exception {
    reset();
    super.testAddingAPartitionTwice();
  }

  @Test
  public void testRemovingPartitionTwice() throws Exception {
    super.testRemovingPartitionTwice();
  }

  @Test
  public void testOperationsOnNonExistingPartition() throws Exception {
    super.testOperationsOnNonExistingPartition();
  }

  @Test
  public void testGetPersistedPartitionIds() {
    StorageEngine testStorageEngine = getTestStoreEngine();
    Assert.assertEquals(testStorageEngine.getType(), PersistenceType.ROCKS_DB);
    RocksDBStorageEngine rocksDBStorageEngine = (RocksDBStorageEngine) testStorageEngine;
    Set<Integer> persistedPartitionIds = rocksDBStorageEngine.getPersistedPartitionIds();
    Assert.assertEquals(persistedPartitionIds.size(), 2);
    Assert.assertTrue(persistedPartitionIds.contains(PARTITION_ID));
    Assert.assertTrue(persistedPartitionIds.contains(METADATA_PARTITION_ID));
  }

  @Test
  public void testRocksDBStoragePartitionType() {
    // Verify that data partition is created as regular RocksDB partition, not a RMD-RocksDB Partition.
    Assert.assertFalse(
        testStoreEngine.getPartitionOrThrow(PARTITION_ID) instanceof ReplicationMetadataRocksDBStoragePartition);
    Assert.assertTrue(testStoreEngine.getPartitionOrThrow(PARTITION_ID) instanceof RocksDBStoragePartition);
    // Verify that metadata partition is created as regular RocksDB partition, not a RMD-RocksDB Partition.
    Assert.assertFalse(testStoreEngine.getMetadataPartition() instanceof ReplicationMetadataRocksDBStoragePartition);
    Assert.assertTrue(testStoreEngine.getMetadataPartition() instanceof RocksDBStoragePartition);
  }

  @Test
  public void testHasConflictPersistedStoreEngineConfig() {
    StorageEngine testStorageEngine = getTestStoreEngine();
    RocksDBStorageEngine rocksDBStorageEngine = (RocksDBStorageEngine) testStorageEngine;
    RocksDBServerConfig rocksDBServerConfigMock = mock(RocksDBServerConfig.class);
    when(rocksDBServerConfigMock.getTransformerValueSchema()).thenReturn("not_null");
    when(rocksDBServerConfigMock.isRocksDBPlainTableFormatEnabled()).thenReturn(false);
    rocksDBStorageEngine.setRocksDBServerConfig(rocksDBServerConfigMock);

    boolean result = rocksDBStorageEngine.hasConflictPersistedStoreEngineConfig();

    Assert.assertTrue(result);

  }

  @Test
  public void testDropPartitionDirectoryRemovesOnDiskDir() {
    RocksDBStorageEngine rocksDBStorageEngine = (RocksDBStorageEngine) getTestStoreEngine();

    int extraPartitionId = PARTITION_ID + 7777;
    storageService.openStoreForNewPartition(storeConfig, extraPartitionId, () -> null);
    Assert.assertTrue(
        rocksDBStorageEngine.getPersistedPartitionIds().contains(extraPartitionId),
        "Newly added partition should be persisted on disk before drop.");

    // Close the partition first so RocksDB releases file handles before the directory is deleted.
    rocksDBStorageEngine.closePartition(extraPartitionId);

    rocksDBStorageEngine.dropPartitionDirectory(extraPartitionId);

    Assert.assertFalse(
        rocksDBStorageEngine.getPersistedPartitionIds().contains(extraPartitionId),
        "Partition directory should be gone after dropPartitionDirectory.");
  }

  @Test
  public void testDropPartitionDirectoryNoopWhenAbsent() {
    RocksDBStorageEngine rocksDBStorageEngine = (RocksDBStorageEngine) getTestStoreEngine();
    int missingPartitionId = PARTITION_ID + 99999;
    Assert.assertFalse(rocksDBStorageEngine.getPersistedPartitionIds().contains(missingPartitionId));
    // Should not throw even though there is nothing to delete.
    rocksDBStorageEngine.dropPartitionDirectory(missingPartitionId);
  }

  @Test
  public void testGetPutDeleteGlobalRtDivMetadata() {
    RocksDBStorageEngine rocksDBStorageEngine = (RocksDBStorageEngine) getTestStoreEngine();
    byte[] key1 = "grtd-key-1".getBytes(StandardCharsets.UTF_8);
    byte[] value1 = "grtd-value-1".getBytes(StandardCharsets.UTF_8);
    byte[] key2 = "grtd-key-2".getBytes(StandardCharsets.UTF_8);
    byte[] value2 = "grtd-value-2".getBytes(StandardCharsets.UTF_8);

    // Missing key returns null
    Assert.assertNull(rocksDBStorageEngine.getGlobalRtDivMetadata(key1));

    // Put and get round-trip
    rocksDBStorageEngine.putGlobalRtDivMetadata(key1, value1);
    Assert.assertEquals(rocksDBStorageEngine.getGlobalRtDivMetadata(key1), value1);

    // Different keys are stored independently
    rocksDBStorageEngine.putGlobalRtDivMetadata(key2, value2);
    Assert.assertEquals(rocksDBStorageEngine.getGlobalRtDivMetadata(key1), value1);
    Assert.assertEquals(rocksDBStorageEngine.getGlobalRtDivMetadata(key2), value2);

    // Delete and verify absent
    rocksDBStorageEngine.deleteGlobalRtDivMetadata(key1);
    Assert.assertNull(rocksDBStorageEngine.getGlobalRtDivMetadata(key1));
    Assert.assertEquals(rocksDBStorageEngine.getGlobalRtDivMetadata(key2), value2);
  }
}
