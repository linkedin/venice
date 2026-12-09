package com.linkedin.davinci.blobtransfer;

import static com.linkedin.davinci.blobtransfer.BlobTransferUtils.BlobTransferTableFormat;
import static com.linkedin.venice.utils.TestUtils.DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING;
import static com.linkedin.venice.utils.TestUtils.waitForNonDeterministicAssertion;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;

import com.linkedin.davinci.config.VeniceServerConfig;
import com.linkedin.davinci.storage.StorageEngineRepository;
import com.linkedin.davinci.storage.StorageMetadataService;
import com.linkedin.davinci.store.AbstractStorageEngineTest;
import com.linkedin.davinci.store.AbstractStoragePartition;
import com.linkedin.davinci.store.DelegatingStorageEngine;
import com.linkedin.davinci.store.StorageEngine;
import com.linkedin.davinci.store.StoragePartitionConfig;
import com.linkedin.davinci.store.rocksdb.RocksDBServerConfig;
import com.linkedin.davinci.store.rocksdb.RocksDBStorageEngineFactory;
import com.linkedin.davinci.store.rocksdb.RocksDBStoragePartition;
import com.linkedin.davinci.store.rocksdb.RocksDBThrottler;
import com.linkedin.venice.acl.VeniceComponent;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.kafka.protocol.state.StoreVersionState;
import com.linkedin.venice.meta.HybridStoreConfig;
import com.linkedin.venice.meta.PersistenceType;
import com.linkedin.venice.meta.ReadOnlyStoreRepository;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.offsets.OffsetRecord;
import com.linkedin.venice.pubsub.adapter.kafka.common.ApacheKafkaOffsetPosition;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.utils.LogContext;
import com.linkedin.venice.utils.Time;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.VeniceProperties;
import java.nio.ByteBuffer;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class BlobSnapshotManagerTest {
  private static final int TIMEOUT = 30 * Time.MS_PER_SECOND;
  private static final String STORE_NAME = "test-store";
  private static final int VERSION_ID = 1;
  private static final String TOPIC_NAME = STORE_NAME + "_v" + VERSION_ID;
  private static final int PARTITION_ID = 0;
  private static final String BASE_PATH = Utils.getUniqueTempPath("sstTest");
  private static final ReadOnlyStoreRepository readOnlyStoreRepository = mock(ReadOnlyStoreRepository.class);
  private static final StorageEngineRepository storageEngineRepository = mock(StorageEngineRepository.class);
  private static final StorageMetadataService storageMetadataService = mock(StorageMetadataService.class);
  private static final BlobTransferPartitionMetadata blobTransferPartitionMetadata =
      new BlobTransferPartitionMetadata();

  private static final BlobTransferPayload blobTransferPayload = new BlobTransferPayload(
      BASE_PATH,
      STORE_NAME,
      VERSION_ID,
      PARTITION_ID,
      BlobTransferTableFormat.BLOCK_BASED_TABLE);

  @Test(timeOut = TIMEOUT)
  public void testHybridSnapshot() {
    StorageEngine storageEngine = Mockito.mock(DelegatingStorageEngine.class);
    Mockito.doReturn(storageEngine).when(storageEngineRepository).getLocalStorageEngine(TOPIC_NAME);
    Mockito.doReturn(true).when(storageEngine).containsPartition(PARTITION_ID);

    AbstractStoragePartition storagePartition = Mockito.mock(AbstractStoragePartition.class);
    Mockito.doReturn(storagePartition).when(storageEngine).getPartitionOrThrow(PARTITION_ID);
    Mockito.doNothing().when(storagePartition).createSnapshot();

    Store mockStore = mock(Store.class);
    Version mockVersion = mock(Version.class);
    HybridStoreConfig hybridStoreConfig = mock(HybridStoreConfig.class);
    when(mockStore.getVersion(VERSION_ID)).thenReturn(mockVersion);
    when(readOnlyStoreRepository.getStore(STORE_NAME)).thenReturn(mockStore);
    when(mockStore.getHybridStoreConfig()).thenReturn(hybridStoreConfig);

    BlobSnapshotManager blobSnapshotManager =
        spy(new BlobSnapshotManager(storageEngineRepository, storageMetadataService));
    doReturn(blobTransferPartitionMetadata).when(blobSnapshotManager).prepareMetadata(blobTransferPayload);

    BlobTransferPartitionMetadata actualBlobTransferPartitionMetadata =
        blobSnapshotManager.getTransferMetadata(blobTransferPayload, new AtomicBoolean(false));

    // Due to the store is hybrid, it will re-create a new snapshot.
    verify(storagePartition, times(1)).createSnapshot();
    Assert.assertEquals(actualBlobTransferPartitionMetadata, blobTransferPartitionMetadata);
  }

  @Test(timeOut = TIMEOUT)
  public void testFastFailoverForSEAndPartitionCheck() {
    // prepare:
    Store mockStore = mock(Store.class);
    Version mockVersion = mock(Version.class);
    HybridStoreConfig hybridStoreConfig = mock(HybridStoreConfig.class);
    when(mockStore.getVersion(VERSION_ID)).thenReturn(mockVersion);
    when(readOnlyStoreRepository.getStore(STORE_NAME)).thenReturn(mockStore);
    when(mockStore.getHybridStoreConfig()).thenReturn(hybridStoreConfig);
    BlobSnapshotManager blobSnapshotManager =
        spy(new BlobSnapshotManager(storageEngineRepository, storageMetadataService));

    // case 1: SE does not exist
    Mockito.doReturn(null).when(storageEngineRepository).getLocalStorageEngine(TOPIC_NAME);
    // action
    try {
      blobSnapshotManager.getTransferMetadata(blobTransferPayload, new AtomicBoolean(false));
      Assert.fail("Should throw exception when SE does not exist");
    } catch (VeniceException e) {
      String errorMessage =
          String.format("No storage engine found for replica %s", Utils.getReplicaId(TOPIC_NAME, PARTITION_ID));
      Assert.assertEquals(e.getMessage(), errorMessage);
    }

    // case 2: have SE, but SE does not contain partition
    StorageEngine storageEngine = Mockito.mock(StorageEngine.class);
    Mockito.doReturn(storageEngine).when(storageEngineRepository).getLocalStorageEngine(TOPIC_NAME);
    Mockito.doReturn(false).when(storageEngine).containsPartition(PARTITION_ID);
    // action
    try {
      blobSnapshotManager.getTransferMetadata(blobTransferPayload, new AtomicBoolean(false));
      Assert.fail("Should throw exception when partition does not exist");
    } catch (VeniceException e) {
      String errorMessage =
          String.format("No storage engine found for replica %s", Utils.getReplicaId(TOPIC_NAME, PARTITION_ID));
      Assert.assertEquals(e.getMessage(), errorMessage);
    }

    // case 3: SE contains this partition, but this partition is in blob transfer.
    // prepare the rocksDBStoragePartition
    // Set the blobTransferInProgress flag to true in StoragePartitionConfig
    StoragePartitionConfig partitionConfig = new StoragePartitionConfig(TOPIC_NAME, PARTITION_ID, true);
    Properties properties = new Properties();
    VeniceProperties veniceServerProperties =
        AbstractStorageEngineTest.getServerProperties(PersistenceType.ROCKS_DB, properties);
    RocksDBServerConfig rocksDBServerConfig =
        new RocksDBServerConfig(AbstractStorageEngineTest.getServerProperties(PersistenceType.ROCKS_DB, properties));
    VeniceServerConfig serverConfig = new VeniceServerConfig(veniceServerProperties);
    RocksDBStorageEngineFactory factory = new RocksDBStorageEngineFactory(serverConfig);
    RocksDBStoragePartition storagePartition =
        new RocksDBStoragePartition(partitionConfig, factory, "", null, new RocksDBThrottler(3), rocksDBServerConfig);

    Mockito.doReturn(storagePartition).when(storageEngine).getPartitionOrThrow(PARTITION_ID);
    Mockito.doReturn(true).when(storageEngine).containsPartition(PARTITION_ID);
    // action
    try {
      blobSnapshotManager.getTransferMetadata(blobTransferPayload, new AtomicBoolean(false));
      Assert.fail("Should throw exception when partition is in blob transfer");
    } catch (VeniceException e) {
      String errorMessage = String.format(
          "RocksDB instance is null, rocksDBPartitionBlobTransferInProgress flag is true for replica %s",
          Utils.getReplicaId(TOPIC_NAME, PARTITION_ID));
      Assert.assertEquals(e.getMessage(), errorMessage);
    }
  }

  @Test(timeOut = TIMEOUT)
  public void testTwoRequestUsingSameOffset() {
    // Prepare
    Store mockStore = mock(Store.class);
    Version mockVersion = mock(Version.class);
    HybridStoreConfig hybridStoreConfig = mock(HybridStoreConfig.class);
    when(mockStore.getVersion(VERSION_ID)).thenReturn(mockVersion);
    when(readOnlyStoreRepository.getStore(STORE_NAME)).thenReturn(mockStore);
    when(mockStore.getHybridStoreConfig()).thenReturn(hybridStoreConfig);

    BlobSnapshotManager blobSnapshotManager =
        spy(new BlobSnapshotManager(storageEngineRepository, storageMetadataService));
    doReturn(blobTransferPartitionMetadata).when(blobSnapshotManager).prepareMetadata(blobTransferPayload);

    AbstractStoragePartition storagePartition = Mockito.mock(AbstractStoragePartition.class);
    StorageEngine storageEngine = Mockito.mock(DelegatingStorageEngine.class);
    Mockito.doReturn(storageEngine).when(storageEngineRepository).getLocalStorageEngine(TOPIC_NAME);
    Mockito.doReturn(true).when(storageEngine).containsPartition(PARTITION_ID);
    Mockito.doReturn(storagePartition).when(storageEngine).getPartitionOrThrow(PARTITION_ID);
    Mockito.doNothing().when(storagePartition).createSnapshot();

    // first request for same payload but use offset 1
    BlobTransferPartitionMetadata actualBlobTransferPartitionMetadata =
        blobSnapshotManager.getTransferMetadata(blobTransferPayload, new AtomicBoolean(false));
    Assert.assertEquals(actualBlobTransferPartitionMetadata, blobTransferPartitionMetadata);

    // second request for same payload but use offset 2
    BlobTransferPartitionMetadata blobTransferPartitionMetadata2 = Mockito.mock(BlobTransferPartitionMetadata.class);
    doReturn(blobTransferPartitionMetadata2).when(blobSnapshotManager).prepareMetadata(blobTransferPayload);
    actualBlobTransferPartitionMetadata =
        blobSnapshotManager.getTransferMetadata(blobTransferPayload, new AtomicBoolean(false));
    Assert.assertEquals(actualBlobTransferPartitionMetadata, blobTransferPartitionMetadata);

    // verify that the second offset record is not tracked, and the first offset record is still tracked
    Assert.assertEquals(
        blobSnapshotManager.getTransferredSnapshotMetadata(TOPIC_NAME, PARTITION_ID),
        blobTransferPartitionMetadata);
  }

  @Test
  public void testRejectsRebuildingPartitionWithCachedSnapshotUntilEndOfPush() {
    StorageEngineRepository engineRepository = mock(StorageEngineRepository.class);
    StorageMetadataService metadataService = mock(StorageMetadataService.class);
    StorageEngine engine = mock(StorageEngine.class);
    AbstractStoragePartition completePartition = mock(AbstractStoragePartition.class);
    AbstractStoragePartition rebuildingPartition = mock(AbstractStoragePartition.class);
    when(completePartition.getSnapshotIdentity()).thenReturn(new Object());
    when(rebuildingPartition.getSnapshotIdentity()).thenReturn(new Object());
    when(engineRepository.getLocalStorageEngine(TOPIC_NAME)).thenReturn(engine);
    when(engine.containsPartition(PARTITION_ID)).thenReturn(true);
    doReturn(completePartition).when(engine).getPartitionOrThrow(PARTITION_ID);
    when(metadataService.getStoreVersionState(TOPIC_NAME)).thenReturn(new StoreVersionState());
    OffsetRecord completeCheckpoint = checkpoint(100);
    completeCheckpoint.endOfPushReceived();
    when(metadataService.getLastOffset(TOPIC_NAME, PARTITION_ID, null)).thenReturn(completeCheckpoint);

    BlobSnapshotManager manager = new BlobSnapshotManager(engineRepository, metadataService);
    try {
      BlobTransferPartitionMetadata initial = manager.getTransferMetadata(blobTransferPayload, new AtomicBoolean());
      Assert.assertEquals(initial.getOffsetRecord(), ByteBuffer.wrap(completeCheckpoint.toBytes()));
      manager.decreaseConcurrentUserCount(blobTransferPayload);

      doReturn(rebuildingPartition).when(engine).getPartitionOrThrow(PARTITION_ID);
      OffsetRecord rebuildCheckpoint = checkpoint(2);
      when(metadataService.getLastOffset(TOPIC_NAME, PARTITION_ID, null)).thenReturn(rebuildCheckpoint);
      AtomicBoolean counted = new AtomicBoolean();
      VeniceException rejection =
          Assert.expectThrows(VeniceException.class, () -> manager.getTransferMetadata(blobTransferPayload, counted));
      Assert.assertTrue(rejection.getMessage().contains("Cannot serve a snapshot before end of push"));
      Assert.assertFalse(counted.get());
      Assert.assertEquals(manager.getConcurrentSnapshotUsers(TOPIC_NAME, PARTITION_ID), 0);
      verify(rebuildingPartition, never()).createSnapshot();

      OffsetRecord rebuiltCheckpoint = checkpoint(120);
      rebuiltCheckpoint.endOfPushReceived();
      when(metadataService.getLastOffset(TOPIC_NAME, PARTITION_ID, null)).thenReturn(rebuiltCheckpoint);
      BlobTransferPartitionMetadata rebuilt = manager.getTransferMetadata(blobTransferPayload, counted);
      Assert.assertTrue(counted.get());
      Assert.assertEquals(rebuilt.getOffsetRecord(), ByteBuffer.wrap(rebuiltCheckpoint.toBytes()));
      verify(rebuildingPartition).createSnapshot();
      manager.decreaseConcurrentUserCount(blobTransferPayload);
    } finally {
      manager.shutdown();
    }
  }

  @DataProvider
  public Object[][] partitionReplacementTiming() {
    return new Object[][] { { false, false }, { true, false }, { true, true } };
  }

  @Test(dataProvider = "partitionReplacementTiming")
  public void testPartitionReplacementDuringSnapshotPreparation(
      boolean duringSnapshotCreation,
      boolean compactionReopen) {
    StorageEngineRepository engineRepository = mock(StorageEngineRepository.class);
    StorageMetadataService metadataService = mock(StorageMetadataService.class);
    StorageEngine engine = mock(StorageEngine.class);
    AbstractStoragePartition completePartition = mock(AbstractStoragePartition.class);
    AbstractStoragePartition replacementPartition = mock(AbstractStoragePartition.class);
    Object snapshotIdentity = new Object();
    when(completePartition.getSnapshotIdentity()).thenReturn(snapshotIdentity);
    when(replacementPartition.getSnapshotIdentity()).thenReturn(compactionReopen ? snapshotIdentity : new Object());
    when(engineRepository.getLocalStorageEngine(TOPIC_NAME)).thenReturn(engine);
    when(engine.containsPartition(PARTITION_ID)).thenReturn(true);
    doReturn(completePartition).when(engine).getPartitionOrThrow(PARTITION_ID);
    when(metadataService.getStoreVersionState(TOPIC_NAME)).thenReturn(new StoreVersionState());
    OffsetRecord completeCheckpoint = checkpoint(100);
    completeCheckpoint.endOfPushReceived();
    if (duringSnapshotCreation) {
      when(metadataService.getLastOffset(TOPIC_NAME, PARTITION_ID, null)).thenReturn(completeCheckpoint);
      doAnswer(invocation -> {
        doReturn(replacementPartition).when(engine).getPartitionOrThrow(PARTITION_ID);
        return null;
      }).when(completePartition).createSnapshot();
    } else {
      doAnswer(invocation -> {
        doReturn(replacementPartition).when(engine).getPartitionOrThrow(PARTITION_ID);
        return completeCheckpoint;
      }).when(metadataService).getLastOffset(TOPIC_NAME, PARTITION_ID, null);
    }

    BlobSnapshotManager manager = new BlobSnapshotManager(engineRepository, metadataService);
    try {
      AtomicBoolean counted = new AtomicBoolean();
      if (compactionReopen) {
        BlobTransferPartitionMetadata metadata = manager.getTransferMetadata(blobTransferPayload, counted);
        Assert.assertTrue(counted.get());
        Assert.assertEquals(metadata.getOffsetRecord(), ByteBuffer.wrap(completeCheckpoint.toBytes()));
        manager.validateSnapshotSelection(blobTransferPayload, metadata);
        Assert.assertSame(manager.getTransferMetadata(blobTransferPayload, new AtomicBoolean()), metadata);
      } else {
        VeniceException rejection =
            Assert.expectThrows(VeniceException.class, () -> manager.getTransferMetadata(blobTransferPayload, counted));
        Assert.assertTrue(rejection.getMessage().contains("Storage partition changed for replica"));
        Assert.assertFalse(counted.get());
        Assert.assertNull(manager.getTransferredSnapshotMetadata(TOPIC_NAME, PARTITION_ID));
      }
      verify(completePartition, times(duringSnapshotCreation ? 1 : 0)).createSnapshot();
      verify(replacementPartition, never()).createSnapshot();
    } finally {
      manager.shutdown();
    }
  }

  private static OffsetRecord checkpoint(long offset) {
    OffsetRecord record = new OffsetRecord(
        AvroProtocolDefinition.PARTITION_STATE.getSerializer(),
        DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING);
    record.checkpointLocalVtPosition(ApacheKafkaOffsetPosition.of(offset));
    return record;
  }

  @Test(timeOut = TIMEOUT)
  public void testRegistersSnapshotWhenCleanupRemovesAnotherPartitionsTracking() {
    int otherPartitionId = PARTITION_ID + 1;
    BlobTransferPayload otherPayload = new BlobTransferPayload(
        BASE_PATH,
        STORE_NAME,
        VERSION_ID,
        otherPartitionId,
        BlobTransferTableFormat.BLOCK_BASED_TABLE);
    StorageEngineRepository engineRepository = mock(StorageEngineRepository.class);
    StorageMetadataService metadataService = mock(StorageMetadataService.class);
    StorageEngine engine = mock(StorageEngine.class);
    AbstractStoragePartition partition = mock(AbstractStoragePartition.class);
    AbstractStoragePartition otherPartition = mock(AbstractStoragePartition.class);
    doReturn(engine).when(engineRepository).getLocalStorageEngine(TOPIC_NAME);
    doReturn(true).when(engine).containsPartition(PARTITION_ID);
    doReturn(true).when(engine).containsPartition(otherPartitionId);
    doReturn(partition).when(engine).getPartitionOrThrow(PARTITION_ID);
    doReturn(otherPartition).when(engine).getPartitionOrThrow(otherPartitionId);
    when(metadataService.getStoreVersionState(TOPIC_NAME)).thenReturn(new StoreVersionState());
    OffsetRecord completed = checkpoint(100);
    completed.endOfPushReceived();
    when(metadataService.getLastOffset(TOPIC_NAME, PARTITION_ID, null)).thenReturn(completed);
    when(metadataService.getLastOffset(TOPIC_NAME, otherPartitionId, null)).thenReturn(completed);

    BlobSnapshotManager manager = new BlobSnapshotManager(
        engineRepository,
        metadataService,
        0,
        BlobTransferTableFormat.BLOCK_BASED_TABLE,
        2,
        LogContext.forTests("snapshot-cross-partition-cleanup"));
    try {
      manager.getTransferMetadata(otherPayload, new AtomicBoolean());
      manager.decreaseConcurrentUserCount(otherPayload);
      doAnswer(invocation -> {
        waitForNonDeterministicAssertion(5, TimeUnit.SECONDS, () -> {
          manager.cleanupOutOfRetentionSnapshot(TOPIC_NAME, otherPartitionId);
          verify(otherPartition).cleanupSnapshot();
        });
        return null;
      }).when(partition).createSnapshot();

      BlobTransferPartitionMetadata metadata = manager.getTransferMetadata(blobTransferPayload, new AtomicBoolean());
      manager.validateSnapshotSelection(blobTransferPayload, metadata);
      Assert.assertSame(manager.getTransferredSnapshotMetadata(TOPIC_NAME, PARTITION_ID), metadata);
      Assert.assertNull(manager.getTransferredSnapshotMetadata(TOPIC_NAME, otherPartitionId));
      Assert.assertEquals(manager.getConcurrentSnapshotUsers(TOPIC_NAME, PARTITION_ID), 1);

      manager.decreaseConcurrentUserCount(blobTransferPayload);
      waitForNonDeterministicAssertion(5, TimeUnit.SECONDS, () -> {
        manager.cleanupOutOfRetentionSnapshot(TOPIC_NAME, PARTITION_ID);
        verify(partition).cleanupSnapshot();
      });
      Assert.assertNull(manager.getTransferredSnapshotMetadata(TOPIC_NAME, PARTITION_ID));
    } finally {
      manager.shutdown();
    }
  }

  @Test(timeOut = TIMEOUT)
  public void testMultipleThreads() throws InterruptedException {
    final int numberOfThreads = 2;
    final ExecutorService asyncExecutor = Executors.newFixedThreadPool(numberOfThreads);
    final CountDownLatch latch = new CountDownLatch(numberOfThreads);

    Store mockStore = mock(Store.class);
    Version mockVersion = mock(Version.class);
    HybridStoreConfig hybridStoreConfig = mock(HybridStoreConfig.class);
    when(mockStore.getVersion(VERSION_ID)).thenReturn(mockVersion);
    when(readOnlyStoreRepository.getStore(STORE_NAME)).thenReturn(mockStore);
    when(mockStore.getHybridStoreConfig()).thenReturn(hybridStoreConfig);

    BlobSnapshotManager blobSnapshotManager =
        spy(new BlobSnapshotManager(storageEngineRepository, storageMetadataService));
    doReturn(blobTransferPartitionMetadata).when(blobSnapshotManager).prepareMetadata(blobTransferPayload);

    AbstractStoragePartition storagePartition = Mockito.mock(AbstractStoragePartition.class);
    StorageEngine storageEngine = Mockito.mock(DelegatingStorageEngine.class);
    Mockito.doReturn(storageEngine).when(storageEngineRepository).getLocalStorageEngine(TOPIC_NAME);
    Mockito.doReturn(true).when(storageEngine).containsPartition(PARTITION_ID);
    Mockito.doReturn(storagePartition).when(storageEngine).getPartitionOrThrow(PARTITION_ID);
    Mockito.doNothing().when(storagePartition).createSnapshot();

    try {
      for (int i = 0; i < numberOfThreads; i++) {
        asyncExecutor.submit(() -> {
          BlobTransferPartitionMetadata actualBlobTransferPartitionMetadata =
              blobSnapshotManager.getTransferMetadata(blobTransferPayload, new AtomicBoolean(false));
          blobSnapshotManager.decreaseConcurrentUserCount(blobTransferPayload);
          Assert.assertEquals(actualBlobTransferPartitionMetadata, blobTransferPartitionMetadata);
          latch.countDown();
        });
      }
    } catch (VeniceException e) {
      String errorMessage = String.format(
          "Snapshot is being used by some hosts, cannot update for topic %s partition %d",
          TOPIC_NAME,
          PARTITION_ID);
      Assert.assertEquals(e.getMessage(), errorMessage);
    }

    assertTrue(latch.await(TIMEOUT / 2, TimeUnit.MILLISECONDS));

    Assert.assertEquals(blobSnapshotManager.getConcurrentSnapshotUsers(TOPIC_NAME, PARTITION_ID), 0);
  }

  @Test
  public void testNotAllowRecreateSnapshotWhenHavingConcurrentUsers() {
    // Prepare
    Store mockStore = mock(Store.class);
    Version mockVersion = mock(Version.class);
    HybridStoreConfig hybridStoreConfig = mock(HybridStoreConfig.class);
    when(mockStore.getVersion(VERSION_ID)).thenReturn(mockVersion);
    when(readOnlyStoreRepository.getStore(STORE_NAME)).thenReturn(mockStore);
    when(mockStore.getHybridStoreConfig()).thenReturn(hybridStoreConfig);

    BlobSnapshotManager blobSnapshotManager =
        spy(new BlobSnapshotManager(storageEngineRepository, storageMetadataService));
    doReturn(blobTransferPartitionMetadata).when(blobSnapshotManager).prepareMetadata(blobTransferPayload);

    AbstractStoragePartition storagePartition = Mockito.mock(AbstractStoragePartition.class);
    StorageEngine storageEngine = Mockito.mock(StorageEngine.class);
    Mockito.doReturn(storageEngine).when(storageEngineRepository).getLocalStorageEngine(TOPIC_NAME);
    Mockito.doReturn(true).when(storageEngine).containsPartition(PARTITION_ID);
    Mockito.doReturn(storagePartition).when(storageEngine).getPartitionOrThrow(PARTITION_ID);
    Mockito.doNothing().when(storagePartition).createSnapshot();

    // Mock there is one existing snapshot user
    blobSnapshotManager.increaseConcurrentUserCount(TOPIC_NAME, PARTITION_ID);

    // New request but the snapshot info is not recorded, and it will try to generate a new snapshot
    try {
      blobSnapshotManager.getTransferMetadata(blobTransferPayload, new AtomicBoolean(false));
      Assert.fail("Should throw exception");
    } catch (VeniceException e) {
      String errorMessage = String.format(
          "Snapshot for topic %s partition %d is still in use by others, can not recreate snapshot for new transfer request.",
          TOPIC_NAME,
          PARTITION_ID);
      Assert.assertEquals(e.getMessage(), errorMessage);
    }
  }

  /**
   * test not cleanup snapshot while the snapshot is still in use
   */
  @Test
  public void testNotCleanupSnapshotWhileServingBlobTransferRequest() {
    // Prepare
    Store mockStore = mock(Store.class);
    Version mockVersion = mock(Version.class);
    HybridStoreConfig hybridStoreConfig = mock(HybridStoreConfig.class);
    when(mockStore.getVersion(VERSION_ID)).thenReturn(mockVersion);
    when(readOnlyStoreRepository.getStore(STORE_NAME)).thenReturn(mockStore);
    when(mockStore.getHybridStoreConfig()).thenReturn(hybridStoreConfig);

    // set the snapshot retention time to 0
    BlobSnapshotManager blobSnapshotManager = spy(
        new BlobSnapshotManager(
            storageEngineRepository,
            storageMetadataService,
            0,
            BlobTransferTableFormat.BLOCK_BASED_TABLE,
            2,
            LogContext.forTests(VeniceComponent.DAVINCI_CLIENT.name())));
    doReturn(blobTransferPartitionMetadata).when(blobSnapshotManager).prepareMetadata(blobTransferPayload);

    AbstractStoragePartition storagePartition = Mockito.mock(AbstractStoragePartition.class);
    StorageEngine storageEngine = Mockito.mock(StorageEngine.class);
    Mockito.doReturn(storageEngine).when(storageEngineRepository).getLocalStorageEngine(TOPIC_NAME);
    Mockito.doReturn(true).when(storageEngine).containsPartition(PARTITION_ID);
    Mockito.doReturn(storagePartition).when(storageEngine).getPartitionOrThrow(PARTITION_ID);
    Mockito.doNothing().when(storagePartition).createSnapshot();
    Mockito.doNothing().when(blobSnapshotManager).cleanupSnapshot(TOPIC_NAME, PARTITION_ID);

    // Thread 1: Get transfer metadata and try to generate snapshot.
    Thread transferThread = new Thread(() -> {
      try {
        blobSnapshotManager.getTransferMetadata(blobTransferPayload, new AtomicBoolean(false));
      } catch (Exception e) {
        Assert.fail("Exception in transfer thread: " + e.getMessage());
      }
    });

    // Thread 2: Try to clean up, but should not succeed due to ongoing request.
    Thread cleanupThread = new Thread(() -> {
      try {
        Thread.sleep(100); // Small delay to ensure first thread has started
        blobSnapshotManager.cleanupOutOfRetentionSnapshot(TOPIC_NAME, PARTITION_ID);
      } catch (Exception e) {
        Assert.fail("Exception in cleanup thread: " + e.getMessage());
      }
    });

    // Start
    transferThread.start();
    cleanupThread.start();
    try {
      transferThread.join(3000);
      cleanupThread.join(3000);
    } catch (InterruptedException e) {
      Assert.fail("Test testNotCleanupSnapshotWhileServingBlobTransferRequest interrupted");
    }

    // Verify cleanup was not executed because snapshot was in use
    verify(blobSnapshotManager, times(0)).cleanupSnapshot(TOPIC_NAME, PARTITION_ID);
  }

  /**
   * test while deleting snapshot, a new request arrived, it should recreate the snapshot after the cleanup.
   */
  @Test(timeOut = TIMEOUT)
  public void testServeBlobTransferRequestWhileDeletingSnapshot() throws Exception {
    BlobSnapshotManager blobSnapshotManager =
        spy(new BlobSnapshotManager(storageEngineRepository, storageMetadataService));
    doReturn(blobTransferPartitionMetadata).when(blobSnapshotManager).prepareMetadata(blobTransferPayload);
    Mockito.doNothing().when(blobSnapshotManager).cleanupSnapshot(TOPIC_NAME, PARTITION_ID);

    AbstractStoragePartition storagePartition = Mockito.mock(AbstractStoragePartition.class);
    StorageEngine storageEngine = Mockito.mock(StorageEngine.class);
    Mockito.doReturn(storageEngine).when(storageEngineRepository).getLocalStorageEngine(TOPIC_NAME);
    Mockito.doReturn(true).when(storageEngine).containsPartition(PARTITION_ID);
    Mockito.doReturn(storagePartition).when(storageEngine).getPartitionOrThrow(PARTITION_ID);
    Mockito.doNothing().when(storagePartition).createSnapshot();

    CountDownLatch trackingRemoved = new CountDownLatch(1);
    CountDownLatch finishCleanup = new CountDownLatch(1);
    doAnswer(invocation -> {
      invocation.callRealMethod();
      trackingRemoved.countDown();
      assertTrue(finishCleanup.await(10, TimeUnit.SECONDS), "Cleanup was not released");
      return null;
    }).when(blobSnapshotManager).removeTrackingValues(TOPIC_NAME, PARTITION_ID);

    ExecutorService cleanupExecutor = Executors.newSingleThreadExecutor();
    FutureTask<BlobTransferPartitionMetadata> transfer =
        new FutureTask<>(() -> blobSnapshotManager.getTransferMetadata(blobTransferPayload, new AtomicBoolean()));
    Thread transferThread = new Thread(transfer);
    try {
      Future<?> cleanup =
          cleanupExecutor.submit(() -> blobSnapshotManager.cleanupOutOfRetentionSnapshot(TOPIC_NAME, PARTITION_ID));
      assertTrue(trackingRemoved.await(5, TimeUnit.SECONDS), "Cleanup did not remove snapshot tracking");
      transferThread.start();
      waitForNonDeterministicAssertion(5, TimeUnit.SECONDS, () -> {
        Assert.assertFalse(transfer.isDone(), "Transfer bypassed the cleanup lock");
        Assert.assertEquals(transferThread.getState(), Thread.State.WAITING);
      });
      verify(storagePartition, never()).createSnapshot();

      finishCleanup.countDown();
      cleanup.get(5, TimeUnit.SECONDS);
      Assert.assertSame(transfer.get(5, TimeUnit.SECONDS), blobTransferPartitionMetadata);
      verify(blobSnapshotManager).cleanupSnapshot(TOPIC_NAME, PARTITION_ID);
      verify(storagePartition).createSnapshot();
      blobSnapshotManager.decreaseConcurrentUserCount(blobTransferPayload);
    } finally {
      finishCleanup.countDown();
      cleanupExecutor.shutdownNow();
      transferThread.join(5000);
      blobSnapshotManager.shutdown();
    }
  }
}
