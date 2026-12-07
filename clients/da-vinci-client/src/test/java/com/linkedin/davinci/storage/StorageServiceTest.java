package com.linkedin.davinci.storage;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linkedin.davinci.config.VeniceClusterConfig;
import com.linkedin.davinci.config.VeniceConfigLoader;
import com.linkedin.davinci.config.VeniceServerConfig;
import com.linkedin.davinci.config.VeniceStoreVersionConfig;
import com.linkedin.davinci.stats.AggVersionedStorageEngineStats;
import com.linkedin.davinci.stats.RocksDBMemoryStats;
import com.linkedin.davinci.store.DelegatingStorageEngine;
import com.linkedin.davinci.store.StorageEngine;
import com.linkedin.davinci.store.StorageEngineFactory;
import com.linkedin.venice.exceptions.VeniceNoStoreException;
import com.linkedin.venice.helix.SafeHelixDataAccessor;
import com.linkedin.venice.helix.SafeHelixManager;
import com.linkedin.venice.kafka.protocol.state.PartitionState;
import com.linkedin.venice.kafka.protocol.state.StoreVersionState;
import com.linkedin.venice.meta.PartitionerConfig;
import com.linkedin.venice.meta.PersistenceType;
import com.linkedin.venice.meta.ReadOnlyStoreRepository;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.serialization.avro.InternalAvroSpecificSerializer;
import com.linkedin.venice.utils.TestUtils;
import com.linkedin.venice.utils.Utils;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.IdealState;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.internal.util.collections.Sets;
import org.testng.Assert;
import org.testng.annotations.Test;


public class StorageServiceTest {
  private static final String storeName = Utils.getUniqueString("rocksdb_store_test");
  private final ReadOnlyStoreRepository storeRepository = mock(ReadOnlyStoreRepository.class);
  private static final int versionNumber = 0;
  private static final String storageEngineName = Version.composeKafkaTopic(storeName, versionNumber);

  @Test
  public void testDeleteStorageEngineOnRocksDBError() {
    Version mockVersion = mock(Version.class);
    when(mockVersion.isActiveActiveReplicationEnabled()).thenReturn(false);
    Store mockStore = mock(Store.class);
    when(mockStore.getVersion(versionNumber)).thenReturn(null).thenReturn(mockVersion);

    // no store or no version exists, delete the store
    when(storeRepository.getStoreOrThrow(storeName)).thenThrow(VeniceNoStoreException.class).thenReturn(mockStore);
    StorageEngineFactory factory = mock(StorageEngineFactory.class);
    StorageService.deleteStorageEngineOnRocksDBError(storageEngineName, storeRepository, factory);
    verify(factory, times(1)).removeStorageEngine(storageEngineName);

    StorageService.deleteStorageEngineOnRocksDBError(storageEngineName, storeRepository, factory);
    verify(factory, times(2)).removeStorageEngine(storageEngineName);

    StorageService.deleteStorageEngineOnRocksDBError(storageEngineName, storeRepository, factory);
    verify(factory, times(2)).removeStorageEngine(storageEngineName);
  }

  @Test
  public void testGetStoreAndUserPartitionsMapping() {
    VeniceConfigLoader configLoader = mock(VeniceConfigLoader.class);
    VeniceServerConfig mockServerConfig = mock(VeniceServerConfig.class);
    when(mockServerConfig.getDataBasePath()).thenReturn("/tmp");
    when(configLoader.getVeniceServerConfig()).thenReturn(mockServerConfig);

    AggVersionedStorageEngineStats storageEngineStats = mock(AggVersionedStorageEngineStats.class);
    RocksDBMemoryStats rocksDBMemoryStats = mock(RocksDBMemoryStats.class);
    InternalAvroSpecificSerializer<StoreVersionState> storeVersionStateSerializer =
        mock(InternalAvroSpecificSerializer.class);
    InternalAvroSpecificSerializer<PartitionState> partitionStateSerializer =
        mock(InternalAvroSpecificSerializer.class);
    ReadOnlyStoreRepository storeRepository = mock(ReadOnlyStoreRepository.class);
    StorageEngineFactory mockStorageEngineFactory = mock(StorageEngineFactory.class);

    String resourceName = "test_store_v1";
    String storeName = "test_store";
    Store mockStore = mock(Store.class);
    Version mockVersion = mock(Version.class);
    PartitionerConfig mockPartitionerConfig = mock(PartitionerConfig.class);
    when(mockPartitionerConfig.getAmplificationFactor()).thenReturn(1);
    when(mockVersion.getPartitionerConfig()).thenReturn(mockPartitionerConfig);
    when(mockStore.getVersion(1)).thenReturn(mockVersion);

    when(storeRepository.getStore(storeName)).thenReturn(mockStore);

    VeniceStoreVersionConfig storeVersionConfig = mock(VeniceStoreVersionConfig.class);
    when(storeVersionConfig.getStoreVersionName()).thenReturn(resourceName);
    when(storeVersionConfig.isStorePersistenceTypeKnown()).thenReturn(true);
    when(storeVersionConfig.getPersistenceType()).thenReturn(PersistenceType.BLACK_HOLE);
    when(storeVersionConfig.getStorePersistenceType()).thenReturn(PersistenceType.BLACK_HOLE);

    when(configLoader.getStoreConfig(eq(resourceName), eq(PersistenceType.BLACK_HOLE))).thenReturn(storeVersionConfig);

    StorageEngine mockStorageEngine = mock(StorageEngine.class);
    when(mockStorageEngineFactory.getStorageEngine(storeVersionConfig, false)).thenReturn(mockStorageEngine);
    Set<Integer> partitionSet = new HashSet<>(Arrays.asList(1, 2, 3));
    when(mockStorageEngine.getPersistedPartitionIds()).thenReturn(partitionSet);
    when(mockStorageEngine.getStoreVersionName()).thenReturn(resourceName);
    when(mockStorageEngineFactory.getPersistedStoreNames()).thenReturn(Sets.newSet(resourceName));
    when(mockStorageEngineFactory.getPersistenceType()).thenReturn(PersistenceType.BLACK_HOLE);

    Map<PersistenceType, StorageEngineFactory> persistenceTypeToStorageEngineFactoryMap = new HashMap<>();
    persistenceTypeToStorageEngineFactoryMap.put(PersistenceType.BLACK_HOLE, mockStorageEngineFactory);
    StorageService storageService = new StorageService(
        configLoader,
        storageEngineStats,
        rocksDBMemoryStats,
        storeVersionStateSerializer,
        partitionStateSerializer,
        storeRepository,
        true,
        true,
        (s) -> true,
        Optional.of(persistenceTypeToStorageEngineFactoryMap));

    Map<String, Set<Integer>> expectedMapping = new HashMap<>();
    expectedMapping.put(resourceName, partitionSet);
    Assert.assertEquals(storageService.getStoreAndUserPartitionsMapping(), expectedMapping);
  }

  @Test
  public void testStartupCleanupDropsOnlyUnassignedPartitionsBeforeShutdown() throws Exception {
    String topic = "test_store_v1";
    String otherTopic = "other_store_v1";
    String host = "local_host";
    VeniceServerConfig serverConfig = mock(VeniceServerConfig.class);
    when(serverConfig.isDeleteUnassignedPartitionsOnStartupEnabled()).thenReturn(true);
    VeniceConfigLoader configLoader = createConfigLoader(serverConfig);
    VeniceClusterConfig clusterConfig = mock(VeniceClusterConfig.class);
    when(configLoader.getVeniceClusterConfig()).thenReturn(clusterConfig);
    when(clusterConfig.getClusterName()).thenReturn("test_cluster");

    SafeHelixManager manager = mock(SafeHelixManager.class);
    SafeHelixDataAccessor helixDataAccessor = mock(SafeHelixDataAccessor.class);
    when(manager.getHelixDataAccessor()).thenReturn(helixDataAccessor);
    when(manager.getInstanceName()).thenReturn(host);

    IdealState idealState = mock(IdealState.class);
    ZNRecord record = new ZNRecord(topic);
    record.setListFields(
        Map.of(topic + "_0", List.of("other_host"), topic + "_1", List.of(host), otherTopic + "_1", List.of(host)));
    record.setMapFields(Map.of(topic + "_0", Map.of(host, "LEADER")));
    when(idealState.getRecord()).thenReturn(record);

    StorageEngineFactory factory = mock(StorageEngineFactory.class);
    StorageService storageService = createStorageService(storeRepository, configLoader, factory);
    StorageEngine storageEngine = mockStorageEngine(topic);
    StorageEngine otherEngine = mockStorageEngine(otherTopic);
    when(storageEngine.getPartitionIds()).thenReturn(Set.of(0, 1));
    when(otherEngine.getPartitionIds()).thenReturn(Set.of(0, 1));
    storageService.getStorageEngineRepository().addLocalStorageEngine(new DelegatingStorageEngine<>(storageEngine));
    storageService.getStorageEngineRepository().addLocalStorageEngine(new DelegatingStorageEngine<>(otherEngine));

    CountDownLatch droppingPartition = new CountDownLatch(1);
    CountDownLatch finishDrop = new CountDownLatch(1);
    // Pause the first lookup so shutdown is queued before the sweep reaches its second store.
    doAnswer(invocation -> {
      droppingPartition.countDown();
      Assert.assertTrue(finishDrop.await(30, TimeUnit.SECONDS));
      return idealState;
    }).when(helixDataAccessor).getProperty((PropertyKey) any());

    storageService.start();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    FutureTask<Void> stop = new FutureTask<>(() -> {
      storageService.stop();
      return null;
    });
    Thread stopThread = new Thread(stop, "test-stop-during-cleanup");
    try {
      Future<?> cleanup = executor.submit(() -> storageService.checkWhetherStoragePartitionsShouldBeKeptOrNot(manager));
      Assert.assertTrue(droppingPartition.await(10, TimeUnit.SECONDS));
      stopThread.start();
      TestUtils.waitForNonDeterministicAssertion(
          10,
          TimeUnit.SECONDS,
          () -> Assert.assertEquals(stopThread.getState(), Thread.State.WAITING));
      finishDrop.countDown();
      cleanup.get(10, TimeUnit.SECONDS);
      stop.get(10, TimeUnit.SECONDS);

      for (StorageEngine engine: List.of(storageEngine, otherEngine)) {
        InOrder order = inOrder(engine, factory);
        order.verify(engine).dropPartition(0);
        order.verify(factory).close();
        verify(engine, never()).dropPartition(1);
      }
    } finally {
      finishDrop.countDown();
      executor.shutdownNow();
      stopThread.join(TimeUnit.SECONDS.toMillis(10));
    }
  }

  @Test
  public void testBlockedDropDoesNotBlockAnotherStoreButSerializesSamePartitionReopen() throws Exception {
    String topic = "test_store_v1";
    String otherTopic = "other_store_v1";
    VeniceStoreVersionConfig config = mock(VeniceStoreVersionConfig.class);
    when(config.getStoreVersionName()).thenReturn(topic);
    when(config.getStorePersistenceType()).thenReturn(PersistenceType.ROCKS_DB);
    VeniceStoreVersionConfig otherConfig = mock(VeniceStoreVersionConfig.class);
    when(otherConfig.getStoreVersionName()).thenReturn(otherTopic);
    VeniceServerConfig serverConfig = mock(VeniceServerConfig.class);
    when(serverConfig.isDaVinciClient()).thenReturn(true);
    VeniceConfigLoader configLoader = createConfigLoader(serverConfig);
    when(configLoader.getStoreConfig(topic)).thenReturn(config);
    StorageEngineFactory factory = mock(StorageEngineFactory.class);
    StorageService storageService = createStorageService(storeRepository, configLoader, factory);

    StorageEngine engine = mockStorageEngine(topic);
    when(engine.getType()).thenReturn(PersistenceType.ROCKS_DB);
    when(engine.getPartitionIds()).thenReturn(Set.of());
    StorageEngine otherEngine = mockStorageEngine(otherTopic);
    when(otherEngine.getPartitionIds()).thenReturn(Set.of(1));
    StorageEngine reopenedEngine = mockStorageEngine(topic);
    when(factory.getStorageEngine(config, false)).thenReturn(reopenedEngine);
    storageService.getStorageEngineRepository().addLocalStorageEngine(new DelegatingStorageEngine<>(engine));
    storageService.getStorageEngineRepository().addLocalStorageEngine(new DelegatingStorageEngine<>(otherEngine));

    CountDownLatch dropStarted = new CountDownLatch(1);
    CountDownLatch finishDrop = new CountDownLatch(1);
    doAnswer(invocation -> {
      dropStarted.countDown();
      Assert.assertTrue(finishDrop.await(30, TimeUnit.SECONDS));
      return null;
    }).when(engine).dropPartition(0);

    ExecutorService dropExecutor = Executors.newFixedThreadPool(2);
    FutureTask<StorageEngine> reopen =
        new FutureTask<>(() -> storageService.openStoreForNewPartition(config, 0, () -> null));
    Thread reopenThread = new Thread(reopen, "test-reopen-partition");
    try {
      Future<?> drop = dropExecutor.submit(() -> storageService.dropStorePartition(config, 0));
      Assert.assertTrue(dropStarted.await(10, TimeUnit.SECONDS));

      dropExecutor.submit(() -> storageService.dropStorePartition(otherConfig, 0)).get(10, TimeUnit.SECONDS);
      verify(otherEngine).dropPartition(0);
      reopenThread.start();
      TestUtils.waitForNonDeterministicAssertion(
          10,
          TimeUnit.SECONDS,
          () -> Assert.assertEquals(reopenThread.getState(), Thread.State.WAITING));
      finishDrop.countDown();
      drop.get(10, TimeUnit.SECONDS);
      Assert.assertSame(reopen.get(10, TimeUnit.SECONDS), storageService.getStorageEngine(topic));
      verify(reopenedEngine).addStoragePartitionIfAbsent(0);
    } finally {
      finishDrop.countDown();
      dropExecutor.shutdownNow();
      reopenThread.join(TimeUnit.SECONDS.toMillis(10));
    }
  }

  @Test
  public void testStopWaitsForPartitionOpenBeforeClosingStorage() throws Exception {
    String topic = "test_store_v1";
    VeniceStoreVersionConfig config = mock(VeniceStoreVersionConfig.class);
    when(config.getStoreVersionName()).thenReturn(topic);
    StorageEngineFactory factory = mock(StorageEngineFactory.class);
    StorageService storageService =
        createStorageService(storeRepository, createConfigLoader(mock(VeniceServerConfig.class)), factory);
    StorageEngine engine = mockStorageEngine(topic);
    storageService.getStorageEngineRepository().addLocalStorageEngine(new DelegatingStorageEngine<>(engine));

    CountDownLatch openingPartition = new CountDownLatch(1);
    CountDownLatch finishOpen = new CountDownLatch(1);
    doAnswer(invocation -> {
      openingPartition.countDown();
      Assert.assertTrue(finishOpen.await(30, TimeUnit.SECONDS));
      return null;
    }).when(engine).addStoragePartitionIfAbsent(0);

    storageService.start();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    FutureTask<Void> stop = new FutureTask<>(() -> {
      storageService.stop();
      return null;
    });
    Thread stopThread = new Thread(stop, "test-stop-storage");
    try {
      Future<StorageEngine> open =
          executor.submit(() -> storageService.openStoreForNewPartition(config, 0, () -> null));
      Assert.assertTrue(openingPartition.await(10, TimeUnit.SECONDS));
      stopThread.start();
      TestUtils.waitForNonDeterministicAssertion(
          10,
          TimeUnit.SECONDS,
          () -> Assert.assertEquals(stopThread.getState(), Thread.State.WAITING));
      verify(engine, never()).close();
      verify(factory, never()).close();

      finishOpen.countDown();
      open.get(10, TimeUnit.SECONDS);
      stop.get(10, TimeUnit.SECONDS);
      InOrder order = inOrder(engine, factory);
      order.verify(engine).close();
      order.verify(factory).close();
    } finally {
      finishOpen.countDown();
      executor.shutdownNow();
      stopThread.join(TimeUnit.SECONDS.toMillis(10));
    }
  }

  private static StorageEngine mockStorageEngine(String topic) {
    StorageEngine engine = mock(StorageEngine.class);
    when(engine.getStoreVersionName()).thenReturn(topic);
    return engine;
  }

  private StorageService createStorageServiceForRmdTest(
      ReadOnlyStoreRepository mockStoreRepo,
      VeniceServerConfig mockServerConfig,
      StorageEngineFactory mockFactory) {
    return createStorageService(mockStoreRepo, createConfigLoader(mockServerConfig), mockFactory);
  }

  private static VeniceConfigLoader createConfigLoader(VeniceServerConfig serverConfig) {
    VeniceConfigLoader configLoader = mock(VeniceConfigLoader.class);
    when(configLoader.getVeniceServerConfig()).thenReturn(serverConfig);
    when(serverConfig.getDataBasePath()).thenReturn("/tmp");
    return configLoader;
  }

  private StorageService createStorageService(
      ReadOnlyStoreRepository mockStoreRepo,
      VeniceConfigLoader configLoader,
      StorageEngineFactory mockFactory) {
    AggVersionedStorageEngineStats storageEngineStats = mock(AggVersionedStorageEngineStats.class);
    RocksDBMemoryStats rocksDBMemoryStats = mock(RocksDBMemoryStats.class);
    InternalAvroSpecificSerializer<StoreVersionState> storeVersionStateSerializer =
        mock(InternalAvroSpecificSerializer.class);
    InternalAvroSpecificSerializer<PartitionState> partitionStateSerializer =
        mock(InternalAvroSpecificSerializer.class);

    when(mockFactory.getPersistenceType()).thenReturn(PersistenceType.ROCKS_DB);
    when(mockFactory.getPersistedStoreNames()).thenReturn(new HashSet<>());

    return new StorageService(
        configLoader,
        storageEngineStats,
        rocksDBMemoryStats,
        storeVersionStateSerializer,
        partitionStateSerializer,
        mockStoreRepo,
        false,
        false,
        (s) -> true,
        Optional.of(Map.of(PersistenceType.ROCKS_DB, mockFactory)));
  }

  /**
   * Tests the happy path: version metadata is available immediately, and the version-level
   * AA config is used to determine whether RMD is enabled.
   */
  @Test
  public void testIsReplicationMetadataEnabledHappyPath() {
    String testStore = "test_rmd_store";
    int versionNum = 1;
    String topicName = Version.composeKafkaTopic(testStore, versionNum);

    Version mockVersion = mock(Version.class);
    when(mockVersion.isActiveActiveReplicationEnabled()).thenReturn(true);

    Store mockStore = mock(Store.class);
    when(mockStore.getVersion(versionNum)).thenReturn(mockVersion);

    ReadOnlyStoreRepository mockStoreRepo = mock(ReadOnlyStoreRepository.class);
    when(mockStoreRepo.getStoreOrThrow(testStore)).thenReturn(mockStore);

    VeniceServerConfig mockServerConfig = mock(VeniceServerConfig.class);
    when(mockServerConfig.isDaVinciClient()).thenReturn(false);

    StorageEngine mockEngine = mock(StorageEngine.class);
    StorageEngineFactory mockFactory = mock(StorageEngineFactory.class);

    VeniceStoreVersionConfig mockStoreVersionConfig = mock(VeniceStoreVersionConfig.class);
    when(mockStoreVersionConfig.getStoreVersionName()).thenReturn(topicName);
    when(mockStoreVersionConfig.isStorePersistenceTypeKnown()).thenReturn(true);
    when(mockStoreVersionConfig.getStorePersistenceType()).thenReturn(PersistenceType.ROCKS_DB);

    when(mockEngine.getStoreVersionName()).thenReturn(topicName);

    // Capture the boolean argument to verify RMD is enabled
    ArgumentCaptor<Boolean> rmdCaptor = ArgumentCaptor.forClass(Boolean.class);
    when(mockFactory.getStorageEngine(eq(mockStoreVersionConfig), rmdCaptor.capture())).thenReturn(mockEngine);

    StorageService storageService = createStorageServiceForRmdTest(mockStoreRepo, mockServerConfig, mockFactory);
    storageService.openStore(mockStoreVersionConfig, () -> null);

    Assert.assertTrue(rmdCaptor.getValue(), "RMD should be enabled when version-level AA is true");
  }

  /**
   * Tests the fallback path: version is null, so the code falls back to the store-level
   * Active-Active config immediately (no retry in StorageService).
   */
  @Test
  public void testIsReplicationMetadataEnabledFallbackToStoreLevel() {
    String testStore = "test_rmd_fallback_store";
    int versionNum = 1;
    String topicName = Version.composeKafkaTopic(testStore, versionNum);

    Store mockStore = mock(Store.class);
    // Version is not available
    when(mockStore.getVersion(versionNum)).thenReturn(null);
    // Store-level AA config is the fallback
    when(mockStore.isActiveActiveReplicationEnabled()).thenReturn(true);

    ReadOnlyStoreRepository mockStoreRepo = mock(ReadOnlyStoreRepository.class);
    when(mockStoreRepo.getStoreOrThrow(testStore)).thenReturn(mockStore);

    VeniceServerConfig mockServerConfig = mock(VeniceServerConfig.class);
    when(mockServerConfig.isDaVinciClient()).thenReturn(false);

    StorageEngine mockEngine = mock(StorageEngine.class);
    StorageEngineFactory mockFactory = mock(StorageEngineFactory.class);

    VeniceStoreVersionConfig mockStoreVersionConfig = mock(VeniceStoreVersionConfig.class);
    when(mockStoreVersionConfig.getStoreVersionName()).thenReturn(topicName);
    when(mockStoreVersionConfig.isStorePersistenceTypeKnown()).thenReturn(true);
    when(mockStoreVersionConfig.getStorePersistenceType()).thenReturn(PersistenceType.ROCKS_DB);

    when(mockEngine.getStoreVersionName()).thenReturn(topicName);

    ArgumentCaptor<Boolean> rmdCaptor = ArgumentCaptor.forClass(Boolean.class);
    when(mockFactory.getStorageEngine(eq(mockStoreVersionConfig), rmdCaptor.capture())).thenReturn(mockEngine);

    StorageService storageService = createStorageServiceForRmdTest(mockStoreRepo, mockServerConfig, mockFactory);
    storageService.openStore(mockStoreVersionConfig, () -> null);

    Assert.assertTrue(
        rmdCaptor.getValue(),
        "RMD should be enabled via store-level AA fallback when version is not available");
  }

  /**
   * Tests that when store-level AA is false and version is not available, the fallback correctly returns false.
   */
  @Test
  public void testIsReplicationMetadataEnabledFallbackReturnsFalse() {
    String testStore = "test_rmd_fallback_false_store";
    int versionNum = 1;
    String topicName = Version.composeKafkaTopic(testStore, versionNum);

    Store mockStore = mock(Store.class);
    when(mockStore.getVersion(versionNum)).thenReturn(null);
    // Store-level AA is disabled
    when(mockStore.isActiveActiveReplicationEnabled()).thenReturn(false);

    ReadOnlyStoreRepository mockStoreRepo = mock(ReadOnlyStoreRepository.class);
    when(mockStoreRepo.getStoreOrThrow(testStore)).thenReturn(mockStore);

    VeniceServerConfig mockServerConfig = mock(VeniceServerConfig.class);
    when(mockServerConfig.isDaVinciClient()).thenReturn(false);

    StorageEngine mockEngine = mock(StorageEngine.class);
    StorageEngineFactory mockFactory = mock(StorageEngineFactory.class);

    VeniceStoreVersionConfig mockStoreVersionConfig = mock(VeniceStoreVersionConfig.class);
    when(mockStoreVersionConfig.getStoreVersionName()).thenReturn(topicName);
    when(mockStoreVersionConfig.isStorePersistenceTypeKnown()).thenReturn(true);
    when(mockStoreVersionConfig.getStorePersistenceType()).thenReturn(PersistenceType.ROCKS_DB);

    when(mockEngine.getStoreVersionName()).thenReturn(topicName);

    ArgumentCaptor<Boolean> rmdCaptor = ArgumentCaptor.forClass(Boolean.class);
    when(mockFactory.getStorageEngine(eq(mockStoreVersionConfig), rmdCaptor.capture())).thenReturn(mockEngine);

    StorageService storageService = createStorageServiceForRmdTest(mockStoreRepo, mockServerConfig, mockFactory);
    storageService.openStore(mockStoreVersionConfig, () -> null);

    Assert.assertFalse(
        rmdCaptor.getValue(),
        "RMD should be disabled when store-level AA is false and version is not available");
  }
}
