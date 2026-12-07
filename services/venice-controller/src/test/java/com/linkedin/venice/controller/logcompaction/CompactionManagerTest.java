package com.linkedin.venice.controller.logcompaction;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.venice.controller.VeniceControllerClusterConfig;
import com.linkedin.venice.controller.VeniceControllerMultiClusterConfig;
import com.linkedin.venice.controller.repush.RepushJobRequest;
import com.linkedin.venice.controller.repush.RepushOrchestrator;
import com.linkedin.venice.controller.stats.LogCompactionStats;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.MultiStoreInfoResponse;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.HybridStoreConfig;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.stats.dimensions.StoreRepushTriggerSource;
import com.linkedin.venice.utils.Utils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.mockito.Mockito;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;


public class CompactionManagerTest {
  private static final long COMPACTION_THRESHOLD = 24; // 24 hours ago
  private static final long BATCH_COMPACTION_THRESHOLD_DAYS = 30;
  private static final String TEST_STORE_NAME_PREFIX = "test-store";
  private static final String TEST_CLUSTER_NAME_1 = "test-cluster-1";
  private static final String TEST_CLUSTER_NAME_2 = "test-cluster-2";
  private static final String TEST_CLUSTER_NAME_3 = "test-cluster-3";
  private CompactionManager testCompactionManager;
  private RepushOrchestrator mockRepushOrchestrator;
  private LogCompactionStats mockLogCompactionStats;

  @BeforeMethod
  public void setUp() {
    mockRepushOrchestrator = mock(RepushOrchestrator.class);
    mockLogCompactionStats = mock(LogCompactionStats.class);

    Map<String, LogCompactionStats> statsMap = new HashMap<>();
    statsMap.put(TEST_CLUSTER_NAME_1, mockLogCompactionStats);
    statsMap.put(TEST_CLUSTER_NAME_2, mockLogCompactionStats);

    VeniceControllerClusterConfig cluster1Config = mock(VeniceControllerClusterConfig.class);
    when(cluster1Config.isLogCompactionEnabled()).thenReturn(true);
    when(cluster1Config.getLogCompactionVersionStalenessThresholdMS()).thenReturn(TimeUnit.HOURS.toMillis(24));
    when(cluster1Config.getLogCompactionBatchVersionStalenessThresholdMS()).thenReturn(-1L);

    VeniceControllerClusterConfig cluster2Config = mock(VeniceControllerClusterConfig.class);
    when(cluster2Config.isLogCompactionEnabled()).thenReturn(true);
    when(cluster2Config.getLogCompactionVersionStalenessThresholdMS()).thenReturn(TimeUnit.HOURS.toMillis(48));
    when(cluster2Config.getLogCompactionBatchVersionStalenessThresholdMS())
        .thenReturn(TimeUnit.DAYS.toMillis(BATCH_COMPACTION_THRESHOLD_DAYS));

    VeniceControllerClusterConfig cluster3Config = mock(VeniceControllerClusterConfig.class);
    when(cluster3Config.isLogCompactionEnabled()).thenReturn(false);
    when(cluster3Config.getLogCompactionVersionStalenessThresholdMS()).thenReturn(TimeUnit.HOURS.toMillis(48));
    when(cluster3Config.getLogCompactionBatchVersionStalenessThresholdMS()).thenReturn(-1L);

    VeniceControllerMultiClusterConfig multiClusterConfig = mock(VeniceControllerMultiClusterConfig.class);
    when(multiClusterConfig.getClusters())
        .thenReturn(new HashSet<>(Arrays.asList(TEST_CLUSTER_NAME_1, TEST_CLUSTER_NAME_2, TEST_CLUSTER_NAME_3)));
    when(multiClusterConfig.getControllerConfig(TEST_CLUSTER_NAME_1)).thenReturn(cluster1Config);
    when(multiClusterConfig.getControllerConfig(TEST_CLUSTER_NAME_2)).thenReturn(cluster2Config);
    when(multiClusterConfig.getControllerConfig(TEST_CLUSTER_NAME_3)).thenReturn(cluster3Config);

    Set<RepushCandidateFilter> candidateFilters =
        Collections.singleton(new StoreRepushCandidateFilter(multiClusterConfig));
    Set<RepushCandidateTrigger> candidateTriggers =
        Collections.singleton(new VersionStalenessTrigger(multiClusterConfig));

    testCompactionManager =
        new CompactionManager(mockRepushOrchestrator, candidateFilters, candidateTriggers, statsMap);
  }

  @Test
  public void testFilterStoresForCompaction() {
    ArrayList<StoreInfo> storeInfoList = new ArrayList<>();

    // setup test store Version mocks
    int currentVersionNumber = 2;
    int ongoingPushVersionNumber = 3;
    Version version1 = mock(Version.class);
    Version version2 = mock(Version.class);
    Version version3 = mock(Version.class);
    Version version4 = mock(Version.class);
    Version ongoingPushVersion = mock(Version.class);
    Version version5 = mock(Version.class);
    Version version6 = mock(Version.class);
    Version version7 = mock(Version.class);
    Version version8 = mock(Version.class);
    Version version9 = mock(Version.class);

    // set version number for Version mocks
    when(version1.getNumber()).thenReturn(currentVersionNumber);
    when(version2.getNumber()).thenReturn(currentVersionNumber);
    when(version3.getNumber()).thenReturn(currentVersionNumber);
    when(version4.getNumber()).thenReturn(currentVersionNumber);
    when(ongoingPushVersion.getNumber()).thenReturn(ongoingPushVersionNumber);
    when(version5.getNumber()).thenReturn(currentVersionNumber);
    when(version6.getNumber()).thenReturn(currentVersionNumber);
    when(version7.getNumber()).thenReturn(currentVersionNumber);
    when(version8.getNumber()).thenReturn(currentVersionNumber);
    when(version9.getNumber()).thenReturn(currentVersionNumber);

    // set createTime for Version mocks

    // 25 hours
    when(version1.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD + 1));

    // 48 hours
    when(version2.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD * 2));

    // 23 hours
    when(version3.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD - 1));

    // 48 hours
    when(version4.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD * 2));

    // 23 hours
    when(ongoingPushVersion.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD - 1));

    // 23 hours
    when(version5.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD - 1));

    // 25 hours
    when(version6.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD + 1));

    // 25 hours
    when(version7.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD + 1));

    // 25 hours
    when(version8.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD + 1));

    // 25 hours
    when(version9.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD + 1));

    // Mock StoreInfo instances
    StoreInfo store1 = new StoreInfo();
    StoreInfo store2 = new StoreInfo();
    StoreInfo store3 = new StoreInfo();
    StoreInfo store4 = new StoreInfo();
    StoreInfo store5 = new StoreInfo();
    StoreInfo store6 = new StoreInfo();
    StoreInfo store7 = new StoreInfo();
    StoreInfo store8 = new StoreInfo();
    StoreInfo store9 = new StoreInfo();

    // Set store names
    store1.setName(TEST_STORE_NAME_PREFIX + "1");
    store2.setName(TEST_STORE_NAME_PREFIX + "2");
    store3.setName(TEST_STORE_NAME_PREFIX + "3");
    store4.setName(TEST_STORE_NAME_PREFIX + "4");
    store5.setName(TEST_STORE_NAME_PREFIX + "5");
    store6.setName(TEST_STORE_NAME_PREFIX + "6");
    store7.setName(TEST_STORE_NAME_PREFIX + "7");
    store8.setName(TEST_STORE_NAME_PREFIX + "8");
    store9.setName(TEST_STORE_NAME_PREFIX + "9");

    // Return Version mocks when getVersion() is called
    store1.setVersions(Collections.singletonList(version1));
    store2.setVersions(Collections.singletonList(version2));
    store3.setVersions(Collections.singletonList(version3));
    store4.setVersions(Arrays.asList(version4, ongoingPushVersion));
    store5.setVersions(Collections.singletonList(version5));
    store6.setVersions(Collections.singletonList(version6));
    store7.setVersions(Collections.singletonList(version7));
    store8.setVersions(Collections.singletonList(version8));
    store9.setVersions(Collections.singletonList(version9));

    // Mock HybridStoreConfig for the first two StoreInfo instances
    store1.setHybridStoreConfig(mock(HybridStoreConfig.class));
    store2.setHybridStoreConfig(mock(HybridStoreConfig.class));
    store4.setHybridStoreConfig(mock(HybridStoreConfig.class));
    store5.setHybridStoreConfig(mock(HybridStoreConfig.class));
    store6.setHybridStoreConfig(mock(HybridStoreConfig.class));
    store7.setHybridStoreConfig(mock(HybridStoreConfig.class));
    store8.setHybridStoreConfig(mock(HybridStoreConfig.class));
    store9.setHybridStoreConfig(mock(HybridStoreConfig.class));

    // Set isActiveActiveReplicationEnabled for the first two StoreInfo instances
    store1.setActiveActiveReplicationEnabled(true);
    store2.setActiveActiveReplicationEnabled(true);
    store3.setActiveActiveReplicationEnabled(true);
    store4.setActiveActiveReplicationEnabled(true);
    store5.setActiveActiveReplicationEnabled(false);
    store6.setActiveActiveReplicationEnabled(true);
    store7.setActiveActiveReplicationEnabled(true);
    store8.setActiveActiveReplicationEnabled(true);
    store9.setActiveActiveReplicationEnabled(true);

    // Set compaction enabled for all but store6
    store1.setCompactionEnabled(true);
    store2.setCompactionEnabled(true);
    store3.setCompactionEnabled(true);
    store4.setCompactionEnabled(true);
    store5.setCompactionEnabled(true);
    store6.setCompactionEnabled(false);
    store7.setCompactionEnabled(true);
    store8.setCompactionEnabled(true);
    store9.setCompactionEnabled(true);

    // Set store-level compaction threshold
    store1.setCompactionThreshold(-1);
    store2.setCompactionThreshold(-1);
    store3.setCompactionThreshold(-1);
    store4.setCompactionThreshold(-1);
    store5.setCompactionThreshold(-1);
    store6.setCompactionThreshold(-1);
    store7.setCompactionThreshold(TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD) * 2);
    store8.setCompactionThreshold(TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD) / 2);
    store9.setCompactionThreshold(-1);

    // Set store-level Writes Enabled
    store1.setEnableStoreWrites(true);
    store2.setEnableStoreWrites(true);
    store3.setEnableStoreWrites(true);
    store4.setEnableStoreWrites(true);
    store5.setEnableStoreWrites(true);
    store6.setEnableStoreWrites(true);
    store7.setEnableStoreWrites(true);
    store8.setEnableStoreWrites(true);
    store9.setEnableStoreWrites(false);

    // Add StoreInfo instances to the list
    storeInfoList.add(store1);
    storeInfoList.add(store2);
    storeInfoList.add(store3);
    storeInfoList.add(store4);
    storeInfoList.add(store5);
    storeInfoList.add(store6);
    storeInfoList.add(store7);
    storeInfoList.add(store8);
    storeInfoList.add(store9);

    // Verify stores compaction-ready status
    assertTrue(testCompactionManager.filterStore(store1, TEST_CLUSTER_NAME_1)); // compacted more than threshold
                                                                                // (>24hrs)
    assertFalse(testCompactionManager.filterStore(store1, TEST_CLUSTER_NAME_2)); // compacted less than threshold
                                                                                 // (<48hrs)
    assertFalse(testCompactionManager.filterStore(store1, TEST_CLUSTER_NAME_3)); // cluster level config false
                                                                                 // (<48hrs)
    assertTrue(testCompactionManager.filterStore(store2, TEST_CLUSTER_NAME_1)); // compacted more than threshold
                                                                                // (>24hrs)
    assertFalse(testCompactionManager.filterStore(store3, TEST_CLUSTER_NAME_1)); // compacted within threshold
                                                                                 // (<24hrs)
    assertFalse(testCompactionManager.filterStore(store4, TEST_CLUSTER_NAME_1)); // ongoing push version threshold
                                                                                 // (<24hrs)
    assertFalse(testCompactionManager.filterStore(store5, TEST_CLUSTER_NAME_1)); // non-AA store
    assertFalse(testCompactionManager.filterStore(store6, TEST_CLUSTER_NAME_1)); // Store level compaction
                                                                                 // disabled
    assertFalse(testCompactionManager.filterStore(store7, TEST_CLUSTER_NAME_1)); // Store level threshold not
                                                                                 // reached
    assertTrue(testCompactionManager.filterStore(store8, TEST_CLUSTER_NAME_1)); // Store level threshold reached
    assertFalse(testCompactionManager.filterStore(store9, TEST_CLUSTER_NAME_1)); // Store level threshold reached

    // Test
    List<StoreInfo> compactionReadyStores =
        testCompactionManager.filterStoresForCompaction(storeInfoList, TEST_CLUSTER_NAME_1);

    // Validate recordStoreNominatedForCompactionCount metric emission
    verify(mockLogCompactionStats, Mockito.times(1)).recordStoreNominatedForCompactionCount(store1.getName());
    verify(mockLogCompactionStats, Mockito.times(1)).recordStoreNominatedForCompactionCount(store2.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).recordStoreNominatedForCompactionCount(store3.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).recordStoreNominatedForCompactionCount(store4.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).recordStoreNominatedForCompactionCount(store5.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).recordStoreNominatedForCompactionCount(store6.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).recordStoreNominatedForCompactionCount(store7.getName());
    verify(mockLogCompactionStats, Mockito.times(1)).recordStoreNominatedForCompactionCount(store8.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).recordStoreNominatedForCompactionCount(store9.getName());

    // Validate setCompactionEligible metric emission
    verify(mockLogCompactionStats, Mockito.times(1)).setCompactionEligible(store1.getName());
    verify(mockLogCompactionStats, Mockito.times(1)).setCompactionEligible(store2.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).setCompactionEligible(store3.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).setCompactionEligible(store4.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).setCompactionEligible(store5.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).setCompactionEligible(store6.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).setCompactionEligible(store7.getName());
    verify(mockLogCompactionStats, Mockito.times(1)).setCompactionEligible(store8.getName());
    verify(mockLogCompactionStats, Mockito.times(0)).setCompactionEligible(store9.getName());

    // Test validation
    assertEquals(compactionReadyStores.size(), 3);
    assertTrue(compactionReadyStores.contains(store1));
    assertTrue(compactionReadyStores.contains(store2));
    assertFalse(compactionReadyStores.contains(store3));
    assertFalse(compactionReadyStores.contains(store4));
    assertFalse(compactionReadyStores.contains(store5));
    assertFalse(compactionReadyStores.contains(store6));
    assertFalse(compactionReadyStores.contains(store7));
    assertTrue(compactionReadyStores.contains(store8));
    assertFalse(compactionReadyStores.contains(store9));
  }

  @Test(expectedExceptions = VeniceException.class)
  public void testRepushStoreWithNullResponse() throws Exception {
    // Setup a mocked RepushOrchestrator that returns null on repush()
    when(mockRepushOrchestrator.repush(any())).thenReturn(null);

    // Create a RepushJobRequest
    RepushJobRequest repushJobRequest = new RepushJobRequest(
        TEST_CLUSTER_NAME_1,
        Utils.getUniqueString(TEST_STORE_NAME_PREFIX),
        StoreRepushTriggerSource.MANUAL);

    // Call the repushStore method and expect a VeniceException
    testCompactionManager.repushStore(repushJobRequest);
  }

  @Test
  public void testGetStoresForCompaction() {

    String colo1 = "colo_1";
    String colo2 = "colo_2";

    // Cluster 1
    String store1 = "store_1";
    String store2 = "store_2";

    // Cluster 2
    String store3 = "store_3";
    String store4 = "store_4";

    // Mock version
    Version version1 = mock(Version.class);
    when(version1.getCreatedTime())
        .thenReturn(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(COMPACTION_THRESHOLD + 1));
    when(version1.getNumber()).thenReturn(2);

    // Store Info
    StoreInfo storeInfo1 = createMockStoreInfo(store1, version1);
    StoreInfo storeInfo2 = createMockStoreInfo(store2, version1);
    StoreInfo storeInfo3 = createMockStoreInfo(store3, version1);
    StoreInfo storeInfo4 = createMockStoreInfo(store4, version1);

    // Store Info List
    List<StoreInfo> storeInfoList1 = new ArrayList<>();
    storeInfoList1.add(storeInfo1);
    storeInfoList1.add(storeInfo2);
    List<StoreInfo> storeInfoList2 = new ArrayList<>();
    storeInfoList2.add(storeInfo3);
    storeInfoList2.add(storeInfo4);

    // MultiStoreInfoResponse
    MultiStoreInfoResponse multiStoreInfoResponse1 = mock(MultiStoreInfoResponse.class);
    when(multiStoreInfoResponse1.getStoreInfoList()).thenReturn(storeInfoList1);
    MultiStoreInfoResponse multiStoreInfoResponse2 = mock(MultiStoreInfoResponse.class);
    when(multiStoreInfoResponse2.getStoreInfoList()).thenReturn(storeInfoList2);

    // Controller Client
    ControllerClient mockControllerClient1 = Mockito.mock(ControllerClient.class);
    when(mockControllerClient1.getClusterStores(TEST_CLUSTER_NAME_1)).thenReturn(multiStoreInfoResponse1);
    when(mockControllerClient1.getClusterStores(TEST_CLUSTER_NAME_2)).thenReturn(multiStoreInfoResponse2);
    ControllerClient mockControllerClient2 = Mockito.mock(ControllerClient.class);
    when(mockControllerClient2.getClusterStores(TEST_CLUSTER_NAME_1)).thenReturn(multiStoreInfoResponse1);
    when(mockControllerClient2.getClusterStores(TEST_CLUSTER_NAME_2)).thenReturn(multiStoreInfoResponse2);

    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    controllerClientMap.put(colo1, mockControllerClient1);
    controllerClientMap.put(colo2, mockControllerClient2);

    List<StoreInfo> cluster1StoresForCompaction =
        testCompactionManager.getStoresForCompaction(TEST_CLUSTER_NAME_1, controllerClientMap);
    assertEquals(cluster1StoresForCompaction.size(), 2);
    assertTrue(storeInfoListContains(storeInfo1.getName(), cluster1StoresForCompaction));
    assertTrue(storeInfoListContains(storeInfo2.getName(), cluster1StoresForCompaction));
    assertFalse(storeInfoListContains(storeInfo3.getName(), cluster1StoresForCompaction));
    assertFalse(storeInfoListContains(storeInfo4.getName(), cluster1StoresForCompaction));

    List<StoreInfo> cluster2StoresForCompaction =
        testCompactionManager.getStoresForCompaction(TEST_CLUSTER_NAME_2, controllerClientMap);
    assertEquals(cluster2StoresForCompaction.size(), 2);
    assertFalse(storeInfoListContains(storeInfo1.getName(), cluster2StoresForCompaction));
    assertFalse(storeInfoListContains(storeInfo2.getName(), cluster2StoresForCompaction));
    assertTrue(storeInfoListContains(storeInfo3.getName(), cluster2StoresForCompaction));
    assertTrue(storeInfoListContains(storeInfo4.getName(), cluster2StoresForCompaction));
  }

  @Test
  public void testBatchStoreCompactionEligibility() {
    // Batch-only store, no active-active, last pushed 31 days ago
    StoreInfo staleBatchStore = createStoreInfo("batch_stale", false, false, TimeUnit.DAYS.toMillis(31), -1);
    assertFalse(testCompactionManager.filterStore(staleBatchStore, TEST_CLUSTER_NAME_1)); // batch threshold -1: off
    assertTrue(testCompactionManager.filterStore(staleBatchStore, TEST_CLUSTER_NAME_2)); // > 30 days
    assertFalse(testCompactionManager.filterStore(staleBatchStore, TEST_CLUSTER_NAME_3)); // cluster compaction off

    // Batch threshold (30 days) applies to batch stores, not the hybrid threshold (48 hours)
    StoreInfo recentBatchStore = createStoreInfo("batch_recent", false, false, TimeUnit.DAYS.toMillis(29), -1);
    assertFalse(testCompactionManager.filterStore(recentBatchStore, TEST_CLUSTER_NAME_2));
    StoreInfo hybridStore = createStoreInfo("hybrid", true, true, TimeUnit.DAYS.toMillis(3), -1);
    assertTrue(testCompactionManager.filterStore(hybridStore, TEST_CLUSTER_NAME_2));

    // Store-level threshold overrides the batch cluster threshold, but cannot enable batch when it is off
    StoreInfo batchStoreWithOverride =
        createStoreInfo("batch_override", false, false, TimeUnit.DAYS.toMillis(2), TimeUnit.DAYS.toMillis(1));
    assertTrue(testCompactionManager.filterStore(batchStoreWithOverride, TEST_CLUSTER_NAME_2));
    assertFalse(testCompactionManager.filterStore(batchStoreWithOverride, TEST_CLUSTER_NAME_1));
  }

  private StoreInfo createStoreInfo(
      String storeName,
      boolean hybrid,
      boolean activeActive,
      long versionAgeMs,
      long storeCompactionThresholdMs) {
    Version version = mock(Version.class);
    when(version.getNumber()).thenReturn(1);
    when(version.getCreatedTime()).thenReturn(System.currentTimeMillis() - versionAgeMs);
    StoreInfo storeInfo = new StoreInfo();
    storeInfo.setName(storeName);
    storeInfo.setVersions(Collections.singletonList(version));
    if (hybrid) {
      storeInfo.setHybridStoreConfig(mock(HybridStoreConfig.class));
    }
    storeInfo.setActiveActiveReplicationEnabled(activeActive);
    storeInfo.setCompactionEnabled(true);
    storeInfo.setCompactionThreshold(storeCompactionThresholdMs);
    storeInfo.setEnableStoreWrites(true);
    return storeInfo;
  }

  private StoreInfo createMockStoreInfo(String storeName, Version version) {
    StoreInfo storeInfo = mock(StoreInfo.class);
    when(storeInfo.getName()).thenReturn(storeName);
    when(storeInfo.getHybridStoreConfig()).thenReturn(mock(HybridStoreConfig.class));
    when(storeInfo.getVersions()).thenReturn(Collections.singletonList(version));
    when(storeInfo.isActiveActiveReplicationEnabled()).thenReturn(true);
    when(storeInfo.isCompactionEnabled()).thenReturn(true);
    when(storeInfo.isEnableStoreWrites()).thenReturn(true);
    return storeInfo;
  }

  private boolean storeInfoListContains(String name, List<StoreInfo> storeInfoList) {
    return storeInfoList.stream().anyMatch(storeInfo -> storeInfo.getName().equals(name));
  }
}
