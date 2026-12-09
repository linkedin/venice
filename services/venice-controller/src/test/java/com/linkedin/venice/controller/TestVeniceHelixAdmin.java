package com.linkedin.venice.controller;

import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_USER_STORE_VT;
import static com.linkedin.venice.meta.Version.PushType.INCREMENTAL;
import static com.linkedin.venice.meta.Version.PushType.STREAM;
import static com.linkedin.venice.pubsub.PubSubUtil.getPubSubPositionGrpcWireFormat;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.common.VeniceSystemStoreUtils;
import com.linkedin.venice.controller.kafka.consumer.AdminConsumerService;
import com.linkedin.venice.controller.kafka.consumer.AdminMetadata;
import com.linkedin.venice.controller.kafka.protocol.serializer.AdminOperationSerializer;
import com.linkedin.venice.controller.logcompaction.CompactionManager;
import com.linkedin.venice.controller.multitaskscheduler.MultiTaskSchedulerService;
import com.linkedin.venice.controller.multitaskscheduler.StoreMigrationManager;
import com.linkedin.venice.controller.repush.RepushJobRequest;
import com.linkedin.venice.controller.stats.DisabledPartitionStats;
import com.linkedin.venice.controller.stats.LogCompactionStats;
import com.linkedin.venice.controller.stats.VeniceAdminStats;
import com.linkedin.venice.controllerapi.AdminOperationProtocolVersionControllerResponse;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.ControllerTransport;
import com.linkedin.venice.controllerapi.RepushJobResponse;
import com.linkedin.venice.exceptions.ErrorType;
import com.linkedin.venice.exceptions.MetaSystemStoreDisabledException;
import com.linkedin.venice.exceptions.StoreDisabledException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceNoStoreException;
import com.linkedin.venice.helix.HelixCustomizedViewOfflinePushRepository;
import com.linkedin.venice.helix.HelixExternalViewRepository;
import com.linkedin.venice.helix.HelixStoreGraveyard;
import com.linkedin.venice.helix.SafeHelixDataAccessor;
import com.linkedin.venice.helix.SafeHelixManager;
import com.linkedin.venice.helix.ZkStoreConfigAccessor;
import com.linkedin.venice.ingestion.control.RealTimeTopicSwitcher;
import com.linkedin.venice.meta.HybridStoreConfig;
import com.linkedin.venice.meta.Instance;
import com.linkedin.venice.meta.MaterializedViewParameters;
import com.linkedin.venice.meta.PartitionAssignment;
import com.linkedin.venice.meta.ReadWriteStoreRepository;
import com.linkedin.venice.meta.StorageMode;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.StoreGraveyard;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.Version.PushType;
import com.linkedin.venice.meta.VersionImpl;
import com.linkedin.venice.meta.VersionStatus;
import com.linkedin.venice.meta.VersionStorageModeUpdateReason;
import com.linkedin.venice.meta.ViewConfig;
import com.linkedin.venice.meta.ViewConfigImpl;
import com.linkedin.venice.partitioner.DefaultVenicePartitioner;
import com.linkedin.venice.protocols.controller.PubSubPositionGrpcWireFormat;
import com.linkedin.venice.pubsub.PubSubTopicRepository;
import com.linkedin.venice.pubsub.api.PubSubPosition;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.api.exceptions.PubSubTopicDoesNotExistException;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.pubsub.mock.InMemoryPubSubPosition;
import com.linkedin.venice.pushmonitor.ExecutionStatus;
import com.linkedin.venice.pushmonitor.PushMonitorDelegator;
import com.linkedin.venice.pushstatushelper.PushStatusStoreWriter;
import com.linkedin.venice.stats.dimensions.StoreRepushTriggerSource;
import com.linkedin.venice.stats.dimensions.VeniceResponseStatusCategory;
import com.linkedin.venice.system.store.MetaStoreReader;
import com.linkedin.venice.system.store.MetaStoreWriter;
import com.linkedin.venice.utils.DataProviderUtils;
import com.linkedin.venice.utils.HelixUtils;
import com.linkedin.venice.utils.RegionUtils;
import com.linkedin.venice.utils.TestUtils;
import com.linkedin.venice.utils.Time;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.VeniceProperties;
import com.linkedin.venice.utils.locks.AutoCloseableLock;
import com.linkedin.venice.utils.locks.ClusterLockManager;
import com.linkedin.venice.views.MaterializedView;
import com.linkedin.venice.views.ViewUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.helix.PropertyKey;
import org.apache.helix.constants.InstanceConstants;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.InstanceConfig;
import org.apache.http.HttpStatus;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.TestException;
import org.testng.annotations.Test;


/**
 * Unit tests for {@link VeniceHelixAdmin}.
 */
public class TestVeniceHelixAdmin {
  private static final PubSubTopicRepository PUB_SUB_TOPIC_REPOSITORY = new PubSubTopicRepository();

  private static final String clusterName = "test-cluster";
  private static final String storeName = "test-store";

  @Test
  public void testGetClusterProvisionedVeniceUnitsExcludesAllSystemStores() {
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class);
    ReadWriteStoreRepository repository = mock(ReadWriteStoreRepository.class);
    doReturn(resources).when(admin).getHelixVeniceClusterResources(clusterName);
    doReturn(repository).when(resources).getStoreMetadataRepository();
    doCallRealMethod().when(admin).getAllStores(clusterName);
    doCallRealMethod().when(admin).getClusterProvisionedVeniceUnits(clusterName);

    Store firstStore = TestUtils.createTestStore("first", "owner", 0);
    firstStore.setVeniceUnits(Integer.MAX_VALUE);
    Store secondStore = TestUtils.createTestStore("second", "owner", 0);
    secondStore.setVeniceUnits(10);
    Store unsetStore = TestUtils.createTestStore("unset", "owner", 0);
    List<Store> stores = new ArrayList<>(Arrays.asList(firstStore, secondStore, unsetStore));
    for (String systemStoreName: Arrays.asList(
        VeniceSystemStoreType.META_STORE.getSystemStoreName("first"),
        VeniceSystemStoreType.DAVINCI_PUSH_STATUS_STORE.getSystemStoreName("first"),
        VeniceSystemStoreUtils.getParticipantStoreNameForCluster(clusterName),
        Store.SYSTEM_STORE_NAME_PREFIX + "other_system_store")) {
      Store systemStore = TestUtils.createTestStore(systemStoreName, "owner", 0);
      systemStore.setVeniceUnits(Integer.MAX_VALUE);
      stores.add(systemStore);
    }
    doReturn(stores).when(repository).getAllStores();

    assertEquals(admin.getClusterProvisionedVeniceUnits(clusterName), (long) Integer.MAX_VALUE + 10);
    doReturn(Collections.singletonList(unsetStore)).when(repository).getAllStores();
    assertEquals(admin.getClusterProvisionedVeniceUnits(clusterName), 0L);
    doReturn(Collections.emptyList()).when(repository).getAllStores();
    assertEquals(admin.getClusterProvisionedVeniceUnits(clusterName), 0L);
  }

  @Test
  public void testGetLiveStorageNodeCountExcludesDisconnectedAndDisabledNodes() {
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class);
    HelixExternalViewRepository routingDataRepository = mock(HelixExternalViewRepository.class);
    SafeHelixManager manager = mock(SafeHelixManager.class);
    SafeHelixDataAccessor accessor = mock(SafeHelixDataAccessor.class);
    PropertyKey.Builder keyBuilder = new PropertyKey.Builder(clusterName);
    doReturn(resources).when(admin).getHelixVeniceClusterResources(clusterName);
    doReturn(routingDataRepository).when(resources).getRoutingDataRepository();
    doReturn(manager).when(resources).getHelixManager();
    doReturn(accessor).when(manager).getHelixDataAccessor();
    doReturn("dc-0").when(admin).getRegionName();
    doCallRealMethod().when(admin).getLiveStorageNodeCount(clusterName);

    InstanceConfig enabled = new InstanceConfig("enabled");
    InstanceConfig secondEnabled = new InstanceConfig("second-enabled");
    InstanceConfig disconnected = new InstanceConfig("disconnected");
    InstanceConfig disabled = new InstanceConfig("disabled");
    disabled.setInstanceOperation(InstanceConstants.InstanceOperation.DISABLE);
    InstanceConfig legacyDisabled = new InstanceConfig("legacy-disabled");
    legacyDisabled.getRecord().setBooleanField("HELIX_ENABLED", false);
    ClusterConfig config = new ClusterConfig(clusterName);
    doReturn(config).when(accessor).getProperty(keyBuilder.clusterConfig());
    doReturn(Arrays.asList(enabled, secondEnabled, disconnected, disabled, legacyDisabled)).when(accessor)
        .getChildValues(keyBuilder.instanceConfigs());
    for (String instance: Arrays.asList("enabled", "second-enabled", "disabled", "legacy-disabled", "unregistered")) {
      doReturn(true).when(routingDataRepository).isLiveInstance(instance);
    }

    assertEquals(admin.getLiveStorageNodeCount(clusterName), Collections.singletonMap("dc-0", 2));
    enabled.setInstanceOperation(InstanceConstants.InstanceOperation.DISABLE);
    secondEnabled.setInstanceOperation(InstanceConstants.InstanceOperation.DISABLE);
    assertEquals(admin.getLiveStorageNodeCount(clusterName), Collections.singletonMap("dc-0", 0));
    enabled.setInstanceOperation(InstanceConstants.InstanceOperation.ENABLE);
    secondEnabled.setInstanceOperation(InstanceConstants.InstanceOperation.ENABLE);
    doReturn(false).when(routingDataRepository).isLiveInstance(anyString());
    assertEquals(admin.getLiveStorageNodeCount(clusterName), Collections.singletonMap("dc-0", 0));
    verify(accessor, never()).getChildValuesMap(keyBuilder.liveInstances());
    doThrow(new VeniceException("Cannot read instance configs")).when(accessor)
        .getChildValues(keyBuilder.instanceConfigs());
    assertThrows(VeniceException.class, () -> admin.getLiveStorageNodeCount(clusterName));
    doReturn(null).when(accessor).getProperty(keyBuilder.clusterConfig());
    assertThrows(VeniceException.class, () -> admin.getLiveStorageNodeCount(clusterName));
  }

  @Test
  public void testClusterCapacityQueriesRequireLeadership() {
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    doCallRealMethod().when(admin).checkControllerLeadershipFor(clusterName);
    doCallRealMethod().when(admin).getAllStores(clusterName);
    doCallRealMethod().when(admin).getClusterProvisionedVeniceUnits(clusterName);
    doCallRealMethod().when(admin).getLiveStorageNodeCount(clusterName);

    assertThrows(VeniceException.class, () -> admin.getClusterProvisionedVeniceUnits(clusterName));
    assertThrows(VeniceException.class, () -> admin.getLiveStorageNodeCount(clusterName));
    verify(admin, never()).getHelixVeniceClusterResources(anyString());
  }

  @Test
  public void testValidatePubSubEncryptionKeyUrnForVersionCreation() {
    Store testStore = TestUtils.createTestStore(storeName, "owner", System.currentTimeMillis());
    testStore.setEncryptionEnabled(true);

    VeniceException exception = expectThrows(
        VeniceException.class,
        () -> VeniceHelixAdmin
            .validatePubSubEncryptionKeyUrnForVersionCreation(clusterName, testStore, PushType.BATCH));
    assertTrue(exception.getMessage().contains("set pubSubEncryptionKeyUrn through update-store"));

    testStore.setPubSubEncryptionKeyUrn("keyUrn:abc");
    VeniceHelixAdmin.validatePubSubEncryptionKeyUrnForVersionCreation(clusterName, testStore, PushType.BATCH);

    testStore.setPubSubEncryptionKeyUrn("");
    VeniceHelixAdmin.validatePubSubEncryptionKeyUrnForVersionCreation(clusterName, testStore, PushType.INCREMENTAL);
  }

  @Test
  public void testAddVersionOnlyValidatesEncryptionKeyUrnAfterIdempotencyCheck() {
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class);
    ReadWriteStoreRepository repository = mock(ReadWriteStoreRepository.class);
    Store testStore = TestUtils.createTestStore(storeName, "owner", System.currentTimeMillis());
    testStore.setEncryptionEnabled(true);

    doReturn(resources).when(admin).getHelixVeniceClusterResources(clusterName);
    doReturn(repository).when(resources).getStoreMetadataRepository();
    doReturn(testStore).when(repository).getStore(storeName);
    doCallRealMethod().when(admin)
        .addVersionOnly(
            anyString(),
            anyString(),
            anyString(),
            anyInt(),
            anyInt(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            anyInt(),
            anyInt());
    Supplier<Version> addVersion = () -> admin.addVersionOnly(
        clusterName,
        storeName,
        "push-id",
        1,
        1,
        PushType.BATCH,
        "remote-kafka-bootstrap-server",
        -1,
        -1,
        -1,
        Version.DEFAULT_RT_VERSION_NUMBER);

    expectThrows(VeniceException.class, addVersion::get);

    testStore.addVersion(new VersionImpl(storeName, 1, "push-id"));
    addVersion.get();
    verify(repository, never()).updateStore(testStore);
  }

  @Test
  public void testVersionCreationFailureKeepsErrorTypeOfCause() {
    String errorMessage = "Failed to add version: 1 to store: " + storeName + " in cluster: " + clusterName;
    VeniceException storeDisabled = VeniceHelixAdmin
        .versionCreationFailure(errorMessage, new StoreDisabledException(storeName, "increase", 1), false);
    assertEquals(storeDisabled.getErrorType(), ErrorType.STORE_DISABLED);
    assertEquals(storeDisabled.getHttpStatusCode(), HttpStatus.SC_FORBIDDEN);

    VeniceException storeDisabledAndCleanupFailed =
        VeniceHelixAdmin.versionCreationFailure(errorMessage, new StoreDisabledException(storeName, "add", 1), true);
    assertEquals(storeDisabledAndCleanupFailed.getErrorType(), ErrorType.GENERAL_ERROR);
    assertEquals(storeDisabledAndCleanupFailed.getHttpStatusCode(), HttpStatus.SC_INTERNAL_SERVER_ERROR);

    VeniceException topicTimeout = VeniceHelixAdmin
        .versionCreationFailure(errorMessage, new VeniceException("Timeout while creating topic: " + storeName), false);
    assertEquals(topicTimeout.getErrorType(), ErrorType.GENERAL_ERROR);
    assertEquals(topicTimeout.getHttpStatusCode(), HttpStatus.SC_INTERNAL_SERVER_ERROR);

    VeniceException unexpected =
        VeniceHelixAdmin.versionCreationFailure(errorMessage, new IllegalStateException(), false);
    assertEquals(unexpected.getHttpStatusCode(), HttpStatus.SC_INTERNAL_SERVER_ERROR);
  }

  @Test
  public void testDropResources() {
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    List<String> nodes = new ArrayList<>();
    String storeName = "abc";
    String instance = "node_1";
    String kafkaTopic = Version.composeKafkaTopic(storeName, 1);
    nodes.add(instance);
    Map<String, List<String>> listMap = new HashMap<>();
    List<String> partitions = new ArrayList<>(3);
    for (int partitionId = 0; partitionId < 3; partitionId++) {
      partitions.add(HelixUtils.getPartitionName(kafkaTopic, partitionId));
    }
    listMap.put(kafkaTopic, partitions);
    HelixAdminClient adminClient = mock(HelixAdminClient.class);
    HelixVeniceClusterResources veniceClusterResources = mock(HelixVeniceClusterResources.class);
    HelixExternalViewRepository repository = mock(HelixExternalViewRepository.class);
    PartitionAssignment partitionAssignment = mock(PartitionAssignment.class);
    doReturn(adminClient).when(veniceHelixAdmin).getHelixAdminClient();
    doReturn(listMap).when(adminClient).getDisabledPartitionsMap(clusterName, instance);
    doReturn(3).when(partitionAssignment).getExpectedNumberOfPartitions();
    doReturn(veniceClusterResources).when(veniceHelixAdmin).getHelixVeniceClusterResources(anyString());
    doReturn(repository).when(veniceClusterResources).getRoutingDataRepository();
    doReturn(nodes).when(veniceHelixAdmin).getStorageNodes(anyString());
    doReturn(partitionAssignment).when(repository).getPartitionAssignments(anyString());
    doReturn(mock(DisabledPartitionStats.class)).when(veniceHelixAdmin).getDisabledPartitionStats(anyString());
    doCallRealMethod().when(veniceHelixAdmin).deleteHelixResource(anyString(), anyString());

    veniceHelixAdmin.deleteHelixResource(clusterName, kafkaTopic);
    verify(veniceHelixAdmin, times(1)).enableDisabledPartition(clusterName, kafkaTopic, false);
  }

  @Test
  public void testGetStorageModePerRegionReturnsLocalRegion() {
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    String localStoreName = "store_per_region_storage_mode";
    Store store = TestUtils.createTestStore(localStoreName, "owner", System.currentTimeMillis());
    store.setStorageMode(StorageMode.DUAL_WRITE);
    doReturn(store).when(veniceHelixAdmin).getStore(clusterName, localStoreName);
    doReturn("dc-0").when(veniceHelixAdmin).getRegionName();
    doCallRealMethod().when(veniceHelixAdmin).getStorageModePerRegion(clusterName, localStoreName);

    Map<String, StorageMode> result = veniceHelixAdmin.getStorageModePerRegion(clusterName, localStoreName);
    assertEquals(result.size(), 1);
    assertEquals(result.get("dc-0"), StorageMode.DUAL_WRITE);
  }

  @Test
  public void testGetStorageModePerRegionThrowsWhenStoreMissing() {
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    String missingStoreName = "missing_store_per_region_storage_mode";
    doReturn(null).when(veniceHelixAdmin).getStore(clusterName, missingStoreName);
    doCallRealMethod().when(veniceHelixAdmin).getStorageModePerRegion(clusterName, missingStoreName);

    assertThrows(
        VeniceNoStoreException.class,
        () -> veniceHelixAdmin.getStorageModePerRegion(clusterName, missingStoreName));
  }

  /**
   * Wire a mocked admin so the real storage-mode update runs against {@code store} in region {@code regionName},
   * with the metric hook left mocked so tests can assert on it.
   */
  private static VeniceHelixAdmin mockAdminForVersionStorageModeUpdate(
      String clusterName,
      Store store,
      String regionName) {
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doReturn(regionName).when(veniceHelixAdmin).getRegionName();
    doAnswer(invocation -> {
      VeniceHelixAdmin.StoreMetadataOperation operation = invocation.getArgument(2);
      operation.update(store, null);
      return null;
    }).when(veniceHelixAdmin).storeMetadataUpdate(eq(clusterName), eq(store.getName()), any());
    doCallRealMethod().when(veniceHelixAdmin)
        .updateStoreVersionStorageMode(anyString(), anyString(), anyInt(), any(), any(), any());
    doCallRealMethod().when(veniceHelixAdmin)
        .updateStoreVersionStorageMode(anyString(), anyString(), anyInt(), any(), any());
    return veniceHelixAdmin;
  }

  private static Store dualWriteStoreWithVersion(String storeName) {
    Store store = TestUtils.createTestStore(storeName, "owner", System.currentTimeMillis());
    store.setStorageMode(StorageMode.DUAL_WRITE);
    VersionImpl version = new VersionImpl(storeName, 1, "test-push");
    version.setStorageMode(StorageMode.DUAL_WRITE);
    store.addVersion(version);
    return store;
  }

  @Test
  public void testUpdateStoreVersionStorageModeMutatesOnlyTheVersion() {
    String storeName = "store_version_storage_mode_update";
    Store store = dualWriteStoreWithVersion(storeName);
    VeniceHelixAdmin veniceHelixAdmin = mockAdminForVersionStorageModeUpdate(clusterName, store, "dc-0");

    veniceHelixAdmin.updateStoreVersionStorageMode(
        clusterName,
        storeName,
        1,
        StorageMode.INTERNAL,
        "dc-0",
        VersionStorageModeUpdateReason.EXTERNAL_WRITE_FAILURE);

    assertEquals(store.getStorageMode(), StorageMode.DUAL_WRITE);
    assertEquals(store.getVersion(1).getStorageMode(), StorageMode.INTERNAL);
  }

  @Test
  public void testUpdateStoreVersionStorageModeSkipsWhenRegionFilterDoesNotMatch() {
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doReturn("dc-0").when(veniceHelixAdmin).getRegionName();
    doCallRealMethod().when(veniceHelixAdmin)
        .updateStoreVersionStorageMode(anyString(), anyString(), anyInt(), any(), any(), any());

    veniceHelixAdmin.updateStoreVersionStorageMode(
        clusterName,
        "store",
        1,
        StorageMode.INTERNAL,
        "dc-1",
        VersionStorageModeUpdateReason.EXTERNAL_WRITE_FAILURE);

    verify(veniceHelixAdmin, never()).storeMetadataUpdate(anyString(), anyString(), any());
    // A region the push never touched must not contribute to the fail-open alert.
    verify(veniceHelixAdmin, never()).recordExternalStorageWriteFailure(anyString(), anyString(), anyString());
  }

  /**
   * The affected region is the one whose controller applies the downgrade, so the metric must carry that
   * controller's own region rather than anything derived from the original request.
   */
  @Test
  public void testUpdateStoreVersionStorageModeRecordsExternalWriteFailureForMatchingRegion() {
    String storeName = "store_version_storage_mode_external_write_failure";
    Store store = dualWriteStoreWithVersion(storeName);
    VeniceHelixAdmin veniceHelixAdmin = mockAdminForVersionStorageModeUpdate(clusterName, store, "dc-1");

    veniceHelixAdmin.updateStoreVersionStorageMode(
        clusterName,
        storeName,
        1,
        StorageMode.INTERNAL,
        "dc-0,dc-1",
        VersionStorageModeUpdateReason.EXTERNAL_WRITE_FAILURE);

    assertEquals(store.getVersion(1).getStorageMode(), StorageMode.INTERNAL);
    verify(veniceHelixAdmin).recordExternalStorageWriteFailure(clusterName, storeName, "dc-1");
  }

  @Test
  public void testUpdateStoreVersionStorageModeDoesNotRecordForUnrelatedReason() {
    String storeName = "store_version_storage_mode_manual_downgrade";
    Store store = dualWriteStoreWithVersion(storeName);
    VeniceHelixAdmin veniceHelixAdmin = mockAdminForVersionStorageModeUpdate(clusterName, store, "dc-0");

    veniceHelixAdmin.updateStoreVersionStorageMode(
        clusterName,
        storeName,
        1,
        StorageMode.INTERNAL,
        "dc-0",
        VersionStorageModeUpdateReason.UNSPECIFIED);

    assertEquals(store.getVersion(1).getStorageMode(), StorageMode.INTERNAL);
    // A manual or operational downgrade is not an external write failure and must not page anyone.
    verify(veniceHelixAdmin, never()).recordExternalStorageWriteFailure(anyString(), anyString(), anyString());
  }

  /** Callers still on the overload without a reason must behave exactly as they did before. */
  @Test
  public void testUpdateStoreVersionStorageModeWithoutReasonDoesNotRecord() {
    String storeName = "store_version_storage_mode_no_reason";
    Store store = dualWriteStoreWithVersion(storeName);
    VeniceHelixAdmin veniceHelixAdmin = mockAdminForVersionStorageModeUpdate(clusterName, store, "dc-0");

    veniceHelixAdmin.updateStoreVersionStorageMode(clusterName, storeName, 1, StorageMode.INTERNAL, "dc-0");

    assertEquals(store.getVersion(1).getStorageMode(), StorageMode.INTERNAL);
    verify(veniceHelixAdmin, never()).recordExternalStorageWriteFailure(anyString(), anyString(), anyString());
  }

  /**
   * The push job retries the fail-open request, so the same downgrade can arrive several times. Only the
   * transition itself counts: a repeat finds the version already INTERNAL and must not inflate the alert.
   */
  @Test
  public void testUpdateStoreVersionStorageModeDoesNotDoubleCountIdempotentRetry() {
    String storeName = "store_version_storage_mode_idempotent_retry";
    Store store = dualWriteStoreWithVersion(storeName);
    VeniceHelixAdmin veniceHelixAdmin = mockAdminForVersionStorageModeUpdate(clusterName, store, "dc-0");

    for (int attempt = 0; attempt < 3; attempt++) {
      veniceHelixAdmin.updateStoreVersionStorageMode(
          clusterName,
          storeName,
          1,
          StorageMode.INTERNAL,
          "dc-0",
          VersionStorageModeUpdateReason.EXTERNAL_WRITE_FAILURE);
    }

    assertEquals(store.getVersion(1).getStorageMode(), StorageMode.INTERNAL);
    verify(veniceHelixAdmin, times(1)).recordExternalStorageWriteFailure(clusterName, storeName, "dc-0");
  }

  /** Failing open is a downgrade to INTERNAL; re-enabling dual write is not a failure. */
  @Test
  public void testUpdateStoreVersionStorageModeDoesNotRecordOnUpgradeToDualWrite() {
    String storeName = "store_version_storage_mode_upgrade";
    Store store = TestUtils.createTestStore(storeName, "owner", System.currentTimeMillis());
    VersionImpl version = new VersionImpl(storeName, 1, "test-push");
    version.setStorageMode(StorageMode.INTERNAL);
    store.addVersion(version);
    VeniceHelixAdmin veniceHelixAdmin = mockAdminForVersionStorageModeUpdate(clusterName, store, "dc-0");

    veniceHelixAdmin.updateStoreVersionStorageMode(
        clusterName,
        storeName,
        1,
        StorageMode.DUAL_WRITE,
        "dc-0",
        VersionStorageModeUpdateReason.EXTERNAL_WRITE_FAILURE);

    assertEquals(store.getVersion(1).getStorageMode(), StorageMode.DUAL_WRITE);
    verify(veniceHelixAdmin, never()).recordExternalStorageWriteFailure(anyString(), anyString(), anyString());
  }

  /**
   * This test verify that in function {@link VeniceHelixAdmin#setUpMetaStoreAndMayProduceSnapshot},
   * meta store RT topic creation has to happen before any writings to meta store's rt topic.
   * As of today, topic creation and checks to make sure that RT exists are handled in function
   * {@link VeniceHelixAdmin#ensureRealTimeTopicExistsForUserSystemStores}. On the other hand, as {@link VeniceHelixAdmin#storeMetadataUpdate}
   * writes to the same RT topic, it should happen after the above function. The following test enforces
   * such order at the statement level.
   *
   * Notice that if function semantics change over time, as long as the above invariant can be obtained,
   * it is okay to relax on the ordering enforcement or delete the unit test if necessary.
   */
  @Test
  public void enforceRealTimeTopicCreationBeforeWritingToMetaSystemStore() {
    MetaStoreFixture fixture = new MetaStoreFixture();
    VeniceHelixAdmin veniceHelixAdmin = fixture.admin;
    InOrder inorder = inOrder(veniceHelixAdmin);
    veniceHelixAdmin.setUpMetaStoreAndMayProduceSnapshot(clusterName, storeName);

    // Enforce that ensureRealTimeTopicExistsForUserSystemStores happens before storeMetadataUpdate. See the above
    // comments for the reasons.
    inorder.verify(veniceHelixAdmin).ensureRealTimeTopicExistsForUserSystemStores(anyString(), anyString());
    inorder.verify(veniceHelixAdmin).storeMetadataUpdate(anyString(), anyString(), any());
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class, timeOut = 30_000)
  public void testMetaStoreDisableSerializesWithSnapshot(boolean materializationWins) throws Exception {
    MetaStoreFixture fixture = new MetaStoreFixture();
    ExecutorService workers = Executors.newFixedThreadPool(2);
    CountDownLatch release = new CountDownLatch(1);
    try {
      if (materializationWins) {
        CountDownLatch creatingTopic = new CountDownLatch(1);
        fixture.pauseTopicCreation(creatingTopic, release);
        Future<?> materialize =
            workers.submit(() -> fixture.admin.setUpMetaStoreAndMayProduceSnapshot(clusterName, storeName));
        assertTrue(creatingTopic.await(10, TimeUnit.SECONDS));
        CountDownLatch disabling = new CountDownLatch(1);
        Future<?> disable = workers.submit(() -> {
          disabling.countDown();
          fixture.admin.disableMetaSystemStore(clusterName, storeName);
        });
        assertTrue(disabling.await(10, TimeUnit.SECONDS));
        release.countDown();
        materialize.get(10, TimeUnit.SECONDS);
        disable.get(10, TimeUnit.SECONDS);
        assertEquals(fixture.topicCreations.get(), 1);
        assertEquals(fixture.snapshots.get(), 1);
      } else {
        CountDownLatch selected = new CountDownLatch(1);
        Future<?> materialize;
        try (AutoCloseableLock ignored = fixture.locks.createStoreWriteLock(storeName)) {
          materialize = workers.submit(() -> {
            selected.countDown();
            expectThrows(
                MetaSystemStoreDisabledException.class,
                () -> fixture.admin.setUpMetaStoreAndMayProduceSnapshot(clusterName, storeName));
          });
          assertTrue(selected.await(10, TimeUnit.SECONDS));
          fixture.admin.disableMetaSystemStore(clusterName, storeName);
        }
        materialize.get(10, TimeUnit.SECONDS);
        assertEquals(fixture.topicCreations.get(), 0);
        assertEquals(fixture.snapshots.get(), 0);
      }

      assertTrue(fixture.store.isStoreMetaSystemStoreExplicitlyDisabled());
      assertEquals(fixture.store.isStoreMetaSystemStoreEnabled(), false);
      fixture.topicExists.set(false); // Separate operator cleanup after disable has acquired the mutation lock.
      expectThrows(
          MetaSystemStoreDisabledException.class,
          () -> fixture.admin.setUpMetaStoreAndMayProduceSnapshot(clusterName, storeName));
      assertEquals(fixture.topicExists.get(), false);
      assertEquals(fixture.topicCreations.get(), materializationWins ? 1 : 0);
      assertEquals(fixture.snapshots.get(), materializationWins ? 1 : 0);
    } finally {
      release.countDown();
      workers.shutdownNow();
      assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testExplicitMetaStoreDisableRejectsDirectResourceMutationsBeforeAllocation() {
    MetaStoreFixture fixture = new MetaStoreFixture();
    fixture.admin.disableMetaSystemStore(clusterName, storeName);
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName);
    Version version = new VersionImpl(metaName, 1, "direct-metadata-push");
    doCallRealMethod().when(fixture.admin).createSpecificVersionTopic(clusterName, metaName, version);
    doCallRealMethod().when(fixture.admin).createHelixResourceAndStartMonitoring(clusterName, metaName, version);
    doCallRealMethod().when(fixture.admin).addSpecificVersion(clusterName, metaName, version);
    doCallRealMethod().when(fixture.admin).writeEndOfPush(eq(clusterName), eq(metaName), eq(1), eq(true), any());
    for (Runnable mutation: Arrays.<Runnable>asList(
        () -> fixture.admin.setUpMetaStoreAndMayProduceSnapshot(clusterName, storeName),
        () -> fixture.admin.ensureRealTimeTopicExistsForUserSystemStores(clusterName, metaName),
        () -> fixture.admin.createSpecificVersionTopic(clusterName, metaName, version),
        () -> fixture.admin.createHelixResourceAndStartMonitoring(clusterName, metaName, version),
        () -> fixture.admin.addSpecificVersion(clusterName, metaName, version),
        () -> fixture.admin.writeEndOfPush(clusterName, metaName, 1, true, Collections.emptyMap()))) {
      assertEquals(
          expectThrows(MetaSystemStoreDisabledException.class, mutation::run).getErrorType(),
          ErrorType.STORE_DISABLED);
    }
    assertEquals(fixture.topicCreations.get(), 0);
    assertEquals(fixture.snapshots.get(), 0);
    assertTrue(fixture.store.getSystemStores().isEmpty());
    assertEquals(fixture.store.isStoreMetaSystemStoreEnabled(), false);
  }

  private static final class MetaStoreFixture {
    final VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    final ClusterLockManager locks = new ClusterLockManager(clusterName);
    final Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    final AtomicBoolean topicExists = new AtomicBoolean();
    final AtomicInteger topicCreations = new AtomicInteger();
    final AtomicInteger snapshots = new AtomicInteger();
    final TopicManager topics = mock(TopicManager.class);

    MetaStoreFixture() {
      HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class);
      ReadWriteStoreRepository repository = mock(ReadWriteStoreRepository.class);
      MetaStoreWriter writer = mock(MetaStoreWriter.class);
      String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName);
      Store metaStore = TestUtils.createTestStore(metaName, "owner", 1L);
      metaStore.setPartitionCount(1);
      doReturn(resources).when(admin).getHelixVeniceClusterResources(clusterName);
      doReturn(repository).when(resources).getStoreMetadataRepository();
      doReturn(mock(ZkStoreConfigAccessor.class)).when(resources).getStoreConfigAccessor();
      doReturn(locks).when(resources).getClusterLockManager();
      doReturn(Optional.of(writer)).when(resources).getMetaStoreWriter();
      doReturn(store).when(repository).getStore(storeName);
      doReturn(metaStore).when(admin).getStore(clusterName, metaName);
      doReturn(new PubSubTopicRepository()).when(admin).getPubSubTopicRepository();
      doReturn(topics).when(admin).getTopicManager();
      doReturn(mock(VeniceControllerClusterConfig.class)).when(admin).getControllerConfig(clusterName);
      doAnswer(invocation -> topicExists.get()).when(topics).containsTopic(any());
      pauseTopicCreation(null, null);
      doAnswer(invocation -> {
        assertTrue(!store.isStoreMetaSystemStoreExplicitlyDisabled());
        snapshots.incrementAndGet();
        return null;
      }).when(writer).writeStoreProperties(eq(clusterName), any());
      doCallRealMethod().when(admin).setUpMetaStoreAndMayProduceSnapshot(clusterName, storeName);
      doCallRealMethod().when(admin).ensureRealTimeTopicExistsForUserSystemStores(clusterName, metaName);
      doCallRealMethod().when(admin).checkMetaSystemStoreNotExplicitlyDisabled(clusterName, metaName);
      doCallRealMethod().when(admin).disableMetaSystemStore(clusterName, storeName);
      doCallRealMethod().when(admin).storeMetadataUpdate(eq(clusterName), eq(storeName), any());
    }

    void pauseTopicCreation(CountDownLatch entered, CountDownLatch release) {
      doAnswer(invocation -> {
        if (entered != null) {
          entered.countDown();
          assertTrue(release.await(10, TimeUnit.SECONDS));
        }
        topicCreations.incrementAndGet();
        topicExists.set(true);
        return null;
      }).when(topics).createTopic(any(), anyInt(), anyInt(), anyLong(), anyBoolean(), any(), anyBoolean());
    }
  }

  @org.testng.annotations.DataProvider(name = "metadataResumeStates")
  public Object[][] metadataResumeStates() {
    return new Object[][] { { false, false }, { false, true }, { true, false }, { true, true } };
  }

  @Test(dataProvider = "metadataResumeStates")
  public void testInterruptedMetadataRecoveryResumesResourcesWithoutAllocatingAnotherVersion(
      boolean monitorAlreadyExists,
      boolean recoveryPush) {
    MetaStoreFixture fixture = new MetaStoreFixture();
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName);
    Store metadata = fixture.admin.getStore(clusterName, metaName);
    String pushId = recoveryPush ? MetaStoreRecovery.PUSH_ID_PREFIX + "1" : "initial-bootstrap";
    metadata.addVersion(new VersionImpl(metaName, 1, pushId));
    AtomicBoolean versionTopic = new AtomicBoolean();
    AtomicBoolean helixResource = new AtomicBoolean();
    AtomicInteger versionTopicsCreated = new AtomicInteger();
    doAnswer(invocation -> {
      if (versionTopic.compareAndSet(false, true)) {
        versionTopicsCreated.incrementAndGet();
      }
      return null;
    }).when(fixture.admin).createSpecificVersionTopic(eq(clusterName), eq(metaName), any());
    HelixAdminClient helix = mock(HelixAdminClient.class);
    doReturn(helix).when(fixture.admin).getHelixAdminClient();
    doAnswer(invocation -> {
      helixResource.set(true);
      return null;
    }).when(helix).createVeniceStorageClusterResources(anyString(), anyString(), anyInt(), anyInt());
    HelixVeniceClusterResources resources = fixture.admin.getHelixVeniceClusterResources(clusterName);
    PushMonitorDelegator monitor = mock(PushMonitorDelegator.class);
    com.linkedin.venice.pushmonitor.ExecutionStatusWithDetails status =
        mock(com.linkedin.venice.pushmonitor.ExecutionStatusWithDetails.class);
    doReturn(monitorAlreadyExists ? ExecutionStatus.STARTED : ExecutionStatus.NOT_CREATED).when(status).getStatus();
    doReturn(status).when(monitor).getPushStatusAndDetails(anyString());
    doReturn(monitor).when(resources).getPushMonitor();
    doAnswer(invocation -> helixResource.get()).when(fixture.admin).containsHelixResource(eq(clusterName), anyString());
    doCallRealMethod().when(fixture.admin)
        .addVersionAndStartIngestion(
            anyString(),
            anyString(),
            anyString(),
            anyInt(),
            anyInt(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            anyInt(),
            anyBoolean(),
            any(),
            anyInt(),
            anyInt(),
            anyInt());
    Runnable retry = () -> fixture.admin.addVersionAndStartIngestion(
        clusterName,
        metaName,
        pushId,
        1,
        1,
        Version.PushType.BATCH,
        null,
        -1,
        -1,
        0,
        false,
        null,
        -1,
        Version.DEFAULT_RT_VERSION_NUMBER,
        -1);

    retry.run();
    retry.run();

    assertEquals(metadata.getLargestUsedVersionNumber(), 1);
    assertEquals(metadata.getVersions().size(), 1);
    assertEquals(versionTopicsCreated.get(), recoveryPush ? 1 : 0);
    assertEquals(fixture.topicExists.get(), recoveryPush);
    assertEquals(helixResource.get(), recoveryPush);
    assertEquals(fixture.snapshots.get() > 0, recoveryPush);
    verify(monitor, monitorAlreadyExists || !recoveryPush ? never() : times(1))
        .startMonitorOfflinePush(anyString(), anyInt(), anyInt(), any());
    fixture.admin.disableMetaSystemStore(clusterName, storeName);
    fixture.topicExists.set(false);
    versionTopic.set(false);
    helixResource.set(false);
    expectThrows(MetaSystemStoreDisabledException.class, retry::run);
    assertEquals(versionTopicsCreated.get(), recoveryPush ? 1 : 0);
    assertFalse(fixture.topicExists.get());
    assertFalse(helixResource.get());
    assertFalse(versionTopic.get());
  }

  @Test
  public void testCreateOrUpdateRealTimeTopics() {
    Store store = mock(Store.class, RETURNS_DEEP_STUBS);
    when(store.getName()).thenReturn(storeName);
    Version version = mock(Version.class);
    when(version.getStoreName()).thenReturn(storeName);

    // Case 1: Only one real-time topic is required
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doCallRealMethod().when(veniceHelixAdmin).createOrUpdateRealTimeTopics(eq(clusterName), eq(store), eq(version));
    when(veniceHelixAdmin.getPubSubTopicRepository()).thenReturn(PUB_SUB_TOPIC_REPOSITORY);
    doNothing().when(veniceHelixAdmin)
        .createOrUpdateRealTimeTopic(eq(clusterName), eq(store), eq(version), any(PubSubTopic.class));
    veniceHelixAdmin.createOrUpdateRealTimeTopics(clusterName, store, version);
    // verify and capture the arguments passed to createOrUpdateRealTimeTopic
    ArgumentCaptor<PubSubTopic> pubSubTopicArgumentCaptor = ArgumentCaptor.forClass(PubSubTopic.class);
    verify(veniceHelixAdmin, times(1))
        .createOrUpdateRealTimeTopic(eq(clusterName), eq(store), eq(version), pubSubTopicArgumentCaptor.capture());
    assertEquals(pubSubTopicArgumentCaptor.getValue().getName(), storeName + "_rt");

    // Case 2: Both regular and separate real-time topics are required
    when(version.isSeparateRealTimeTopicEnabled()).thenReturn(true);
    veniceHelixAdmin.createOrUpdateRealTimeTopics(clusterName, store, version);
    pubSubTopicArgumentCaptor = ArgumentCaptor.forClass(PubSubTopic.class);
    // verify and capture the arguments passed to createOrUpdateRealTimeTopic
    verify(veniceHelixAdmin, times(3))
        .createOrUpdateRealTimeTopic(eq(clusterName), eq(store), eq(version), pubSubTopicArgumentCaptor.capture());
    Set<PubSubTopic> pubSubTopics = new HashSet<>(pubSubTopicArgumentCaptor.getAllValues());
    PubSubTopic separateRealTimeTopic = PUB_SUB_TOPIC_REPOSITORY.getTopic(storeName + "_rt_sep");
    assertTrue(pubSubTopics.contains(separateRealTimeTopic));
  }

  @Test
  public void testCreateOrUpdateRealTimeTopic() {
    int partitionCount = 10;
    Store store = mock(Store.class, RETURNS_DEEP_STUBS);
    when(store.getName()).thenReturn(storeName);
    Version version = mock(Version.class);
    when(version.getStoreName()).thenReturn(storeName);
    when(version.getPartitionCount()).thenReturn(partitionCount);
    PubSubTopicRepository pubSubTopicRepository = new PubSubTopicRepository();
    PubSubTopic pubSubTopic = pubSubTopicRepository.getTopic(storeName + "_rt");
    TopicManager topicManager = mock(TopicManager.class);
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    when(veniceHelixAdmin.getTopicManager()).thenReturn(topicManager);

    // Case 1: Real-time topic already exists
    doCallRealMethod().when(veniceHelixAdmin)
        .createOrUpdateRealTimeTopic(eq(clusterName), eq(store), eq(version), any(PubSubTopic.class));
    when(veniceHelixAdmin.getPubSubTopicRepository()).thenReturn(pubSubTopicRepository);
    when(topicManager.containsTopic(pubSubTopic)).thenReturn(true);
    doNothing().when(veniceHelixAdmin)
        .validateAndUpdateTopic(eq(pubSubTopic), eq(store), eq(version), eq(partitionCount), eq(topicManager));
    veniceHelixAdmin.createOrUpdateRealTimeTopic(clusterName, store, version, pubSubTopic);
    verify(veniceHelixAdmin, times(1))
        .validateAndUpdateTopic(eq(pubSubTopic), eq(store), eq(version), eq(partitionCount), eq(topicManager));
    verify(topicManager, never()).createTopic(
        any(PubSubTopic.class),
        anyInt(),
        anyInt(),
        anyLong(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean(),
        anyBoolean(),
        any(Optional.class));

    // Case 2: Real-time topic does not exist
    VeniceControllerClusterConfig clusterConfig = mock(VeniceControllerClusterConfig.class);
    when(veniceHelixAdmin.getControllerConfig(clusterName)).thenReturn(clusterConfig);
    when(topicManager.containsTopic(pubSubTopic)).thenReturn(false);
    veniceHelixAdmin.createOrUpdateRealTimeTopic(clusterName, store, version, pubSubTopic);
    verify(topicManager, times(1)).createTopic(
        eq(pubSubTopic),
        eq(partitionCount),
        anyInt(),
        anyLong(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean(),
        anyBoolean(),
        any(Optional.class));

    // Case 3: Unclean leader election config is set to false
    reset(topicManager);
    when(clusterConfig.getUncleanLeaderElectionEnableRealTimeTopics()).thenReturn(Optional.of(false));
    when(topicManager.containsTopic(pubSubTopic)).thenReturn(false);
    veniceHelixAdmin.createOrUpdateRealTimeTopic(clusterName, store, version, pubSubTopic);
    verify(topicManager, times(1)).createTopic(
        eq(pubSubTopic),
        eq(partitionCount),
        anyInt(),
        anyLong(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean(),
        anyBoolean(),
        eq(Optional.of(false)));

    // Case 4: Unclean leader election config is set to true
    reset(topicManager);
    when(clusterConfig.getUncleanLeaderElectionEnableRealTimeTopics()).thenReturn(Optional.of(true));
    when(topicManager.containsTopic(pubSubTopic)).thenReturn(false);
    veniceHelixAdmin.createOrUpdateRealTimeTopic(clusterName, store, version, pubSubTopic);
    verify(topicManager, times(1)).createTopic(
        eq(pubSubTopic),
        eq(partitionCount),
        anyInt(),
        anyLong(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean(),
        anyBoolean(),
        eq(Optional.of(true)));

    // Case 5: Unclean leader election config is not set (empty)
    reset(topicManager);
    when(clusterConfig.getUncleanLeaderElectionEnableRealTimeTopics()).thenReturn(Optional.empty());
    when(topicManager.containsTopic(pubSubTopic)).thenReturn(false);
    veniceHelixAdmin.createOrUpdateRealTimeTopic(clusterName, store, version, pubSubTopic);
    verify(topicManager, times(1)).createTopic(
        eq(pubSubTopic),
        eq(partitionCount),
        anyInt(),
        anyLong(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean(),
        anyBoolean(),
        eq(Optional.empty()));
  }

  @Test
  public void testCreateBatchTopicsUsesStoreHybridStatusNotVersion() {
    // Regression (NG routing): createBatchTopics must resolve the alternative-backend decision from the store's hybrid
    // status, not from the freshly constructed Version (whose isHybrid() is not yet populated in the version-supplied
    // addVersion path). With only batch.user.store.vt enabled, a hybrid store's VT must STAY on the primary backend,
    // while a batch store's VT moves to the alternative backend.
    int partitionCount = 10;
    Properties props = TestVeniceControllerClusterConfig.getBaseSingleRegionProperties(false);
    props.put(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_USER_STORE_VT, "true");
    VeniceControllerClusterConfig clusterConfig = new VeniceControllerClusterConfig(new VeniceProperties(props));
    String configCluster = clusterConfig.getClusterName();

    TopicManager topicManager = mock(TopicManager.class);
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    when(veniceHelixAdmin.getPubSubTopicRepository()).thenReturn(PUB_SUB_TOPIC_REPOSITORY);
    doCallRealMethod().when(veniceHelixAdmin)
        .createBatchTopics(
            any(Version.class),
            any(PushType.class),
            eq(topicManager),
            anyInt(),
            eq(clusterConfig),
            anyBoolean());

    // Case 1: hybrid store, fresh version reports non-hybrid (mock default) -> HYBRID_USER_STORE_VT (disabled) ->
    // primary.
    Version hybridVersion = mock(Version.class);
    when(hybridVersion.getStoreName()).thenReturn(storeName);
    when(hybridVersion.kafkaTopicName()).thenReturn(storeName + "_v1");
    PubSubTopic hybridVt = PUB_SUB_TOPIC_REPOSITORY.getTopic(storeName + "_v1");
    Store hybridStore = mock(Store.class);
    when(hybridStore.isHybrid()).thenReturn(true);
    doReturn(hybridStore).when(veniceHelixAdmin).getStore(configCluster, storeName);

    veniceHelixAdmin
        .createBatchTopics(hybridVersion, PushType.BATCH, topicManager, partitionCount, clusterConfig, false);
    verify(topicManager).createTopic(
        eq(hybridVt),
        eq(partitionCount),
        anyInt(),
        anyBoolean(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean(),
        eq(false));

    // Case 2 (positive control): a non-hybrid store under the same config -> BATCH_USER_STORE_VT (enabled) ->
    // alternative.
    reset(topicManager);
    String batchStoreName = "batch-store";
    Version batchVersion = mock(Version.class);
    when(batchVersion.getStoreName()).thenReturn(batchStoreName);
    when(batchVersion.kafkaTopicName()).thenReturn(batchStoreName + "_v1");
    PubSubTopic batchVt = PUB_SUB_TOPIC_REPOSITORY.getTopic(batchStoreName + "_v1");
    Store batchStore = mock(Store.class);
    when(batchStore.isHybrid()).thenReturn(false);
    doReturn(batchStore).when(veniceHelixAdmin).getStore(configCluster, batchStoreName);

    veniceHelixAdmin
        .createBatchTopics(batchVersion, PushType.BATCH, topicManager, partitionCount, clusterConfig, false);
    verify(topicManager).createTopic(
        eq(batchVt),
        eq(partitionCount),
        anyInt(),
        anyBoolean(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean(),
        eq(true));
  }

  @Test
  public void testValidateAndUpdateTopic() {
    PubSubTopic realTimeTopic = PUB_SUB_TOPIC_REPOSITORY.getTopic("testStore_rt");
    Store store = mock(Store.class, RETURNS_DEEP_STUBS);
    when(store.getName()).thenReturn("testStore");
    Version version = mock(Version.class);
    int expectedNumOfPartitions = 10;
    TopicManager topicManager = mock(TopicManager.class);

    // Case 1: Actual partition count is not equal to expected partition count
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doCallRealMethod().when(veniceHelixAdmin)
        .validateAndUpdateTopic(
            any(PubSubTopic.class),
            any(Store.class),
            any(Version.class),
            anyInt(),
            any(TopicManager.class));
    when(version.getPartitionCount()).thenReturn(expectedNumOfPartitions);
    when(topicManager.getPartitionCount(realTimeTopic)).thenReturn(expectedNumOfPartitions - 1);
    Exception exception = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin
            .validateAndUpdateTopic(realTimeTopic, store, version, expectedNumOfPartitions, topicManager));
    assertTrue(exception.getMessage().contains("has different partition count"));

    // Case 2: Actual partition count is equal to expected partition count
    when(topicManager.getPartitionCount(realTimeTopic)).thenReturn(expectedNumOfPartitions);
    when(topicManager.updateTopicRetentionWithRetries(eq(realTimeTopic), anyLong())).thenReturn(true);
    veniceHelixAdmin.validateAndUpdateTopic(realTimeTopic, store, version, expectedNumOfPartitions, topicManager);
    verify(topicManager, times(1)).updateTopicRetentionWithRetries(eq(realTimeTopic), anyLong());
  }

  @Test
  public void testEnsureRealTimeTopicExistsForUserSystemStores() {
    String systemStoreName = VeniceSystemStoreType.DAVINCI_PUSH_STATUS_STORE.getSystemStoreName(storeName);
    int partitionCount = 10;
    Store userStore = mock(Store.class, RETURNS_DEEP_STUBS);
    when(userStore.getName()).thenReturn(storeName);
    Version version = mock(Version.class);
    when(version.getStoreName()).thenReturn(storeName);
    when(version.getPartitionCount()).thenReturn(partitionCount);
    when(userStore.getPartitionCount()).thenReturn(partitionCount);
    TopicManager topicManager = mock(TopicManager.class);
    PubSubTopicRepository pubSubTopicRepository = new PubSubTopicRepository();
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doReturn(topicManager).when(veniceHelixAdmin).getTopicManager();
    doReturn(pubSubTopicRepository).when(veniceHelixAdmin).getPubSubTopicRepository();

    // Case 1: Store does not exist
    doReturn(null).when(veniceHelixAdmin).getStore(clusterName, storeName);
    doNothing().when(veniceHelixAdmin).checkControllerLeadershipFor(clusterName);
    doCallRealMethod().when(veniceHelixAdmin).ensureRealTimeTopicExistsForUserSystemStores(anyString(), anyString());
    Exception notFoundException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.ensureRealTimeTopicExistsForUserSystemStores(clusterName, storeName));
    assertTrue(
        notFoundException.getMessage().contains("does not exist in"),
        "Actual message: " + notFoundException.getMessage());

    // Case 2: Store exists, but it's not user system store
    doReturn(userStore).when(veniceHelixAdmin).getStore(clusterName, storeName);
    Exception notUserSystemStoreException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.ensureRealTimeTopicExistsForUserSystemStores(clusterName, storeName));
    assertTrue(
        notUserSystemStoreException.getMessage().contains("is not a user system store"),
        "Actual message: " + notUserSystemStoreException.getMessage());

    // Case 3: Store exists, it's a user system store, but real-time topic already exists
    Store systemStore = mock(Store.class, RETURNS_DEEP_STUBS);
    doReturn(systemStoreName).when(systemStore).getName();
    doReturn(Collections.emptyList()).when(systemStore).getVersions();
    doReturn(systemStore).when(veniceHelixAdmin).getStore(clusterName, systemStoreName);
    doReturn(true).when(topicManager).containsTopic(any(PubSubTopic.class));
    veniceHelixAdmin.ensureRealTimeTopicExistsForUserSystemStores(clusterName, systemStoreName);
    verify(topicManager, times(1)).containsTopic(any(PubSubTopic.class));

    HelixVeniceClusterResources veniceClusterResources = mock(HelixVeniceClusterResources.class);
    doReturn(veniceClusterResources).when(veniceHelixAdmin).getHelixVeniceClusterResources(clusterName);
    ClusterLockManager clusterLockManager = mock(ClusterLockManager.class);
    when(veniceClusterResources.getClusterLockManager()).thenReturn(clusterLockManager);

    // Case 4: Store exists, it's a user system store, first check if real-time topic exists returns false but
    // later RT topic was created
    topicManager = mock(TopicManager.class);
    doReturn(topicManager).when(veniceHelixAdmin).getTopicManager();
    doReturn(false).doReturn(true).when(topicManager).containsTopic(any(PubSubTopic.class));
    veniceHelixAdmin.ensureRealTimeTopicExistsForUserSystemStores(clusterName, systemStoreName);
    verify(topicManager, times(2)).containsTopic(any(PubSubTopic.class));
    verify(topicManager, never()).createTopic(
        any(PubSubTopic.class),
        anyInt(),
        anyInt(),
        anyLong(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean());

    // Case 5: Store exists, it's a user system store, but real-time topic does not exist and there are no versions
    // and store partition count is zero. In this case, we want the RT topic partition count to use the default (1).
    VeniceControllerClusterConfig clusterConfig = mock(VeniceControllerClusterConfig.class);
    when(veniceHelixAdmin.getControllerConfig(clusterName)).thenReturn(clusterConfig);
    doReturn(0).when(systemStore).getPartitionCount();
    doReturn(false).when(topicManager).containsTopic(any(PubSubTopic.class));
    veniceHelixAdmin.ensureRealTimeTopicExistsForUserSystemStores(clusterName, systemStoreName); // should not throw
    ArgumentCaptor<Integer> partitionCountArgumentCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(topicManager, times(1)).createTopic(
        any(PubSubTopic.class),
        partitionCountArgumentCaptor.capture(),
        anyInt(),
        anyLong(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean());
    assertEquals(
        partitionCountArgumentCaptor.getValue().intValue(),
        VeniceSystemStoreUtils.DEFAULT_USER_SYSTEM_STORE_PARTITION_COUNT);

    // Case 6: Store exists, it's a user system store, but real-time topic does not exist and there are no versions
    // hence create a new real-time topic should use store's partition count
    reset(topicManager);
    doReturn(false).when(topicManager).containsTopic(any(PubSubTopic.class));
    doReturn(null).when(systemStore).getVersion(anyInt());
    doReturn(5).when(systemStore).getPartitionCount();
    veniceHelixAdmin.ensureRealTimeTopicExistsForUserSystemStores(clusterName, systemStoreName);
    verify(topicManager, times(1)).createTopic(
        any(PubSubTopic.class),
        partitionCountArgumentCaptor.capture(),
        anyInt(),
        anyLong(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean());
    assertEquals(partitionCountArgumentCaptor.getValue().intValue(), 5);

    // Case 7: Store exists, it's a user system store, but real-time topic does not exist and there are versions
    version = mock(Version.class);
    topicManager = mock(TopicManager.class);
    doReturn(topicManager).when(veniceHelixAdmin).getTopicManager();
    doReturn(false).when(topicManager).containsTopic(any(PubSubTopic.class));
    doReturn(version).when(systemStore).getVersion(anyInt());
    doReturn(10).when(version).getPartitionCount();
    veniceHelixAdmin.ensureRealTimeTopicExistsForUserSystemStores(clusterName, systemStoreName);
    partitionCountArgumentCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(topicManager, times(1)).createTopic(
        any(PubSubTopic.class),
        partitionCountArgumentCaptor.capture(),
        anyInt(),
        anyLong(),
        anyBoolean(),
        any(Optional.class),
        anyBoolean());
    assertEquals(partitionCountArgumentCaptor.getValue().intValue(), 10);
  }

  @Test
  public void testValidateStoreSetupForRTWrites() {
    String pushJobId = "pushJob123";
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    Store store = mock(Store.class, RETURNS_DEEP_STUBS);
    HelixVeniceClusterResources helixVeniceClusterResources = mock(HelixVeniceClusterResources.class);
    ReadWriteStoreRepository storeMetadataRepository = mock(ReadWriteStoreRepository.class);

    // Mock the method chain
    doReturn(helixVeniceClusterResources).when(veniceHelixAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(storeMetadataRepository).when(helixVeniceClusterResources).getStoreMetadataRepository();
    doReturn(store).when(storeMetadataRepository).getStore(storeName);

    doCallRealMethod().when(veniceHelixAdmin)
        .validateStoreSetupForRTWrites(anyString(), anyString(), anyString(), any(PushType.class));

    // Case 1: Store does not exist
    doReturn(null).when(storeMetadataRepository).getStore(storeName);
    Exception storeNotFoundException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.validateStoreSetupForRTWrites(clusterName, storeName, pushJobId, STREAM));
    assertTrue(
        storeNotFoundException.getMessage().contains("does not exist"),
        "Actual message: " + storeNotFoundException.getMessage());

    // Case 2: Store exists but is not hybrid
    doReturn(store).when(storeMetadataRepository).getStore(storeName);
    doReturn(false).when(store).isHybrid();
    Exception nonHybridStoreException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.validateStoreSetupForRTWrites(clusterName, storeName, pushJobId, STREAM));
    assertTrue(
        nonHybridStoreException.getMessage().contains("is not a hybrid store"),
        "Actual message: " + nonHybridStoreException.getMessage());

    // Case 3: Store is hybrid but pushType is INCREMENTAL and incremental push is not enabled
    doReturn(true).when(store).isHybrid();
    doReturn(false).when(store).isIncrementalPushEnabled();
    Exception incrementalPushNotEnabledException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.validateStoreSetupForRTWrites(clusterName, storeName, pushJobId, INCREMENTAL));
    assertTrue(
        incrementalPushNotEnabledException.getMessage().contains("is not an incremental push store"),
        "Actual message: " + incrementalPushNotEnabledException.getMessage());
    verify(store, times(1)).isIncrementalPushEnabled();

    // Case 4: Store is hybrid and pushType is INCREMENTAL with incremental push enabled
    doReturn(true).when(store).isIncrementalPushEnabled();
    veniceHelixAdmin.validateStoreSetupForRTWrites(clusterName, storeName, pushJobId, INCREMENTAL);
    verify(store, times(2)).isIncrementalPushEnabled();
  }

  @Test
  public void testValidateTopicPresenceAndState() {
    String pushJobId = "pushJob123";
    PubSubTopic topic = mock(PubSubTopic.class);
    int partitionCount = 10;
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);

    TopicManager topicManager = mock(TopicManager.class);
    HelixVeniceClusterResources helixVeniceClusterResources = mock(HelixVeniceClusterResources.class);
    VeniceAdminStats veniceAdminStats = mock(VeniceAdminStats.class);

    doReturn(topicManager).when(veniceHelixAdmin).getTopicManager();
    doReturn(helixVeniceClusterResources).when(veniceHelixAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(veniceAdminStats).when(helixVeniceClusterResources).getVeniceAdminStats();

    doCallRealMethod().when(veniceHelixAdmin)
        .validateTopicPresenceAndState(
            anyString(),
            anyString(),
            anyString(),
            any(PushType.class),
            any(PubSubTopic.class),
            anyInt());

    // Case 1: Topic exists, all partitions are online, and topic is not truncated
    when(topicManager.containsTopicAndAllPartitionsAreOnline(topic, partitionCount)).thenReturn(true);
    when(veniceHelixAdmin.isTopicTruncated(topic.getName())).thenReturn(false);
    veniceHelixAdmin
        .validateTopicPresenceAndState(clusterName, storeName, pushJobId, PushType.BATCH, topic, partitionCount);
    verify(topicManager, times(1)).containsTopicAndAllPartitionsAreOnline(topic, partitionCount);
    verify(veniceHelixAdmin, times(1)).isTopicTruncated(topic.getName());

    // Case 2: Topic does not exist or not all partitions are online
    doReturn(false).when(topicManager).containsTopicAndAllPartitionsAreOnline(topic, partitionCount);
    Exception topicAbsentException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin
            .validateTopicPresenceAndState(clusterName, storeName, pushJobId, PushType.BATCH, topic, partitionCount));
    assertTrue(
        topicAbsentException.getMessage().contains("is either absent or being truncated"),
        "Actual message: " + topicAbsentException.getMessage());
    verify(veniceAdminStats, times(1)).recordUnexpectedTopicAbsenceCount(PushType.BATCH);

    // Case 3: Topic exists, all partitions are online, but topic is truncated
    when(topicManager.containsTopicAndAllPartitionsAreOnline(topic, partitionCount)).thenReturn(true);
    when(veniceHelixAdmin.isTopicTruncated(topic.getName())).thenReturn(true);
    Exception topicTruncatedException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin
            .validateTopicPresenceAndState(clusterName, storeName, pushJobId, INCREMENTAL, topic, partitionCount));
    assertTrue(
        topicTruncatedException.getMessage().contains("is either absent or being truncated"),
        "Actual message: " + topicTruncatedException.getMessage());
    verify(veniceAdminStats, times(1)).recordUnexpectedTopicAbsenceCount(INCREMENTAL);

    // Case 4: Validate behavior with different PushType (e.g., INCREMENTAL)
    when(topicManager.containsTopicAndAllPartitionsAreOnline(topic, partitionCount)).thenReturn(true);
    when(veniceHelixAdmin.isTopicTruncated(topic.getName())).thenReturn(false);
    veniceHelixAdmin
        .validateTopicPresenceAndState(clusterName, storeName, pushJobId, INCREMENTAL, topic, partitionCount);
    verify(topicManager, times(4)).containsTopicAndAllPartitionsAreOnline(topic, partitionCount);
    verify(veniceHelixAdmin, times(3)).isTopicTruncated(topic.getName());
  }

  @Test
  public void testValidateTopicForIncrementalPush() {
    String pushJobId = "pushJob123";
    int partitionCount = 10;
    Store store = mock(Store.class);
    Version referenceHybridVersion = mock(Version.class, RETURNS_DEEP_STUBS);
    when(referenceHybridVersion.getStoreName()).thenReturn(storeName);
    when(referenceHybridVersion.getPartitionCount()).thenReturn(partitionCount);
    when(store.getName()).thenReturn(storeName);
    PubSubTopicRepository topicRepository = new PubSubTopicRepository();
    PubSubTopic rtTopic = topicRepository.getTopic(Utils.getRealTimeTopicName(referenceHybridVersion));
    PubSubTopic separateRtTopic = topicRepository.getTopic(Utils.getSeparateRealTimeTopicName(rtTopic.getName()));

    VeniceHelixAdmin veniceHelixAdmin0 = mock(VeniceHelixAdmin.class);
    doReturn(topicRepository).when(veniceHelixAdmin0).getPubSubTopicRepository();
    doCallRealMethod().when(veniceHelixAdmin0)
        .validateTopicForIncrementalPush(anyString(), any(Store.class), any(Version.class), anyString());
    doNothing().when(veniceHelixAdmin0)
        .validateTopicPresenceAndState(
            anyString(),
            anyString(),
            anyString(),
            any(PushType.class),
            any(PubSubTopic.class),
            anyInt());

    // Case 1: Separate real-time topic is enabled, and both topics are valid
    doReturn(true).when(referenceHybridVersion).isSeparateRealTimeTopicEnabled();

    veniceHelixAdmin0.validateTopicForIncrementalPush(clusterName, store, referenceHybridVersion, pushJobId);

    verify(veniceHelixAdmin0, times(1))
        .validateTopicPresenceAndState(clusterName, storeName, pushJobId, INCREMENTAL, separateRtTopic, partitionCount);
    verify(veniceHelixAdmin0, times(1))
        .validateTopicPresenceAndState(clusterName, storeName, pushJobId, INCREMENTAL, rtTopic, partitionCount);

    // Case 2: Separate real-time topic is disabled, only real-time topic is validated
    VeniceHelixAdmin veniceHelixAdmin1 = mock(VeniceHelixAdmin.class);
    doReturn(topicRepository).when(veniceHelixAdmin1).getPubSubTopicRepository();
    doCallRealMethod().when(veniceHelixAdmin1)
        .validateTopicForIncrementalPush(anyString(), any(Store.class), any(Version.class), anyString());
    doNothing().when(veniceHelixAdmin1)
        .validateTopicPresenceAndState(
            anyString(),
            anyString(),
            anyString(),
            any(PushType.class),
            any(PubSubTopic.class),
            anyInt());

    doReturn(false).when(referenceHybridVersion).isSeparateRealTimeTopicEnabled();
    veniceHelixAdmin1.validateTopicForIncrementalPush(clusterName, store, referenceHybridVersion, pushJobId);
    verify(veniceHelixAdmin1, never())
        .validateTopicPresenceAndState(clusterName, storeName, pushJobId, INCREMENTAL, separateRtTopic, partitionCount);
    verify(veniceHelixAdmin1, times(1))
        .validateTopicPresenceAndState(clusterName, storeName, pushJobId, INCREMENTAL, rtTopic, partitionCount);

    // Case 3: Exception is thrown during validation of separate real-time topic
    doReturn(true).when(referenceHybridVersion).isSeparateRealTimeTopicEnabled();
    doThrow(new VeniceException("Separate real-time topic validation failed")).when(veniceHelixAdmin1)
        .validateTopicPresenceAndState(
            anyString(),
            anyString(),
            anyString(),
            any(PushType.class),
            eq(separateRtTopic),
            anyInt());

    Exception separateRtTopicException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin1.validateTopicForIncrementalPush(clusterName, store, referenceHybridVersion, pushJobId));
    assertTrue(
        separateRtTopicException.getMessage().contains("Separate real-time topic validation failed"),
        "Actual message: " + separateRtTopicException.getMessage());

    // Case 4: Exception is thrown during validation of real-time topic
    doNothing().when(veniceHelixAdmin1)
        .validateTopicPresenceAndState(
            anyString(),
            anyString(),
            anyString(),
            any(PushType.class),
            eq(separateRtTopic),
            anyInt());
    doThrow(new VeniceException("Real-time topic validation failed")).when(veniceHelixAdmin1)
        .validateTopicPresenceAndState(
            anyString(),
            anyString(),
            anyString(),
            any(PushType.class),
            eq(rtTopic),
            anyInt());

    Exception rtTopicException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin1.validateTopicForIncrementalPush(clusterName, store, referenceHybridVersion, pushJobId));
    assertTrue(
        rtTopicException.getMessage().contains("Real-time topic validation failed"),
        "Actual message: " + rtTopicException.getMessage());
  }

  @Test
  public void testGetReferenceHybridVersionForRealTimeWrites() {
    String pushJobId = "pushJob123";
    Store store = mock(Store.class, RETURNS_DEEP_STUBS);
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);

    // Mock method calls
    doReturn(storeName).when(store).getName();
    doCallRealMethod().when(veniceHelixAdmin)
        .getReferenceHybridVersionForRealTimeWrites(anyString(), any(Store.class), anyString());

    // Case 1: Store has no versions
    doReturn(Collections.emptyList()).when(store).getVersions();
    Exception noVersionsException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.getReferenceHybridVersionForRealTimeWrites(clusterName, store, pushJobId));
    assertTrue(
        noVersionsException.getMessage().contains("is not initialized with a version yet."),
        "Actual message: " + noVersionsException.getMessage());

    // Case 2: Store has versions, but none are valid hybrid versions
    Version version1 = mock(Version.class);
    Version version2 = mock(Version.class);
    doReturn(Arrays.asList(version1, version2)).when(store).getVersions();
    doReturn(null).when(version1).getHybridStoreConfig();
    doReturn(null).when(version2).getHybridStoreConfig();

    Exception noValidHybridException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.getReferenceHybridVersionForRealTimeWrites(clusterName, store, pushJobId));
    assertTrue(
        noValidHybridException.getMessage().contains("No valid hybrid store version"),
        "Actual message: " + noValidHybridException.getMessage());

    // Case 3: Store has valid hybrid versions, selects the highest version number
    Version validVersion1 = mock(Version.class, RETURNS_DEEP_STUBS);
    Version validVersion2 = mock(Version.class, RETURNS_DEEP_STUBS);

    doReturn(10).when(validVersion1).getNumber();
    doReturn(20).when(validVersion2).getNumber();
    doReturn(VersionStatus.ONLINE).when(validVersion1).getStatus();
    doReturn(VersionStatus.ONLINE).when(validVersion2).getStatus();
    HybridStoreConfig hybridStoreConfig = mock(HybridStoreConfig.class);
    doReturn(hybridStoreConfig).when(validVersion1).getHybridStoreConfig();
    doReturn(hybridStoreConfig).when(validVersion2).getHybridStoreConfig();
    doReturn(Arrays.asList(validVersion1, validVersion2)).when(store).getVersions();

    Version referenceVersion =
        veniceHelixAdmin.getReferenceHybridVersionForRealTimeWrites(clusterName, store, pushJobId);
    assertEquals(
        referenceVersion,
        validVersion2,
        "Expected the version with the highest version number to be selected.");

    // Case 4: Store has valid hybrid versions, but they are ERROR or KILLED
    doReturn(VersionStatus.ERROR).when(validVersion1).getStatus();
    doReturn(VersionStatus.KILLED).when(validVersion2).getStatus();
    Exception invalidHybridVersionException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.getReferenceHybridVersionForRealTimeWrites(clusterName, store, pushJobId));
    assertTrue(
        invalidHybridVersionException.getMessage().contains("No valid hybrid store version"),
        "Actual message: " + invalidHybridVersionException.getMessage());
  }

  @Test
  public void testGetIncrementalPushVersion() {
    String pushJobId = "pushJob123";

    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class, RETURNS_DEEP_STUBS);
    ClusterLockManager lockManager = new ClusterLockManager(clusterName);
    Store store = mock(Store.class);
    Version hybridVersion = mock(Version.class);

    doReturn(resources).when(veniceHelixAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(lockManager).when(resources).getClusterLockManager();
    doReturn(hybridVersion).when(veniceHelixAdmin)
        .getReferenceHybridVersionForRealTimeWrites(clusterName, store, pushJobId);

    when(resources.getStoreMetadataRepository().getStore(storeName)).thenReturn(store);

    doCallRealMethod().when(veniceHelixAdmin).getIncrementalPushVersion(anyString(), anyString(), anyString());

    // Case 1: All validations pass, and the real-time topic is not required
    // (VersionLifecyclePolicy.isRealTimeTopicRequired returns false when the store is not hybrid)
    doNothing().when(veniceHelixAdmin).checkControllerLeadershipFor(clusterName);
    doNothing().when(veniceHelixAdmin)
        .validateStoreSetupForRTWrites(eq(clusterName), eq(storeName), eq(pushJobId), eq(INCREMENTAL));
    doReturn(false).when(store).isHybrid();
    Version result = veniceHelixAdmin.getIncrementalPushVersion(clusterName, storeName, pushJobId);
    assertEquals(result, hybridVersion, "Expected the hybrid version to be returned.");

    // Case 2: Real-time topic is required, and validation succeeds
    // (store + version both hybrid and veniceHelixAdmin mock's isParent() defaults to false → policy returns true)
    doReturn(true).when(store).isHybrid();
    doReturn(true).when(hybridVersion).isHybrid();
    doNothing().when(veniceHelixAdmin).validateTopicForIncrementalPush(clusterName, store, hybridVersion, pushJobId);
    result = veniceHelixAdmin.getIncrementalPushVersion(clusterName, storeName, pushJobId);
    assertEquals(result, hybridVersion, "Expected the hybrid version to be returned after topic validation.");
    verify(veniceHelixAdmin, times(1)).validateTopicForIncrementalPush(clusterName, store, hybridVersion, pushJobId);

    // Case 3: Real-time topic validation fails
    doThrow(new VeniceException("Real-time topic validation failed")).when(veniceHelixAdmin)
        .validateTopicForIncrementalPush(clusterName, store, hybridVersion, pushJobId);
    Exception rtTopicValidationException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.getIncrementalPushVersion(clusterName, storeName, pushJobId));
    assertTrue(
        rtTopicValidationException.getMessage().contains("Real-time topic validation failed"),
        "Actual message: " + rtTopicValidationException.getMessage());

    // Case 4: Reference hybrid version retrieval fails
    doThrow(new VeniceException("No valid hybrid version found")).when(veniceHelixAdmin)
        .getReferenceHybridVersionForRealTimeWrites(clusterName, store, pushJobId);
    Exception hybridVersionException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.getIncrementalPushVersion(clusterName, storeName, pushJobId));
    assertTrue(
        hybridVersionException.getMessage().contains("No valid hybrid version found"),
        "Actual message: " + hybridVersionException.getMessage());

    // Case 5: Store setup validation fails
    doThrow(new VeniceException("Store setup validation failed")).when(veniceHelixAdmin)
        .validateStoreSetupForRTWrites(eq(clusterName), eq(storeName), eq(pushJobId), eq(INCREMENTAL));

    Exception storeSetupValidationException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.getIncrementalPushVersion(clusterName, storeName, pushJobId));
    assertTrue(
        storeSetupValidationException.getMessage().contains("Store setup validation failed"),
        "Actual message: " + storeSetupValidationException.getMessage());
  }

  @Test
  public void testGetReferenceVersionForStreamingWrites() {
    String pushJobId = "pushJob123";
    int partitionCount = 10;

    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class, RETURNS_DEEP_STUBS);
    ClusterLockManager lockManager = new ClusterLockManager(clusterName);
    Store store = mock(Store.class);
    Version hybridVersion = mock(Version.class);
    PubSubTopicRepository topicRepository = new PubSubTopicRepository();
    PubSubTopic rtTopic = topicRepository.getTopic(storeName + "_rt");

    doReturn(storeName).when(store).getName();
    doReturn(storeName).when(hybridVersion).getStoreName();
    doReturn(resources).when(veniceHelixAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(lockManager).when(resources).getClusterLockManager();
    doReturn(hybridVersion).when(veniceHelixAdmin)
        .getReferenceHybridVersionForRealTimeWrites(clusterName, store, pushJobId);
    doReturn(topicRepository).when(veniceHelixAdmin).getPubSubTopicRepository();
    doReturn(partitionCount).when(hybridVersion).getPartitionCount();

    when(resources.getStoreMetadataRepository().getStore(storeName)).thenReturn(store);

    doCallRealMethod().when(veniceHelixAdmin)
        .getReferenceVersionForStreamingWrites(anyString(), anyString(), anyString());

    // Case 1: All validations pass, and the controller is parent
    doNothing().when(veniceHelixAdmin).checkControllerLeadershipFor(clusterName);
    doNothing().when(veniceHelixAdmin)
        .validateStoreSetupForRTWrites(eq(clusterName), eq(storeName), eq(pushJobId), eq(PushType.STREAM));
    doReturn(true).when(veniceHelixAdmin).isParent();

    Version result = veniceHelixAdmin.getReferenceVersionForStreamingWrites(clusterName, storeName, pushJobId);
    assertEquals(result, hybridVersion, "Expected the hybrid version to be returned.");

    // Case 2: All validations pass, and the controller is not parent
    doReturn(false).when(veniceHelixAdmin).isParent();
    doNothing().when(veniceHelixAdmin)
        .validateTopicPresenceAndState(
            eq(clusterName),
            eq(storeName),
            eq(pushJobId),
            eq(PushType.STREAM),
            eq(rtTopic),
            eq(partitionCount));
    result = veniceHelixAdmin.getReferenceVersionForStreamingWrites(clusterName, storeName, pushJobId);
    assertEquals(result, hybridVersion, "Expected the hybrid version to be returned after topic validation.");
    verify(veniceHelixAdmin, times(1)).validateTopicPresenceAndState(
        eq(clusterName),
        eq(storeName),
        eq(pushJobId),
        eq(PushType.STREAM),
        eq(rtTopic),
        eq(partitionCount));

    // Case 3: Topic validation fails when the controller is not parent
    doThrow(new VeniceException("Real-time topic validation failed")).when(veniceHelixAdmin)
        .validateTopicPresenceAndState(
            eq(clusterName),
            eq(storeName),
            eq(pushJobId),
            eq(PushType.STREAM),
            eq(rtTopic),
            eq(partitionCount));
    Exception rtTopicValidationException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.getReferenceVersionForStreamingWrites(clusterName, storeName, pushJobId));
    assertTrue(
        rtTopicValidationException.getMessage().contains("Real-time topic validation failed"),
        "Actual message: " + rtTopicValidationException.getMessage());

    // Case 4: Reference hybrid version retrieval fails
    doThrow(new VeniceException("No valid hybrid version found")).when(veniceHelixAdmin)
        .getReferenceHybridVersionForRealTimeWrites(clusterName, store, pushJobId);
    Exception hybridVersionException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.getReferenceVersionForStreamingWrites(clusterName, storeName, pushJobId));
    assertTrue(
        hybridVersionException.getMessage().contains("No valid hybrid version found"),
        "Actual message: " + hybridVersionException.getMessage());

    // Case 5: Store setup validation fails
    doThrow(new VeniceException("Store setup validation failed")).when(veniceHelixAdmin)
        .validateStoreSetupForRTWrites(eq(clusterName), eq(storeName), eq(pushJobId), eq(PushType.STREAM));
    Exception storeSetupValidationException = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.getReferenceVersionForStreamingWrites(clusterName, storeName, pushJobId));
    assertTrue(
        storeSetupValidationException.getMessage().contains("Store setup validation failed"),
        "Actual message: " + storeSetupValidationException.getMessage());
  }

  @Test
  public void testCleanupWhenPushCompleteWithViewConfigs() {
    String viewName = "testMaterializedView";
    int versionNumber = 1;
    String versionTopicName = Version.composeKafkaTopic(storeName, versionNumber);
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doCallRealMethod().when(veniceHelixAdmin).topicCleanupWhenPushComplete(anyString(), anyString(), anyInt());

    // Configure view configs
    MaterializedViewParameters.Builder viewParamsBuilder = new MaterializedViewParameters.Builder(viewName);
    viewParamsBuilder.setPartitionCount(6);
    viewParamsBuilder.setPartitioner(DefaultVenicePartitioner.class.getCanonicalName());
    Map<String, String> viewParamsMap = viewParamsBuilder.build();
    ViewConfig viewConfig = new ViewConfigImpl(MaterializedView.class.getCanonicalName(), viewParamsMap);
    String viewTopicName = ViewUtils
        .getVeniceView(viewConfig.getViewClassName(), new Properties(), storeName, viewConfig.getViewParameters())
        .getTopicNamesAndConfigsForVersion(versionNumber)
        .keySet()
        .iterator()
        .next();

    // Configure mocks
    HelixVeniceClusterResources mockClusterResource = mock(HelixVeniceClusterResources.class);
    doReturn(mockClusterResource).when(veniceHelixAdmin).getHelixVeniceClusterResources(clusterName);
    VeniceControllerClusterConfig mockClusterConfig = mock(VeniceControllerClusterConfig.class);
    when(mockClusterConfig.isKafkaLogCompactionForHybridStoresEnabled()).thenReturn(true);
    doReturn(mockClusterConfig).when(mockClusterResource).getConfig();
    ReadWriteStoreRepository mockStoreRepo = mock(ReadWriteStoreRepository.class);
    doReturn(mockStoreRepo).when(mockClusterResource).getStoreMetadataRepository();
    Store store = mock(Store.class);
    doReturn(true).when(store).isHybrid();
    doReturn(store).when(mockStoreRepo).getStore(storeName);
    TopicManager mockTopicManager = mock(TopicManager.class);
    doReturn(mockTopicManager).when(veniceHelixAdmin).getTopicManager();
    PubSubTopicRepository mockPubSubRepo = mock(PubSubTopicRepository.class);
    doReturn(mockPubSubRepo).when(veniceHelixAdmin).getPubSubTopicRepository();
    PubSubTopic versionTopic = mock(PubSubTopic.class);
    doReturn(versionTopicName).when(versionTopic).getName();
    doReturn(versionTopic).when(mockPubSubRepo).getTopic(versionTopicName);
    PubSubTopic viewTopic = mock(PubSubTopic.class);
    doReturn(viewTopicName).when(viewTopic).getName();
    doReturn(viewTopic).when(mockPubSubRepo).getTopic(viewTopicName);
    Version version = mock(Version.class);
    doReturn(Collections.singletonMap(viewName, viewConfig)).when(version).getViewConfigs();
    doReturn(version).when(store).getVersionOrThrow(versionNumber);

    veniceHelixAdmin.topicCleanupWhenPushComplete(clusterName, storeName, versionNumber);
    ArgumentCaptor<PubSubTopic> pubSubTopicArgumentCaptor = ArgumentCaptor.forClass(PubSubTopic.class);
    verify(mockTopicManager, times(2))
        .updateTopicCompactionPolicy(pubSubTopicArgumentCaptor.capture(), anyBoolean(), anyLong(), any());
    List<String> expectedUpdateCompactionTopics = Arrays.asList(versionTopicName, viewTopicName);
    List<PubSubTopic> pubSubTopics = pubSubTopicArgumentCaptor.getAllValues();
    assertEquals(pubSubTopics.size(), expectedUpdateCompactionTopics.size());
    for (int i = 0; i < pubSubTopics.size(); i++) {
      assertEquals(pubSubTopics.get(i).getName(), expectedUpdateCompactionTopics.get(i));
    }
  }

  @Test
  public void testGetAdminTopicMetadata() {
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doCallRealMethod().when(veniceHelixAdmin).getAdminTopicMetadata(clusterName, Optional.of(storeName));
    doCallRealMethod().when(veniceHelixAdmin).getAdminTopicMetadata(clusterName, Optional.empty());

    // Case 1: Not store name provided
    AdminMetadata remoteMetadata = new AdminMetadata();
    remoteMetadata.setPubSubPosition(InMemoryPubSubPosition.of(10L));
    remoteMetadata.setExecutionId(1L);
    remoteMetadata.setAdminOperationProtocolVersion(1L);
    AdminConsumerService adminConsumerService = mock(AdminConsumerService.class);
    when(veniceHelixAdmin.getAdminConsumerService(clusterName)).thenReturn(adminConsumerService);
    when(adminConsumerService.getAdminTopicMetadata(anyString())).thenReturn(remoteMetadata);

    AdminMetadata metadata = veniceHelixAdmin.getAdminTopicMetadata(clusterName, Optional.empty());
    assertEquals(metadata, remoteMetadata);

    // Case 2: Store name is provided
    ExecutionIdAccessor executionIdAccessor = mock(ExecutionIdAccessor.class);
    Map<String, Long> executionIdMap = new HashMap<>();
    executionIdMap.put(storeName, 10L);
    when(veniceHelixAdmin.getExecutionIdAccessor()).thenReturn(executionIdAccessor);
    when(executionIdAccessor.getLastSucceededExecutionIdMap(anyString())).thenReturn(executionIdMap);
    when(veniceHelixAdmin.getExecutionIdAccessor()).thenReturn(executionIdAccessor);
    when(adminConsumerService.getAdminTopicMetadata(anyString())).thenReturn(remoteMetadata);

    AdminMetadata expectedMetadata = new AdminMetadata();
    expectedMetadata.setExecutionId(10L);
    AdminMetadata metadataForStore = veniceHelixAdmin.getAdminTopicMetadata(clusterName, Optional.of(storeName));
    assertEquals(metadataForStore, expectedMetadata);
  }

  @Test
  public void testUpdateAdminTopicMetadata() {
    long executionId = 10L;
    PubSubPosition position = InMemoryPubSubPosition.of(10L);
    PubSubPositionGrpcWireFormat pubSubPositionGrpcWireFormat = getPubSubPositionGrpcWireFormat(position);
    PubSubPosition upstreamPosition = InMemoryPubSubPosition.of(1L);
    PubSubPositionGrpcWireFormat upstreamPositionGrpcWireFormat = getPubSubPositionGrpcWireFormat(upstreamPosition);
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doCallRealMethod().when(veniceHelixAdmin)
        .updateAdminTopicMetadata(clusterName, executionId, Optional.of(storeName), Optional.empty(), Optional.empty());
    doCallRealMethod().when(veniceHelixAdmin)
        .updateAdminTopicMetadata(
            clusterName,
            executionId,
            Optional.empty(),
            Optional.of(pubSubPositionGrpcWireFormat),
            Optional.of(upstreamPositionGrpcWireFormat));

    // Case 1: Store name is provided
    ExecutionIdAccessor executionIdAccessor = mock(ExecutionIdAccessor.class);
    when(veniceHelixAdmin.getExecutionIdAccessor()).thenReturn(executionIdAccessor);

    veniceHelixAdmin
        .updateAdminTopicMetadata(clusterName, executionId, Optional.of(storeName), Optional.empty(), Optional.empty());
    verify(executionIdAccessor, times(1)).updateLastSucceededExecutionIdMap(clusterName, storeName, executionId);

    // Case 2: Store name is not provided
    AdminConsumerService adminConsumerService = mock(AdminConsumerService.class);
    when(veniceHelixAdmin.getAdminConsumerService(clusterName)).thenReturn(adminConsumerService);
    veniceHelixAdmin.updateAdminTopicMetadata(
        clusterName,
        executionId,
        Optional.empty(),
        Optional.of(pubSubPositionGrpcWireFormat),
        Optional.of(upstreamPositionGrpcWireFormat));
    verify(executionIdAccessor, never()).updateLastSucceededExecutionId(anyString(), anyLong());
    verify(adminConsumerService, times(1)).updateAdminTopicMetadata(
        clusterName,
        executionId,
        pubSubPositionGrpcWireFormat,
        upstreamPositionGrpcWireFormat);
  }

  @Test
  public void testGetAdminOperationVersionsFromControllers() {
    VeniceParentHelixAdmin veniceParentHelixAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    when(veniceParentHelixAdmin.getVeniceHelixAdmin()).thenReturn(veniceHelixAdmin);
    when(veniceHelixAdmin.getSslFactory()).thenReturn(Optional.empty());
    doCallRealMethod().when(veniceParentHelixAdmin).getAdminOperationVersionFromControllers(clusterName);
    doCallRealMethod().when(veniceHelixAdmin).getAdminOperationVersionFromControllers(clusterName);
    doReturn(Optional.empty()).when(veniceHelixAdmin).getSslFactory();
    doReturn("leaderHost_1234").when(veniceHelixAdmin).getControllerName();
    doNothing().when(veniceHelixAdmin).checkControllerLeadershipFor(clusterName);

    // Mock current version in leader is 2
    when(veniceHelixAdmin.getLocalAdminOperationProtocolVersion()).thenReturn(2L);

    // Mock response for non-leader controllers
    AdminOperationProtocolVersionControllerResponse response1 = new AdminOperationProtocolVersionControllerResponse();
    response1.setLocalAdminOperationProtocolVersion(1);
    response1.setLocalControllerName("controller1_1234");
    AdminOperationProtocolVersionControllerResponse response2 = new AdminOperationProtocolVersionControllerResponse();
    response2.setLocalAdminOperationProtocolVersion(2);
    response2.setLocalControllerName("controller2_1234");

    List<Instance> liveInstances = new ArrayList<>();
    Instance leaderInstance = new Instance("4", "leaderHost", 1234);
    liveInstances.add(new Instance("1", "controller1", 1234));
    liveInstances.add(new Instance("2", "controller2", 1234));
    liveInstances.add(leaderInstance);

    when(veniceHelixAdmin.getAllLiveInstanceControllers()).thenReturn(liveInstances);
    when(veniceHelixAdmin.getLeaderController(clusterName)).thenReturn(leaderInstance);

    try (MockedStatic<ControllerClient> controllerClientMockedStatic = mockStatic(ControllerClient.class)) {
      ControllerClient client = mock(ControllerClient.class);
      controllerClientMockedStatic
          .when(() -> ControllerClient.constructClusterControllerClient(eq(clusterName), any(), any()))
          .thenReturn(client);
      when(client.getLocalAdminOperationProtocolVersion("http://controller1:1234")).thenReturn(response1);
      when(client.getLocalAdminOperationProtocolVersion("http://controller2:1234")).thenReturn(response2);

      Map<String, Long> controllerNameToVersionMap =
          veniceParentHelixAdmin.getAdminOperationVersionFromControllers(clusterName);
      assertEquals(controllerNameToVersionMap.size(), 3);
      assertTrue(
          controllerNameToVersionMap.containsKey("controller1_1234")
              && controllerNameToVersionMap.get("controller1_1234") == 1L);
      assertTrue(
          controllerNameToVersionMap.containsKey("controller2_1234")
              && controllerNameToVersionMap.get("controller2_1234") == 2L);
      assertTrue(
          controllerNameToVersionMap.containsKey("leaderHost_1234")
              && controllerNameToVersionMap.get("leaderHost_1234") == 2L);
    }
  }

  @Test
  public void testFailedGetAdminOperationVersionsForStandbyControllers() {
    VeniceParentHelixAdmin veniceParentHelixAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);

    when(veniceParentHelixAdmin.getVeniceHelixAdmin()).thenReturn(veniceHelixAdmin);
    doReturn(Optional.empty()).when(veniceHelixAdmin).getSslFactory();
    doReturn("leaderHost_1234").when(veniceHelixAdmin).getControllerName();
    doCallRealMethod().when(veniceParentHelixAdmin).getAdminOperationVersionFromControllers(clusterName);
    doCallRealMethod().when(veniceHelixAdmin).getAdminOperationVersionFromControllers(clusterName);

    // Mock current version in leader is 2
    when(veniceHelixAdmin.getLocalAdminOperationProtocolVersion()).thenReturn(2L);

    // Mock response for controllers
    ArrayList<Instance> instances = new ArrayList<>();
    instances.add(new Instance("1", "controller1", 1234));
    instances.add(new Instance("2", "controller2", 1234));

    AdminOperationProtocolVersionControllerResponse response1 = new AdminOperationProtocolVersionControllerResponse();
    response1.setLocalAdminOperationProtocolVersion(1);
    response1.setLocalControllerName("controller1_1234");
    AdminOperationProtocolVersionControllerResponse failedResponse =
        new AdminOperationProtocolVersionControllerResponse();
    failedResponse.setError("Failed to get version");

    when(veniceHelixAdmin.getAllLiveInstanceControllers()).thenReturn(instances);
    when(veniceHelixAdmin.getLeaderController(clusterName)).thenReturn(new Instance("3", "leaderHost", 1234));

    try (MockedStatic<ControllerClient> controllerClientMockedStatic = mockStatic(ControllerClient.class)) {
      ControllerClient client = mock(ControllerClient.class);
      controllerClientMockedStatic
          .when(() -> ControllerClient.constructClusterControllerClient(eq(clusterName), any(), any()))
          .thenReturn(client);
      when(client.getLocalAdminOperationProtocolVersion("http://controller1:1234")).thenReturn(response1);
      when(client.getLocalAdminOperationProtocolVersion("http://controller2:1234")).thenReturn(failedResponse);

      Map<String, Long> controllerNameToVersionMap =
          veniceParentHelixAdmin.getAdminOperationVersionFromControllers(clusterName);

      assertEquals(controllerNameToVersionMap.size(), 2);
      assertTrue(
          controllerNameToVersionMap.containsKey("controller1_1234")
              && controllerNameToVersionMap.get("controller1_1234") == 1L);
      assertTrue(
          controllerNameToVersionMap.containsKey("leaderHost_1234")
              && controllerNameToVersionMap.get("leaderHost_1234") == 2L);
    }
  }

  @Test
  public void testGetLocalAdminOperationProtocolVersion() {
    VeniceParentHelixAdmin veniceParentHelixAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    when(veniceParentHelixAdmin.getVeniceHelixAdmin()).thenReturn(veniceHelixAdmin);
    doCallRealMethod().when(veniceParentHelixAdmin).getLocalAdminOperationProtocolVersion();

    doCallRealMethod().when(veniceHelixAdmin).getLocalAdminOperationProtocolVersion();
    assertEquals(
        veniceParentHelixAdmin.getLocalAdminOperationProtocolVersion(),
        AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
  }

  @Test
  public void testRequestWithControllerUrl() throws ExecutionException, TimeoutException {
    ControllerClient client = mock(ControllerClient.class);
    ControllerTransport controllerTransport = mock(ControllerTransport.class);
    doCallRealMethod().when(client).getLeaderControllerUrl();
    doCallRealMethod().when(client).getLocalAdminOperationProtocolVersion(anyString());

    when(client.getNewControllerTransport()).thenReturn(controllerTransport);
    AdminOperationProtocolVersionControllerResponse response = new AdminOperationProtocolVersionControllerResponse();
    response.setLocalAdminOperationProtocolVersion(1);
    response.setLocalControllerName("localhost_1234");

    String controllerUrl = "http://localhost:1234";
    doReturn(response).when(controllerTransport).request(eq(controllerUrl), any(), any(), any(), anyInt(), any());

    client.getLocalAdminOperationProtocolVersion(controllerUrl);
    // When the controller URL is provided, it should NOT call getLeaderControllerUrl
    verify(client, never()).getLeaderControllerUrl();
  }

  @Test
  public void testGetControllersWithInvalidHelixState() {
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doCallRealMethod().when(veniceHelixAdmin).getControllersByHelixState(any(), any());

    expectThrows(VeniceException.class, () -> veniceHelixAdmin.getControllersByHelixState(clusterName, "state"));
  }

  @Test
  public void testGetAllLiveInstanceControllers() {
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    SafeHelixManager safeHelixManager = mock(SafeHelixManager.class);
    SafeHelixDataAccessor safeHelixDataAccessor = mock(SafeHelixDataAccessor.class);
    VeniceControllerMultiClusterConfig controllerMultiClusterConfig = mock(VeniceControllerMultiClusterConfig.class);

    doCallRealMethod().when(veniceHelixAdmin).getAllLiveInstanceControllers(anyInt());
    doReturn(safeHelixManager).when(veniceHelixAdmin).getHelixManager();
    doReturn(safeHelixDataAccessor).when(safeHelixManager).getHelixDataAccessor();
    doReturn(controllerMultiClusterConfig).when(veniceHelixAdmin).getMultiClusterConfigs();
    doReturn(1235).when(controllerMultiClusterConfig).getAdminSecurePort();
    doReturn(1236).when(controllerMultiClusterConfig).getAdminGrpcPort();
    doReturn(1237).when(controllerMultiClusterConfig).getAdminSecureGrpcPort();
    when(veniceHelixAdmin.getControllerClusterName()).thenReturn("controllerClusterName");

    // When there is no live instance controller, it should throw an exception
    doReturn(Collections.emptyList()).when(safeHelixDataAccessor).getChildNames(any());
    expectThrows(VeniceException.class, () -> veniceHelixAdmin.getAllLiveInstanceControllers(1));

    // When there are live instance controllers, it should return the list
    List<String> liveInstances = Arrays.asList("controller1_1234", "controller2_1234");
    doReturn(liveInstances).when(safeHelixDataAccessor).getChildNames(any());
    List<Instance> liveInstanceControllers = veniceHelixAdmin.getAllLiveInstanceControllers(1);
    assertEquals(liveInstanceControllers.size(), 2);
  }

  /** Skip if regionFilter doesn’t include this region */
  @Test
  public void testRollForwardSkipRegionFilter() {
    VeniceHelixAdmin mockVeniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doCallRealMethod().when(mockVeniceHelixAdmin).rollForwardToFutureVersion(anyString(), anyString(), anyString());
    doReturn("test").when(mockVeniceHelixAdmin).getRegionName();
    // mock the static utility class
    try (MockedStatic<RegionUtils> utilities = mockStatic(RegionUtils.class)) {
      utilities.when(() -> RegionUtils.isRegionPartOfRegionsFilterList(anyString(), anyString())).thenReturn(false);

      mockVeniceHelixAdmin.rollForwardToFutureVersion(clusterName, storeName, "test");
    }

    // should bail out before even checking future versions
    verify(mockVeniceHelixAdmin, never()).getFutureVersionWithStatus(any(), any(), any());
  }

  /** No future version → just return (no exception) */
  @Test
  public void testRollForwardNoFutureVersions() {
    VeniceHelixAdmin mockVeniceHelixAdmin = mock(VeniceHelixAdmin.class);
    doCallRealMethod().when(mockVeniceHelixAdmin).rollForwardToFutureVersion(anyString(), anyString(), anyString());
    // pretend there is no future version
    doReturn(0).when(mockVeniceHelixAdmin)
        .getFutureVersionWithStatus(eq(clusterName), eq(storeName), eq(VersionStatus.ONLINE));
    doReturn(0).when(mockVeniceHelixAdmin)
        .getFutureVersionWithStatus(eq(clusterName), eq(storeName), eq(VersionStatus.PUSHED));

    doReturn("test").when(mockVeniceHelixAdmin).getRegionName();
    // mock the static utility class
    try (MockedStatic<RegionUtils> utilities = mockStatic(RegionUtils.class)) {
      utilities.when(() -> RegionUtils.isRegionPartOfRegionsFilterList(anyString(), anyString())).thenReturn(true);

      mockVeniceHelixAdmin.rollForwardToFutureVersion(clusterName, storeName, "test");
    }
    // should simply return, not throw, and never attempt a metadata update
    verify(mockVeniceHelixAdmin, never()).storeMetadataUpdate(any(), any(), any());
  }

  /**
  * isPartitionReadyToServe=>true: Future version exists and partitions are ready → success
  * isPartitionReadyToServe=>false: Future version exists but partitions aren’t ready → exception
  */
  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testRollForwardPartitionNotReady(boolean isPartitionReadyToServe) throws Exception {
    VeniceHelixAdmin mockVeniceHelixAdmin = mock(VeniceHelixAdmin.class);
    StoreLifecycleHooksCache mockHookExecutor = mock(StoreLifecycleHooksCache.class);
    java.lang.reflect.Field hookExecutorField = VeniceHelixAdmin.class.getDeclaredField("storeLifecycleHooksCache");
    hookExecutorField.setAccessible(true);
    hookExecutorField.set(mockVeniceHelixAdmin, mockHookExecutor);
    doReturn(2).when(mockVeniceHelixAdmin).getFutureVersionWithStatus(clusterName, storeName, VersionStatus.ONLINE);

    // build a fake Store whose version 2 has 2 partitions but only 1 ready replica
    Store mockStore = mock(Store.class);
    when(mockStore.isEnableWrites()).thenReturn(true);
    when(mockStore.getCurrentVersion()).thenReturn(1);

    Version v2 = mock(Version.class);
    when(v2.isVersionSwapDeferred()).thenReturn(true);
    when(v2.getPartitionCount()).thenReturn(2);
    when(v2.getMinActiveReplicas()).thenReturn(isPartitionReadyToServe ? 1 : 2);
    when(mockStore.getVersion(2)).thenReturn(v2);

    // stub the repository to return only 1 ready instance per partition
    HelixCustomizedViewOfflinePushRepository repo = mock(HelixCustomizedViewOfflinePushRepository.class);
    when(repo.getReadyToServeInstances(anyString(), anyInt()))
        .thenReturn(Collections.singletonList(new Instance("node1id", "node1", 1234)));

    HelixVeniceClusterResources mockClusterResources = mock(HelixVeniceClusterResources.class);
    doReturn(repo).when(mockClusterResources).getCustomizedViewRepository();
    doReturn(mockClusterResources).when(mockVeniceHelixAdmin).getHelixVeniceClusterResources(clusterName);

    VeniceVersionLifecycleEventManager mockVersionLifecycleEventManager =
        mock(VeniceVersionLifecycleEventManager.class);
    doReturn(mockVersionLifecycleEventManager).when(mockClusterResources).getVeniceVersionLifecycleEventManager();

    RealTimeTopicSwitcher mockTopicSwitcher = mock(RealTimeTopicSwitcher.class);
    doReturn(mockTopicSwitcher).when(mockVeniceHelixAdmin).getRealTimeTopicSwitcher();
    doNothing().when(mockTopicSwitcher).transmitVersionSwapMessage(any(), anyInt(), anyInt());

    // intercept the lambda passed to storeMetadataUpdate and run it on our mockStore
    doAnswer(inv -> {
      VeniceHelixAdmin.StoreMetadataOperation updater = inv.getArgument(2);
      updater.update(mockStore, mockClusterResources);
      return null;
    }).when(mockVeniceHelixAdmin).storeMetadataUpdate(eq(clusterName), eq(storeName), any());
    doCallRealMethod().when(mockVeniceHelixAdmin).rollForwardToFutureVersion(anyString(), anyString(), anyString());

    doReturn("test").when(mockVeniceHelixAdmin).getRegionName();
    // mock the static utility class
    try (MockedStatic<RegionUtils> utilities = mockStatic(RegionUtils.class)) {
      utilities.when(() -> RegionUtils.isRegionPartOfRegionsFilterList(anyString(), anyString())).thenReturn(true);
      try {
        mockVeniceHelixAdmin.rollForwardToFutureVersion(clusterName, storeName, "test");
        if (!isPartitionReadyToServe) {
          fail("Expected VeniceException to be thrown");
        }
      } catch (VeniceException e) {
        if (isPartitionReadyToServe) {
          fail("Expected VeniceException not to be thrown");
        }
        assertTrue(
            e.getMessage().contains("do not have enough ready-to-serve instances"),
            "Actual message: " + e.getMessage());
      }
    }
  }

  @Test(dataProvider = "Three-True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testRepushStore(boolean manualRepush, boolean responseFailure, boolean responseException)
      throws Exception {
    VeniceHelixAdmin mockVeniceHelixAdmin = mock(VeniceHelixAdmin.class);
    when(mockVeniceHelixAdmin.repushStore(any())).thenCallRealMethod();

    VeniceControllerClusterConfig mockClusterConfig = mock(VeniceControllerClusterConfig.class);
    when(mockClusterConfig.isLogCompactionEnabled()).thenReturn(true);

    VeniceControllerMultiClusterConfig mockMultiClusterConfig = mock(VeniceControllerMultiClusterConfig.class);
    when(mockMultiClusterConfig.getControllerConfig(clusterName)).thenReturn(mockClusterConfig);
    when(mockVeniceHelixAdmin.getMultiClusterConfigs()).thenReturn(mockMultiClusterConfig);

    RepushJobRequest mockRequest = mock(RepushJobRequest.class);
    when(mockRequest.getClusterName()).thenReturn(clusterName);
    when(mockRequest.getStoreName()).thenReturn(storeName);
    StoreRepushTriggerSource storeRepushTriggerSource =
        manualRepush ? StoreRepushTriggerSource.MANUAL : StoreRepushTriggerSource.SCHEDULED_FOR_LOG_COMPACTION;
    when(mockRequest.getTriggerSource()).thenReturn(storeRepushTriggerSource);

    RepushJobResponse mockRepushJobResponse = mock(RepushJobResponse.class);
    when(mockRepushJobResponse.isError()).thenReturn(responseFailure);

    CompactionManager mockCompactionManager = mock(CompactionManager.class);
    if (!responseException) {
      when(mockCompactionManager.repushStore(mockRequest)).thenReturn(mockRepushJobResponse);
    } else {
      when(mockCompactionManager.repushStore(mockRequest)).thenThrow(new TestException("Error repushing store"));
    }
    when(mockVeniceHelixAdmin.getCompactionManager()).thenReturn(mockCompactionManager);

    Map<String, LogCompactionStats> logCompactionStatsMap = new HashMap<>();
    LogCompactionStats mockLogCompactionStats = mock(LogCompactionStats.class);
    logCompactionStatsMap.put(clusterName, mockLogCompactionStats);
    when(mockVeniceHelixAdmin.getLogCompactionStatsMap()).thenReturn(logCompactionStatsMap);

    // Call repushStore
    try {
      mockVeniceHelixAdmin.repushStore(mockRequest);
    } catch (TestException e) {
      assertTrue(responseException);
    }

    // Verify metrics are emitted
    VeniceResponseStatusCategory expectedResponseCategory = (responseFailure || responseException)
        ? VeniceResponseStatusCategory.FAIL
        : VeniceResponseStatusCategory.SUCCESS;
    verify(mockLogCompactionStats, Mockito.times(1))
        .recordRepushStoreCall(storeName, storeRepushTriggerSource, expectedResponseCategory);
  }

  @Test
  public void testAutoStoreMigration() {
    final String destCluster = "destCluster";
    final String storeNameForMigration = "testStoreForMigration";
    final Optional<Integer> currStep = Optional.empty();
    final Optional<Integer> pauseAfterStep = Optional.empty();

    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    HelixVeniceClusterResources helixVeniceClusterResources = mock(HelixVeniceClusterResources.class);
    MultiTaskSchedulerService multiTaskSchedulerService = mock(MultiTaskSchedulerService.class);
    StoreMigrationManager storeMigrationManager = mock(StoreMigrationManager.class);

    // Mock the method chain
    doReturn(helixVeniceClusterResources).when(veniceHelixAdmin).getHelixVeniceClusterResources(clusterName);
    // Optional is not empty → store migration is supported
    doReturn(Optional.of(multiTaskSchedulerService)).when(helixVeniceClusterResources).getMultiTaskSchedulerService();
    doReturn(storeMigrationManager).when(multiTaskSchedulerService).getStoreMigrationManager();

    doCallRealMethod().when(veniceHelixAdmin)
        .autoMigrateStore(
            clusterName,
            destCluster,
            storeNameForMigration,
            Optional.empty(),
            Optional.empty(),
            Optional.empty());
    veniceHelixAdmin
        .autoMigrateStore(clusterName, destCluster, storeNameForMigration, currStep, pauseAfterStep, Optional.empty());

    // Assert – scheduleMigration(...) must be invoked with the exact args
    verify(storeMigrationManager).scheduleMigration(
        storeNameForMigration,
        clusterName,
        destCluster,
        0,
        Integer.MAX_VALUE,
        false,
        veniceHelixAdmin.getParentControllerClient(clusterName, clusterName),
        veniceHelixAdmin.getParentControllerClient(destCluster, clusterName),
        veniceHelixAdmin.getControllerClientMap(clusterName),
        veniceHelixAdmin.getControllerClientMap(destCluster));

    // Optional is empty → store migration unsupported
    doReturn(Optional.empty()).when(helixVeniceClusterResources).getMultiTaskSchedulerService();

    Exception exp = expectThrows(
        VeniceException.class,
        () -> veniceHelixAdmin.autoMigrateStore(
            clusterName,
            destCluster,
            storeNameForMigration,
            currStep,
            pauseAfterStep,
            Optional.empty()));

    assertTrue(exp.getMessage().contains("Store migration is not supported in this cluster: " + clusterName));
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  void testSendHeartbeatToPushStatusStore(boolean isParent) {
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    PushStatusStoreWriter mockPushWriter = mock(PushStatusStoreWriter.class);
    MetaStoreWriter mockMetaWriter = mock(MetaStoreWriter.class);

    doReturn(isParent).when(admin).isParent();
    doReturn(mockPushWriter).when(admin).getPushStatusStoreWriter();
    doReturn(mockMetaWriter).when(admin).getMetaStoreWriter();
    doCallRealMethod().when(admin).sendHeartbeatToSystemStore(anyString(), anyString(), anyLong());
    String userStore = "test-store";
    long timestamp = 12345L;
    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class);
    ReadWriteStoreRepository repository = mock(ReadWriteStoreRepository.class);
    doReturn(resources).when(admin).getHelixVeniceClusterResources("clusterA");
    doReturn(new ClusterLockManager("clusterA")).when(resources).getClusterLockManager();
    doReturn(repository).when(resources).getStoreMetadataRepository();
    doReturn(TestUtils.createTestStore(userStore, "owner", 1L)).when(repository).getStore(userStore);
    doCallRealMethod().when(admin).checkMetaSystemStoreNotExplicitlyDisabled(anyString(), anyString());

    admin.sendHeartbeatToSystemStore(
        "clusterA",
        VeniceSystemStoreUtils.getDaVinciPushStatusStoreName(userStore),
        timestamp);
    admin.sendHeartbeatToSystemStore("clusterA", VeniceSystemStoreUtils.getMetaStoreName(userStore), timestamp);
    if (isParent) {
      verify(mockMetaWriter, never()).writeHeartbeat(anyString(), anyLong());
      verify(mockPushWriter, never()).writeHeartbeat(anyString(), anyLong());
    } else {
      verify(mockPushWriter).writeHeartbeat(eq(userStore), eq(timestamp));
      verify(mockMetaWriter).writeHeartbeat(eq(userStore), eq(timestamp));
    }
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testCurrentPropertyProofIsRequiredOnlyForMetadataRecovery(boolean recoveryPush) {
    String regularName = "heartbeat-read-control";
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(regularName);
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    Store regular = TestUtils.createTestStore(regularName, "owner", 1L);
    regular.setStoreMetaSystemStoreEnabled(recoveryPush);
    Store metadata = TestUtils.createTestStore(metaName, "owner", 1L);
    metadata.addVersion(
        new VersionImpl(metaName, 1, recoveryPush ? MetaStoreRecovery.PUSH_ID_PREFIX + "1" : "ordinary-bootstrap"));
    metadata.setCurrentVersion(1);
    MetaStoreReader reader = mock(MetaStoreReader.class);
    doReturn(regular).when(admin).getStore(clusterName, regularName);
    doReturn(metadata).when(admin).getStore(clusterName, metaName);
    doReturn(reader).when(admin).getMetaStoreReader();
    doReturn(123L).when(reader).getHeartbeat(regularName);
    doReturn(123L).when(reader).getHeartbeat(clusterName, regular);
    doCallRealMethod().when(admin).getHeartbeatFromSystemStore(clusterName, metaName);

    assertEquals(admin.getHeartbeatFromSystemStore(clusterName, metaName), 123L);

    verify(reader, recoveryPush ? times(1) : never()).getHeartbeat(clusterName, regular);
    verify(reader, recoveryPush ? never() : times(1)).getHeartbeat(regularName);
    regular.setStoreMetaSystemStoreExplicitlyDisabled(true);
    assertEquals(admin.getHeartbeatFromSystemStore(clusterName, metaName), -1L);
  }

  /**
   * Test that killed versions are skipped when checking incremental push status.
   */
  @Test
  public void testGetOfflinePushStatusSkipsKilledVersionsForIncrementalPush() {
    String testStoreName = "test-store";
    String testClusterName = "test-cluster";
    String incrementalPushVersion = "test-inc-push-v1";

    // Create mock store with multiple versions
    Store store = mock(Store.class);
    when(store.getName()).thenReturn(testStoreName);

    // Version 1: ONLINE with incremental push enabled (should be checked)
    Version version1 = mock(Version.class);
    when(version1.getNumber()).thenReturn(1);
    when(version1.isIncrementalPushEnabled()).thenReturn(true);
    when(version1.getStatus()).thenReturn(VersionStatus.ONLINE);

    // Version 2: KILLED with incremental push enabled (should be skipped)
    Version version2 = mock(Version.class);
    when(version2.getNumber()).thenReturn(2);
    when(version2.isIncrementalPushEnabled()).thenReturn(true);
    when(version2.getStatus()).thenReturn(VersionStatus.KILLED);

    // Version 3: ERROR with incremental push enabled (should be skipped)
    Version version3 = mock(Version.class);
    when(version3.getNumber()).thenReturn(3);
    when(version3.isIncrementalPushEnabled()).thenReturn(true);
    when(version3.getStatus()).thenReturn(VersionStatus.ERROR);

    // Version 4: ONLINE but incremental push disabled (should be skipped)
    Version version4 = mock(Version.class);
    when(version4.getNumber()).thenReturn(4);
    when(version4.isIncrementalPushEnabled()).thenReturn(false);
    when(version4.getStatus()).thenReturn(VersionStatus.ONLINE);

    List<Version> versions = Arrays.asList(version1, version2, version3, version4);
    when(store.getVersions()).thenReturn(versions);

    // Mock admin and required dependencies
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    HelixVeniceClusterResources clusterResources = mock(HelixVeniceClusterResources.class);
    PushMonitorDelegator pushMonitor = mock(PushMonitorDelegator.class);

    when(clusterResources.getPushMonitor()).thenReturn(pushMonitor);

    // Mock getOfflinePushStatusInfo to return a dummy status
    Admin.OfflinePushStatusInfo dummyStatus = new Admin.OfflinePushStatusInfo(ExecutionStatus.STARTED);
    when(admin.getOfflinePushStatusInfo(anyString(), anyString(), any(), any(), any(), anyInt(), anyBoolean()))
        .thenReturn(dummyStatus);

    doCallRealMethod().when(admin)
        .getOffLinePushStatus(eq(testClusterName), anyString(), eq(Optional.of(incrementalPushVersion)), any(), any());

    doNothing().when(admin).checkControllerLeadershipFor(testClusterName);
    when(admin.getStore(testClusterName, testStoreName)).thenReturn(store);
    when(admin.getHelixVeniceClusterResources(testClusterName)).thenReturn(clusterResources);

    // Call the actual method
    String kafkaTopic = Version.composeKafkaTopic(testStoreName, 1);
    admin.getOffLinePushStatus(testClusterName, kafkaTopic, Optional.of(incrementalPushVersion), null, null);

    // Verify getOfflinePushStatusInfo is called only for version 1 (ONLINE with incremental push)
    verify(admin, times(1)).getOfflinePushStatusInfo(
        eq(testClusterName),
        eq(Version.composeKafkaTopic(testStoreName, 1)),
        eq(Optional.of(incrementalPushVersion)),
        eq(pushMonitor),
        eq(store),
        eq(1),
        eq(false));

    // Verify KILLED, ERROR, and non-incremental versions are never checked
    verify(admin, never()).getOfflinePushStatusInfo(
        anyString(),
        eq(Version.composeKafkaTopic(testStoreName, 2)),
        any(),
        any(),
        any(),
        anyInt(),
        anyBoolean());
    verify(admin, never()).getOfflinePushStatusInfo(
        anyString(),
        eq(Version.composeKafkaTopic(testStoreName, 3)),
        any(),
        any(),
        any(),
        anyInt(),
        anyBoolean());
    verify(admin, never()).getOfflinePushStatusInfo(
        anyString(),
        eq(Version.composeKafkaTopic(testStoreName, 4)),
        any(),
        any(),
        any(),
        anyInt(),
        anyBoolean());
  }

  /**
   * Test that when all versions are killed/error, the method returns NOT_CREATED status.
   */
  @Test
  public void testGetOfflinePushStatusReturnsNotCreatedWhenAllVersionsSkipped() {
    String testStoreName = "test-store";
    String testClusterName = "test-cluster";
    String incrementalPushVersion = "test-inc-push-v1";

    // Create mock store with only killed/error versions
    Store store = mock(Store.class);
    when(store.getName()).thenReturn(testStoreName);

    // Version 1: KILLED
    Version version1 = mock(Version.class);
    when(version1.getNumber()).thenReturn(1);
    when(version1.isIncrementalPushEnabled()).thenReturn(true);
    when(version1.getStatus()).thenReturn(VersionStatus.KILLED);

    // Version 2: ERROR
    Version version2 = mock(Version.class);
    when(version2.getNumber()).thenReturn(2);
    when(version2.isIncrementalPushEnabled()).thenReturn(true);
    when(version2.getStatus()).thenReturn(VersionStatus.ERROR);

    List<Version> versions = Arrays.asList(version1, version2);
    when(store.getVersions()).thenReturn(versions);

    // Mock admin and required dependencies
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    HelixVeniceClusterResources clusterResources = mock(HelixVeniceClusterResources.class);
    PushMonitorDelegator pushMonitor = mock(PushMonitorDelegator.class);

    when(clusterResources.getPushMonitor()).thenReturn(pushMonitor);

    doCallRealMethod().when(admin)
        .getOffLinePushStatus(eq(testClusterName), anyString(), eq(Optional.of(incrementalPushVersion)), any(), any());

    doNothing().when(admin).checkControllerLeadershipFor(testClusterName);
    when(admin.getStore(testClusterName, testStoreName)).thenReturn(store);
    when(admin.getHelixVeniceClusterResources(testClusterName)).thenReturn(clusterResources);

    // Call the actual method
    String kafkaTopic = Version.composeKafkaTopic(testStoreName, 1);
    Admin.OfflinePushStatusInfo result =
        admin.getOffLinePushStatus(testClusterName, kafkaTopic, Optional.of(incrementalPushVersion), null, null);

    // Verify getOfflinePushStatusInfo was never called since all versions are filtered out
    verify(admin, never())
        .getOfflinePushStatusInfo(anyString(), anyString(), any(), any(), any(), anyInt(), anyBoolean());

    // Verify result is NOT_CREATED
    assertEquals(result.getExecutionStatus(), ExecutionStatus.NOT_CREATED);
    assertTrue(result.getStatusDetails().contains("Offline job hasn't been created yet"));
  }

  @Test
  public void testCheckStoreGraveyardForRecreation() {
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    HelixVeniceClusterResources clusterResources = mock(HelixVeniceClusterResources.class);
    StoreGraveyard storeGraveyard = mock(StoreGraveyard.class);
    VeniceControllerClusterConfig config = mock(VeniceControllerClusterConfig.class);

    // Common setup
    doReturn(clusterResources).when(admin).getHelixVeniceClusterResources(clusterName);
    doReturn(storeGraveyard).when(admin).getStoreGraveyard();
    doReturn(config).when(clusterResources).getConfig();
    doCallRealMethod().when(admin).checkStoreGraveyardForRecreation(clusterName, storeName);

    // Test Case 1: Store does not exist in graveyard - should pass
    doReturn(HelixStoreGraveyard.STORE_NOT_IN_GRAVEYARD).when(storeGraveyard)
        .getStoreDeletedTime(clusterName, storeName);
    admin.checkStoreGraveyardForRecreation(clusterName, storeName); // Should not throw

    // Test Case 2: Store deleted within time window - should throw exception
    long currentTime = System.currentTimeMillis();
    long deletedTime = currentTime - (2 * Time.MS_PER_HOUR); // 2 hours ago (7200 seconds)
    int timeWindowSeconds = 21600; // 6-hour window in seconds

    doReturn(deletedTime).when(storeGraveyard).getStoreDeletedTime(clusterName, storeName);
    doReturn(timeWindowSeconds).when(config).getStoreRecreationAfterDeletionTimeWindowSeconds();

    VeniceException exception =
        expectThrows(VeniceException.class, () -> admin.checkStoreGraveyardForRecreation(clusterName, storeName));

    assertTrue(exception.getMessage().contains("was recently deleted and cannot be recreated yet"));
    assertTrue(exception.getMessage().contains("Time since deletion: 7200 seconds"));
    assertTrue(exception.getMessage().contains("Required waiting period: 21600 seconds"));

    // Test Case 3: Store deleted outside time window - should pass
    long oldDeletedTime = currentTime - (8 * Time.MS_PER_HOUR); // 8 hours ago (28800 seconds)
    doReturn(oldDeletedTime).when(storeGraveyard).getStoreDeletedTime(clusterName, storeName);
    admin.checkStoreGraveyardForRecreation(clusterName, storeName); // Should not throw

    // Test Case 4: Store deleted exactly at time window boundary - should pass
    long boundaryDeletedTime = currentTime - ((long) timeWindowSeconds * Time.MS_PER_SECOND); // Exactly 21600 seconds
                                                                                              // ago
    doReturn(boundaryDeletedTime).when(storeGraveyard).getStoreDeletedTime(clusterName, storeName);
    admin.checkStoreGraveyardForRecreation(clusterName, storeName); // Should not throw

    // Test Case 5: Custom time window configuration
    long recentDeletedTime = currentTime - (30 * Time.MS_PER_MINUTE); // 30 minutes ago (1800 seconds)
    int customTimeWindowSeconds = 3600; // 1-hour window in seconds

    doReturn(recentDeletedTime).when(storeGraveyard).getStoreDeletedTime(clusterName, storeName);
    doReturn(customTimeWindowSeconds).when(config).getStoreRecreationAfterDeletionTimeWindowSeconds();

    VeniceException customException =
        expectThrows(VeniceException.class, () -> admin.checkStoreGraveyardForRecreation(clusterName, storeName));

    assertTrue(customException.getMessage().contains("Required waiting period: 3600 seconds"));
  }

  private VeniceHelixAdmin mockAdminForSourceFabricTruncation() {
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    when(admin.getPubSubTopicRepository()).thenReturn(PUB_SUB_TOPIC_REPOSITORY);
    doCallRealMethod().when(admin)
        .truncateSourceFabricBatchTopicsAfterVersionCreationFailure(
            any(TopicManager.class),
            any(Version.class),
            any(PushType.class),
            anyLong());
    return admin;
  }

  @Test
  public void testTruncateSourceFabricBatchTopicsAfterVersionCreationFailureTruncatesVersionTopic() {
    VeniceHelixAdmin admin = mockAdminForSourceFabricTruncation();
    TopicManager sourceTopicManager = mock(TopicManager.class);
    when(sourceTopicManager.updateTopicRetention(any(PubSubTopic.class), anyLong())).thenReturn(true);
    Version version = new VersionImpl(storeName, 5, "pushJobId");

    admin
        .truncateSourceFabricBatchTopicsAfterVersionCreationFailure(sourceTopicManager, version, PushType.BATCH, 1000L);

    verify(sourceTopicManager).updateTopicRetention(PUB_SUB_TOPIC_REPOSITORY.getTopic(storeName + "_v5"), 1000L);
    verify(sourceTopicManager, times(1)).updateTopicRetention(any(PubSubTopic.class), anyLong());
  }

  @Test
  public void testTruncateSourceFabricBatchTopicsAfterVersionCreationFailureTruncatesStreamReprocessingTopic() {
    VeniceHelixAdmin admin = mockAdminForSourceFabricTruncation();
    TopicManager sourceTopicManager = mock(TopicManager.class);
    Version version = new VersionImpl(storeName, 5, "pushJobId");

    admin.truncateSourceFabricBatchTopicsAfterVersionCreationFailure(
        sourceTopicManager,
        version,
        PushType.STREAM_REPROCESSING,
        1000L);

    verify(sourceTopicManager).updateTopicRetention(PUB_SUB_TOPIC_REPOSITORY.getTopic(storeName + "_v5"), 1000L);
    verify(sourceTopicManager).updateTopicRetention(
        PUB_SUB_TOPIC_REPOSITORY.getTopic(Version.composeStreamReprocessingTopic(storeName, 5)),
        1000L);
  }

  @Test
  public void testTruncateSourceFabricBatchTopicsAfterVersionCreationFailureSwallowsErrors() {
    VeniceHelixAdmin admin = mockAdminForSourceFabricTruncation();
    TopicManager sourceTopicManager = mock(TopicManager.class);
    PubSubTopic versionTopic = PUB_SUB_TOPIC_REPOSITORY.getTopic(storeName + "_v5");
    PubSubTopic streamReprocessingTopic =
        PUB_SUB_TOPIC_REPOSITORY.getTopic(Version.composeStreamReprocessingTopic(storeName, 5));
    doThrow(new PubSubTopicDoesNotExistException(versionTopic)).when(sourceTopicManager)
        .updateTopicRetention(versionTopic, 1000L);
    doThrow(new VeniceException("timeout")).when(sourceTopicManager)
        .updateTopicRetention(streamReprocessingTopic, 1000L);
    Version version = new VersionImpl(storeName, 5, "pushJobId");

    // Must not throw so the original version creation failure is surfaced to the caller.
    admin.truncateSourceFabricBatchTopicsAfterVersionCreationFailure(
        sourceTopicManager,
        version,
        PushType.STREAM_REPROCESSING,
        1000L);

    verify(sourceTopicManager).updateTopicRetention(versionTopic, 1000L);
    verify(sourceTopicManager).updateTopicRetention(streamReprocessingTopic, 1000L);
  }
}
