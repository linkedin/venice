package com.linkedin.venice.controller;

import static com.linkedin.venice.controller.VeniceHelixAdmin.VERSION_ID_UNSET;
import static com.linkedin.venice.controller.kafka.consumer.AdminConsumptionTask.IGNORED_CURRENT_VERSION;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.EXTERNAL_STORAGE_READ_MODE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.REGIONS_FILTER;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.STORAGE_MODE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.WRITE_QUOTA_ENABLED;
import static com.linkedin.venice.meta.BufferReplayPolicy.REWIND_FROM_SOP;
import static com.linkedin.venice.meta.HybridStoreConfigImpl.DEFAULT_HYBRID_TIME_LAG_THRESHOLD;
import static com.linkedin.venice.meta.Version.DEFAULT_RT_VERSION_NUMBER;
import static com.linkedin.venice.meta.Version.VERSION_SEPARATOR;
import static com.linkedin.venice.meta.VersionStatus.KILLED;
import static com.linkedin.venice.meta.VersionStatus.ONLINE;
import static com.linkedin.venice.meta.VersionStatus.PUSHED;
import static com.linkedin.venice.meta.VersionStatus.ROLLED_BACK;
import static com.linkedin.venice.meta.VersionStatus.STARTED;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.common.VeniceSystemStoreUtils;
import com.linkedin.venice.compression.CompressionStrategy;
import com.linkedin.venice.controller.kafka.AdminTopicUtils;
import com.linkedin.venice.controller.kafka.consumer.AdminConsumerService;
import com.linkedin.venice.controller.kafka.consumer.AdminConsumptionTask;
import com.linkedin.venice.controller.kafka.consumer.AdminMetadata;
import com.linkedin.venice.controller.kafka.protocol.admin.AddVersion;
import com.linkedin.venice.controller.kafka.protocol.admin.AdminOperation;
import com.linkedin.venice.controller.kafka.protocol.admin.DeleteOldVersion;
import com.linkedin.venice.controller.kafka.protocol.admin.DeleteStore;
import com.linkedin.venice.controller.kafka.protocol.admin.DisableStoreRead;
import com.linkedin.venice.controller.kafka.protocol.admin.ETLStoreConfigRecord;
import com.linkedin.venice.controller.kafka.protocol.admin.EnableStoreRead;
import com.linkedin.venice.controller.kafka.protocol.admin.KillOfflinePushJob;
import com.linkedin.venice.controller.kafka.protocol.admin.PauseStore;
import com.linkedin.venice.controller.kafka.protocol.admin.ResumeStore;
import com.linkedin.venice.controller.kafka.protocol.admin.StoreCreation;
import com.linkedin.venice.controller.kafka.protocol.admin.UpdateStore;
import com.linkedin.venice.controller.kafka.protocol.enums.AdminMessageType;
import com.linkedin.venice.controller.kafka.protocol.serializer.AdminOperationSerializer;
import com.linkedin.venice.controller.lingeringjob.LingeringStoreVersionChecker;
import com.linkedin.venice.controller.stats.VeniceAdminStats;
import com.linkedin.venice.controllerapi.AdminTopicMetadataResponse;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.ControllerResponse;
import com.linkedin.venice.controllerapi.JobStatusQueryResponse;
import com.linkedin.venice.controllerapi.LiveStorageNodeCountResponse;
import com.linkedin.venice.controllerapi.MultiStoreStatusResponse;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.exceptions.AdminMessageConsumptionTimeoutException;
import com.linkedin.venice.exceptions.AdminMessageTooLargeException;
import com.linkedin.venice.exceptions.ConcurrentBatchPushException;
import com.linkedin.venice.exceptions.ConfigurationException;
import com.linkedin.venice.exceptions.ErrorType;
import com.linkedin.venice.exceptions.MetaSystemStoreDisabledException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceHttpException;
import com.linkedin.venice.exceptions.VeniceNoStoreException;
import com.linkedin.venice.exceptions.VeniceStoreAlreadyExistsException;
import com.linkedin.venice.exceptions.VeniceUnsupportedOperationException;
import com.linkedin.venice.helix.HelixReadWriteStoreRepository;
import com.linkedin.venice.meta.BufferReplayPolicy;
import com.linkedin.venice.meta.DegradedDcInfo;
import com.linkedin.venice.meta.ExternalStorageReadMode;
import com.linkedin.venice.meta.HybridStoreConfigImpl;
import com.linkedin.venice.meta.IngestionPauseMode;
import com.linkedin.venice.meta.MaterializedViewParameters;
import com.linkedin.venice.meta.OfflinePushStrategy;
import com.linkedin.venice.meta.PersistenceType;
import com.linkedin.venice.meta.ReadStrategy;
import com.linkedin.venice.meta.ReadWriteStoreRepository;
import com.linkedin.venice.meta.RegionPushDetails;
import com.linkedin.venice.meta.RoutingStrategy;
import com.linkedin.venice.meta.StorageMode;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.meta.StoreVersionInfo;
import com.linkedin.venice.meta.VeniceETLStrategy;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionImpl;
import com.linkedin.venice.meta.VersionStatus;
import com.linkedin.venice.meta.VersionStorageModeUpdateReason;
import com.linkedin.venice.meta.ViewConfigImpl;
import com.linkedin.venice.meta.ZKStore;
import com.linkedin.venice.partitioner.InvalidKeySchemaPartitioner;
import com.linkedin.venice.pubsub.adapter.SimplePubSubProduceResultImpl;
import com.linkedin.venice.pubsub.api.PubSubPosition;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.pushmonitor.ExecutionStatus;
import com.linkedin.venice.pushmonitor.OfflinePushStatus;
import com.linkedin.venice.pushmonitor.PartitionStatus;
import com.linkedin.venice.pushmonitor.StatusSnapshot;
import com.linkedin.venice.serialization.avro.InternalAvroSpecificSerializer;
import com.linkedin.venice.status.protocol.PushJobDetails;
import com.linkedin.venice.status.protocol.PushJobStatusRecordKey;
import com.linkedin.venice.utils.DataProviderUtils;
import com.linkedin.venice.utils.InMemoryLogAppender;
import com.linkedin.venice.utils.Pair;
import com.linkedin.venice.utils.TestMockTime;
import com.linkedin.venice.utils.TestUtils;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.concurrent.VeniceConcurrentHashMap;
import com.linkedin.venice.utils.locks.ClusterLockManager;
import com.linkedin.venice.views.MaterializedView;
import com.linkedin.venice.writer.VeniceWriter;
import io.tehuti.metrics.MetricsRepository;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.http.HttpStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class TestVeniceParentHelixAdmin extends AbstractTestVeniceParentHelixAdmin {
  String storeName = Utils.getUniqueString("test_store");
  static final int NUM_REGIONS = 3;
  static final long LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION =
      AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION;
  private static final String PUB_SUB_ENCRYPTION_KEY_URN = "keyUrn:abc";
  private static final String PUB_SUB_ENCRYPTION_PUSH_JOB_ID = "pub-sub-encryption-push";
  private static final long PUSH_RETRY_COOLDOWN_MS = TimeUnit.MINUTES.toMillis(10);
  private static final long PUSH_ATTEMPT_TIME_MS = 1_000_000;

  @BeforeMethod
  public void setupTestCase() {
    setupInternalMocks();
    initializeParentAdmin(Optional.empty(), Optional.empty());
  }

  private TestMockTime enablePushRetryCooldown() {
    TestMockTime mockTime = new TestMockTime(PUSH_ATTEMPT_TIME_MS);
    parentAdmin.setTimer(mockTime);
    doReturn(PUSH_RETRY_COOLDOWN_MS).when(config).getPushRetryCooldownMs();
    return mockTime;
  }

  @AfterMethod
  public void cleanupTestCase() {
    super.cleanupTestCase();
  }

  @DataProvider(name = "validPubSubEncryptionKeyConfigurations")
  public Object[][] validPubSubEncryptionKeyConfigurations() {
    return new Object[][] { { storeName, false, "" }, { storeName, true, PUB_SUB_ENCRYPTION_KEY_URN },
        { VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName), true, "" } };
  }

  @Test(dataProvider = "validPubSubEncryptionKeyConfigurations")
  public void testAddVersionAndTopicOnlyAcceptsValidPubSubEncryptionKeyConfiguration(
      String testStoreName,
      boolean encryptionEnabled,
      String keyUrn) {
    Store testStore = createPubSubEncryptionTestStore(testStoreName, encryptionEnabled, keyUrn);
    if (VeniceSystemStoreType.getSystemStoreType(testStoreName) == VeniceSystemStoreType.META_STORE) {
      stubSingleEnabledMetadataSource();
    }
    doReturn(testStore).when(internalAdmin).getStore(clusterName, testStoreName);
    Version newVersion = new VersionImpl(testStoreName, 1, PUB_SUB_ENCRYPTION_PUSH_JOB_ID);
    doReturn(new Pair<>(false, newVersion)).when(internalAdmin)
        .addVersionAndTopicOnly(
            anyString(),
            anyString(),
            anyString(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean(),
            anyBoolean(),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            anyInt(),
            any(),
            anyBoolean(),
            any(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean());

    Version result = parentAdmin.addVersionAndTopicOnly(
        clusterName,
        testStoreName,
        PUB_SUB_ENCRYPTION_PUSH_JOB_ID,
        VERSION_ID_UNSET,
        1,
        1,
        Version.PushType.BATCH,
        true,
        false,
        null,
        Optional.empty(),
        -1,
        -1,
        Optional.empty(),
        false,
        null,
        -1,
        DEFAULT_RT_VERSION_NUMBER,
        -1,
        false);

    assertSame(result, newVersion);
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testAddVersionOnlyPreservesIncrementalPushAndSerializesMetadata(boolean metadata) {
    String testStoreName = metadata ? VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName) : storeName;
    Version.PushType pushType = metadata ? Version.PushType.BATCH : Version.PushType.INCREMENTAL;
    Store testStore = createPubSubEncryptionTestStore(testStoreName, true, "");
    doReturn(testStore).when(internalAdmin).getStore(clusterName, testStoreName);
    Version version = new VersionImpl(testStoreName, 1, PUB_SUB_ENCRYPTION_PUSH_JOB_ID);
    doReturn(version).when(internalAdmin)
        .addVersionOnly(
            clusterName,
            testStoreName,
            PUB_SUB_ENCRYPTION_PUSH_JOB_ID,
            1,
            1,
            pushType,
            "remote-kafka-bootstrap-server",
            -1,
            -1,
            1,
            testStore.getLargestUsedRTVersionNumber());

    VeniceParentHelixAdmin admin = spy(parentAdmin);
    doReturn(1).when(admin).getRmdVersionID(testStoreName, clusterName);
    doNothing().when(admin).acquireAdminMessageLock(clusterName, testStoreName);
    doNothing().when(admin).releaseAdminMessageLock(clusterName, testStoreName);
    doNothing().when(admin)
        .sendAddVersionAdminMessage(
            clusterName,
            testStoreName,
            PUB_SUB_ENCRYPTION_PUSH_JOB_ID,
            version,
            1,
            pushType,
            null,
            -1,
            testStore.getLargestUsedRTVersionNumber());

    admin.addVersionAndStartIngestion(
        clusterName,
        testStoreName,
        PUB_SUB_ENCRYPTION_PUSH_JOB_ID,
        1,
        1,
        pushType,
        "remote-kafka-bootstrap-server",
        -1,
        -1,
        -1,
        false,
        -1,
        -1);

    InOrder operations = org.mockito.Mockito.inOrder(admin, internalAdmin);
    if (metadata) {
      operations.verify(admin).acquireAdminMessageLock(clusterName, testStoreName);
    }
    operations.verify(internalAdmin)
        .addVersionOnly(
            clusterName,
            testStoreName,
            PUB_SUB_ENCRYPTION_PUSH_JOB_ID,
            1,
            1,
            pushType,
            "remote-kafka-bootstrap-server",
            -1,
            -1,
            1,
            testStore.getLargestUsedRTVersionNumber());
    if (!metadata) {
      operations.verify(admin).acquireAdminMessageLock(clusterName, testStoreName);
    }
    operations.verify(admin)
        .sendAddVersionAdminMessage(
            clusterName,
            testStoreName,
            PUB_SUB_ENCRYPTION_PUSH_JOB_ID,
            version,
            1,
            pushType,
            null,
            -1,
            testStore.getLargestUsedRTVersionNumber());
    operations.verify(admin).releaseAdminMessageLock(clusterName, testStoreName);
  }

  private Store createPubSubEncryptionTestStore(
      String testStoreName,
      boolean encryptionEnabled,
      String pubSubEncryptionKeyUrn) {
    Store testStore = TestUtils.createTestStore(testStoreName, "test_owner", System.currentTimeMillis());
    testStore.setEncryptionEnabled(encryptionEnabled);
    testStore.setPubSubEncryptionKeyUrn(pubSubEncryptionKeyUrn);
    return testStore;
  }

  @Test
  public void testSendPushJobDetailsToChildRegions() {
    parentAdmin.initStorageCluster(clusterName);
    PushJobStatusRecordKey key = new PushJobStatusRecordKey();
    key.versionNumber = 1;
    key.storeName = "abc";
    PushJobDetails value = new PushJobDetails();
    doCallRealMethod().when(internalAdmin).sendPushJobDetails(any(), any());
    ControllerClient controllerClient = mock(ControllerClient.class);
    ControllerResponse controllerResponse = mock(ControllerResponse.class);
    when(controllerResponse.isError()).thenReturn(false);
    doReturn(controllerResponse).when(controllerClient).sendPushJobDetails(anyString(), anyInt(), any(byte[].class));
    Assert.assertNotNull(controllerClient.sendPushJobDetails("abc", 1, "abc".getBytes()));
    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    controllerClientMap.put("test-region", controllerClient);
    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(anyString());
    doReturn(true).when(internalAdmin).isParent();
    InternalAvroSpecificSerializer<PushJobDetails> pushJobDetailsInternalAvroSpecificSerializer =
        mock(InternalAvroSpecificSerializer.class);
    doReturn("abc".getBytes()).when(pushJobDetailsInternalAvroSpecificSerializer).serialize(any(), any());
    doReturn(pushJobDetailsInternalAvroSpecificSerializer).when(internalAdmin).getPushJobDetailsSerializer();
    doReturn("test-cluster").when(internalAdmin).getPushJobStatusStoreClusterName();
    parentAdmin.sendPushJobDetails(key, value);
    verify(internalAdmin, atLeast(1)).sendPushJobDetails(key, value);
    // Parent does not write push job details to parent region RT anymore.
    verify(internalAdmin, never()).sendPushJobDetailsToLocalRT(any(), any());
    verify(controllerClient, atLeast(1)).sendPushJobDetails(anyString(), anyInt(), any());
    doReturn(controllerClients).when(internalAdmin).getControllerClientMap(any());

  }

  @Test
  public void testStartWithTopicExists() {
    parentAdmin.initStorageCluster(clusterName);
    verify(internalAdmin).getTopicManager();
    verify(topicManager, never()).createTopic(
        pubSubTopicRepository.getTopic(topicName),
        AdminTopicUtils.PARTITION_NUM_FOR_ADMIN_TOPIC,
        KAFKA_REPLICA_FACTOR,
        true,
        false,
        Optional.empty());
  }

  @Test
  public void testStartWhenTopicNotExists() {
    PubSubTopic pubSubTopic = pubSubTopicRepository.getTopic(topicName);
    doReturn(false).when(topicManager).containsTopicAndAllPartitionsAreOnline(pubSubTopic);
    parentAdmin.initStorageCluster(clusterName);
    verify(internalAdmin).getTopicManager();
    verify(topicManager).createTopic(
        pubSubTopic,
        AdminTopicUtils.PARTITION_NUM_FOR_ADMIN_TOPIC,
        KAFKA_REPLICA_FACTOR,
        true,
        false,
        Optional.empty());
  }

  /**
   * Partially stubbed class to verify async setup behavior.
   */
  private static class AsyncSetupMockVeniceParentHelixAdmin extends VeniceParentHelixAdmin {
    private Map<String, Store> systemStores = new VeniceConcurrentHashMap<>();

    public AsyncSetupMockVeniceParentHelixAdmin(
        VeniceHelixAdmin veniceHelixAdmin,
        VeniceControllerClusterConfig config) {
      super(veniceHelixAdmin, TestUtils.getMultiClusterConfigFromOneCluster(config), mock(MetricsRepository.class));
    }

    public boolean isAsyncSetupRunning(String clusterName) {
      return asyncSetupEnabledMap.get(clusterName);
    }

    @Override
    public void createStore(
        String clusterName,
        String storeName,
        String owner,
        String keySchema,
        String valueSchema,
        boolean isSystemStore) {
      if (!(VeniceSystemStoreUtils.isSystemStore(storeName) && isSystemStore)) {
        throw new VeniceException("Invalid store name and isSystemStore combination. Got store name: " + storeName);
      }
      if (systemStores.containsKey(storeName)) {
        // no op
        return;
      }
      Store newStore = new ZKStore(
          storeName,
          owner,
          System.currentTimeMillis(),
          PersistenceType.IN_MEMORY,
          RoutingStrategy.HASH,
          ReadStrategy.ANY_OF_ONLINE,
          OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
          1);
      systemStores.put(storeName, newStore);
    }

    @Override
    public Store getStore(String clusterName, String storeName) {
      if (!systemStores.containsKey(storeName)) {
        return null;
      }
      return systemStores.get(storeName).cloneStore();
    }

    @Override
    public void updateStore(String clusterName, String storeName, UpdateStoreQueryParams params) {
      Optional<Long> hybridRewindSeconds = params.getHybridRewindSeconds();
      Optional<Long> hybridOffsetLagThreshold = params.getHybridOffsetLagThreshold();
      Optional<Long> hybridTimeLagThreshold = params.getHybridTimeLagThreshold();
      Optional<BufferReplayPolicy> hybridBufferReplayPolicy = params.getHybridBufferReplayPolicy();

      if (!systemStores.containsKey(storeName)) {
        throw new VeniceNoStoreException("Cannot update store " + storeName + " because it's missing.");
      }
      if (hybridRewindSeconds.isPresent() && hybridOffsetLagThreshold.isPresent()) {
        final long finalHybridTimeLagThreshold = hybridTimeLagThreshold.orElse(DEFAULT_HYBRID_TIME_LAG_THRESHOLD);
        final BufferReplayPolicy finalHybridBufferReplayPolicy =
            hybridBufferReplayPolicy.orElse(BufferReplayPolicy.REWIND_FROM_EOP);
        systemStores.get(storeName)
            .setHybridStoreConfig(
                new HybridStoreConfigImpl(
                    hybridRewindSeconds.get(),
                    hybridOffsetLagThreshold.get(),
                    finalHybridTimeLagThreshold,
                    finalHybridBufferReplayPolicy));
      }
    }

    @Override
    public Version incrementVersionIdempotent(
        String clusterName,
        String storeName,
        String pushJobId,
        int numberOfPartition,
        int replicationFactor) {
      if (!systemStores.containsKey(storeName)) {
        throw new VeniceNoStoreException("Cannot add version to store " + storeName + " because it's missing.");
      }
      Version version = new VersionImpl(storeName, 1, "test-id");
      version.setReplicationFactor(replicationFactor);
      List<Version> versions = new ArrayList<>();
      versions.add(version);
      systemStores.get(storeName).setVersions(versions);
      return version;
    }
  }

  @DataProvider(name = "writeQuotaCreationValues")
  public Object[][] writeQuotaCreationValues() {
    return new Object[][] { { "test-store", false, true }, { "system-store", true, false },
        { VeniceSystemStoreType.META_STORE.getSystemStoreName("test-store"), false, false } };
  }

  @Test(dataProvider = "writeQuotaCreationValues")
  public void testAddStore(String storeName, boolean isSystemStore, boolean expectedWriteQuotaEnabled) {

    parentAdmin.initStorageCluster(clusterName);

    String owner = "test-owner";
    String keySchemaStr = "\"string\"";
    String valueSchemaStr = "\"string\"";

    // To support the store update during store creation.
    Store store = TestUtils.createTestStore(storeName, owner, System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    parentAdmin.createStore(clusterName, storeName, owner, keySchemaStr, valueSchemaStr, isSystemStore);

    verify(internalAdmin)
        .checkPreConditionForCreateStore(clusterName, storeName, keySchemaStr, valueSchemaStr, isSystemStore, false);
    verify(veniceWriter, times(2)).put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter, times(2)).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getAllValues().get(0);
    byte[] valueBytes = valueCaptor.getAllValues().get(0);
    int schemaId = schemaCaptor.getAllValues().get(0);
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.STORE_CREATION.getValue());

    StoreCreation storeCreationMessage = (StoreCreation) adminMessage.payloadUnion;
    assertEquals(storeCreationMessage.clusterName.toString(), clusterName);
    assertEquals(storeCreationMessage.storeName.toString(), storeName);
    assertEquals(storeCreationMessage.owner.toString(), owner);
    assertEquals(storeCreationMessage.keySchema.definition.toString(), keySchemaStr);
    assertEquals(storeCreationMessage.valueSchema.definition.toString(), valueSchemaStr);
    assertEquals(storeCreationMessage.writeQuotaEnabled, false);

    AdminOperation followUp = adminOperationSerializer
        .deserialize(ByteBuffer.wrap(valueCaptor.getAllValues().get(1)), schemaCaptor.getAllValues().get(1));
    assertEquals(followUp.operationType, AdminMessageType.UPDATE_STORE.getValue());
    UpdateStore update = (UpdateStore) followUp.payloadUnion;
    assertTrue(update.storageNodeReadQuotaEnabled);
    assertEquals(update.writeQuotaEnabled, expectedWriteQuotaEnabled);
    assertEquals(
        update.updatedConfigsList.stream().anyMatch(config -> WRITE_QUOTA_ENABLED.contentEquals(config)),
        expectedWriteQuotaEnabled);
  }

  @Test
  public void testCreateStoreForMultiCluster() {
    String secondCluster = "testCreateStoreForMultiCluster";
    VeniceControllerClusterConfig configForSecondCluster = mockConfig(secondCluster);
    mockResources(configForSecondCluster, secondCluster);
    Map<String, VeniceControllerClusterConfig> configMap = new HashMap<>();
    configMap.put(clusterName, config);
    configMap.put(secondCluster, configForSecondCluster);
    parentAdmin = new VeniceParentHelixAdmin(
        internalAdmin,
        new VeniceControllerMultiClusterConfig(configMap),
        mock(MetricsRepository.class));
    Map<String, VeniceWriter> writerMap = new HashMap<>();
    for (String cluster: configMap.keySet()) {
      ControllerClient mockControllerClient = mock(ControllerClient.class);
      doReturn(new ControllerResponse()).when(mockControllerClient).checkResourceCleanupForStoreCreation(anyString());
      doReturn(internalAdmin.getHelixVeniceClusterResources(clusterName)).when(internalAdmin)
          .getHelixVeniceClusterResources(cluster);

      parentAdmin.getAdminCommandExecutionTracker(cluster)
          .get()
          .getFabricToControllerClientsMap()
          .put("test-fabric", mockControllerClient);
      VeniceWriter veniceWriter = mock(VeniceWriter.class);
      // Need to bypass VeniceWriter initialization
      parentAdmin.setVeniceWriterForCluster(cluster, veniceWriter);
      writerMap.put(cluster, veniceWriter);
      parentAdmin.initStorageCluster(cluster);
    }

    for (String cluster: configMap.keySet()) {
      String adminTopic = AdminTopicUtils.getTopicNameFromClusterName(cluster);

      VeniceWriter veniceWriter = writerMap.get(cluster);

      String storeName = "test-store-" + cluster;
      String owner = "test-owner-" + cluster;
      String keySchemaStr = "\"string\"";
      String valueSchemaStr = "\"string\"";
      when(veniceWriter.put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any()))
          .then(invocation -> {
            // Once we send message to topic through venice writer, return offset 1
            CompletableFuture future = mock(CompletableFuture.class);
            doReturn(new SimplePubSubProduceResultImpl(adminTopic, partitionId, mock(PubSubPosition.class), -1))
                .when(future)
                .get();
            return future;
          });

      // To support the store update during store creation.
      Store store = TestUtils.createTestStore(storeName, owner, System.currentTimeMillis());
      doReturn(store).when(internalAdmin).getStore(cluster, storeName);

      parentAdmin.createStore(cluster, storeName, owner, keySchemaStr, valueSchemaStr);

      verify(internalAdmin)
          .checkPreConditionForCreateStore(cluster, storeName, keySchemaStr, valueSchemaStr, false, false);
      verify(veniceWriter, times(2)).put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());
      ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
      ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
      ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
      verify(veniceWriter, times(2)).put(
          keyCaptor.capture(),
          valueCaptor.capture(),
          schemaCaptor.capture(),
          any(),
          any(),
          anyLong(),
          any(),
          any(),
          any(),
          any());
      byte[] keyBytes = keyCaptor.getAllValues().get(0);
      byte[] valueBytes = valueCaptor.getAllValues().get(0);
      int schemaId = schemaCaptor.getAllValues().get(0);
      assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
      assertEquals(keyBytes.length, 0);
      AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
      assertEquals(adminMessage.operationType, AdminMessageType.STORE_CREATION.getValue());
      StoreCreation storeCreationMessage = (StoreCreation) adminMessage.payloadUnion;
      assertEquals(storeCreationMessage.clusterName.toString(), cluster);
      assertEquals(storeCreationMessage.storeName.toString(), storeName);
      assertEquals(storeCreationMessage.owner.toString(), owner);
      assertEquals(storeCreationMessage.keySchema.definition.toString(), keySchemaStr);
      assertEquals(storeCreationMessage.valueSchema.definition.toString(), valueSchemaStr);
    }

  }

  @Test
  public void testCreateStoreWhenExists() {
    String storeName = "test-store";
    String owner = "test-owner";
    String keySchemaStr = "\"string\"";
    String valueSchemaStr = "\"string\"";
    doThrow(new VeniceStoreAlreadyExistsException(storeName, clusterName)).when(internalAdmin)
        .checkPreConditionForCreateStore(clusterName, storeName, keySchemaStr, valueSchemaStr, false, false);

    parentAdmin.initStorageCluster(clusterName);

    assertThrows(
        VeniceStoreAlreadyExistsException.class,
        () -> parentAdmin.createStore(clusterName, storeName, owner, keySchemaStr, valueSchemaStr));
  }

  @Test
  public void testCreateStoreWhenLastExceptionIsNotNull() {
    String storeName = "test-store";
    when(internalAdmin.getLastExceptionForStore(clusterName, storeName)).thenReturn(null)
        .thenReturn(null)
        .thenReturn(new VeniceException("mock exception"));

    String owner = "test-owner";
    String keySchemaStr = "\"string\"";
    String valueSchemaStr = "\"string\"";
    parentAdmin.initStorageCluster(clusterName);
    // To support the store update during store creation.
    Store store = TestUtils.createTestStore(storeName, owner, System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.createStore(clusterName, storeName, owner, keySchemaStr, valueSchemaStr);

    // Add store again now with an existing exception
    assertThrows(
        VeniceException.class,
        () -> parentAdmin.createStore(clusterName, storeName, owner, keySchemaStr, valueSchemaStr));
  }

  /**
   * Reproduces the admin-topic exec-id leak scenario: an oversized admin message must be rejected
   * BEFORE allocating an execution id, otherwise the id is consumed but no record is produced,
   * leaving a gap that stalls every controller's AdminConsumptionTask with a MissingDataException.
   */
  @Test
  public void testOversizedAdminMessageRejectedBeforeExecutionIdAllocated() {
    parentAdmin.initStorageCluster(clusterName);

    String storeName = "test-store-oversize";
    String owner = "test-owner";
    String keySchemaStr = "\"string\"";
    /* Build a valid Avro record schema whose JSON exceeds the admin payload cap. */
    StringBuilder bigSchemaBuilder = new StringBuilder(1_200_000);
    bigSchemaBuilder.append("{\"type\":\"record\",\"name\":\"BigRecord\",\"fields\":[");
    int fieldCount = 32_000;
    for (int i = 0; i < fieldCount; i++) {
      if (i > 0) {
        bigSchemaBuilder.append(",");
      }
      bigSchemaBuilder.append("{\"name\":\"f").append(i).append("\",\"type\":\"string\"}");
    }
    bigSchemaBuilder.append("]}");
    String valueSchemaStr = bigSchemaBuilder.toString();
    assertTrue(
        valueSchemaStr.length() > AdminTopicUtils.MAX_ADMIN_MESSAGE_PAYLOAD_SIZE_BYTES,
        "Test setup: generated schema length (" + valueSchemaStr.length() + ") must exceed the admin payload cap ("
            + AdminTopicUtils.MAX_ADMIN_MESSAGE_PAYLOAD_SIZE_BYTES + ")");

    Store store = TestUtils.createTestStore(storeName, owner, System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    AdminMessageTooLargeException e = expectThrows(
        AdminMessageTooLargeException.class,
        () -> parentAdmin.createStore(clusterName, storeName, owner, keySchemaStr, valueSchemaStr));
    assertTrue(
        e.getMessage().contains("Admin message too large for admin topic"),
        "Expected size-rejection message, got: " + e.getMessage());
    assertEquals(e.getHttpStatusCode(), HttpStatus.SC_REQUEST_TOO_LONG, "Expected HTTP 413 from typed exception");

    verify(veniceWriter, never()).put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());

    /*
     * The actual leak-prevention assertion: incrementAndGetExecutionId was never called, so the ZK
     * exec-id counter cannot have advanced.
     */
    verify(internalAdmin.getExecutionIdAccessor(), never()).incrementAndGetExecutionId(clusterName);
  }

  @Test
  public void testSetStorePartitionCount() {
    String storeName = "test-store";
    when(internalAdmin.getLastExceptionForStore(clusterName, storeName)).thenReturn(null);

    String owner = "test-owner";
    String keySchemaStr = "\"string\"";
    String valueSchemaStr = "\"string\"";
    parentAdmin.initStorageCluster(clusterName);
    // To support the store update during store creation.
    Store store = TestUtils.createTestStore(storeName, owner, System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.createStore(clusterName, storeName, owner, keySchemaStr, valueSchemaStr);
    parentAdmin.setStorePartitionCount(clusterName, storeName, MAX_PARTITION_NUM);
    assertThrows(
        ConfigurationException.class,
        () -> parentAdmin.setStorePartitionCount(clusterName, storeName, MAX_PARTITION_NUM + 1));
    assertThrows(ConfigurationException.class, () -> parentAdmin.setStorePartitionCount(clusterName, storeName, -1));
  }

  @Test
  public void testDisableStoreRead() {

    String storeName = "test-store";
    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.setStoreReadability(clusterName, storeName, false);

    verify(internalAdmin).checkPreConditionForUpdateStoreMetadata(clusterName, storeName);
    verify(veniceWriter).put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getValue();
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.DISABLE_STORE_READ.getValue());

    DisableStoreRead disableStoreRead = (DisableStoreRead) adminMessage.payloadUnion;
    assertEquals(disableStoreRead.clusterName.toString(), clusterName);
    assertEquals(disableStoreRead.storeName.toString(), storeName);
  }

  @Test
  public void testDisableStoreWrite() {

    String storeName = "test-store";
    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.setStoreWriteability(clusterName, storeName, false);

    verify(internalAdmin).checkPreConditionForUpdateStoreMetadata(clusterName, storeName);
    verify(veniceWriter).put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getValue();
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.DISABLE_STORE_WRITE.getValue());

    PauseStore pauseStore = (PauseStore) adminMessage.payloadUnion;
    assertEquals(pauseStore.clusterName.toString(), clusterName);
    assertEquals(pauseStore.storeName.toString(), storeName);
  }

  @Test
  public void testDisableStoreWriteWhenStoreDoesNotExist() {
    String storeName = "test-store";
    doThrow(new VeniceNoStoreException(storeName)).when(internalAdmin)
        .checkPreConditionForUpdateStoreMetadata(clusterName, storeName);

    parentAdmin.initStorageCluster(clusterName);
    assertThrows(VeniceNoStoreException.class, () -> parentAdmin.setStoreWriteability(clusterName, storeName, false));
  }

  @Test
  public void testEnableStoreRead() {

    String storeName = "test-store";
    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.setStoreReadability(clusterName, storeName, true);

    verify(internalAdmin).checkPreConditionForUpdateStoreMetadata(clusterName, storeName);
    verify(veniceWriter).put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getValue();
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.ENABLE_STORE_READ.getValue());

    EnableStoreRead enableStoreRead = (EnableStoreRead) adminMessage.payloadUnion;
    assertEquals(enableStoreRead.clusterName.toString(), clusterName);
    assertEquals(enableStoreRead.storeName.toString(), storeName);
  }

  @Test
  public void testEnableStoreWrite() {
    String storeName = "test-store";
    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.setStoreWriteability(clusterName, storeName, true);

    verify(internalAdmin).checkPreConditionForUpdateStoreMetadata(clusterName, storeName);
    verify(veniceWriter).put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getValue();
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.ENABLE_STORE_WRITE.getValue());

    ResumeStore resumeStore = (ResumeStore) adminMessage.payloadUnion;
    assertEquals(resumeStore.clusterName.toString(), clusterName);
    assertEquals(resumeStore.storeName.toString(), storeName);
  }

  @Test
  public void testKillOfflinePushJob() {
    PubSubTopic pubSubTopic = pubSubTopicRepository.getTopic("test_store_v1");
    doReturn(new HashSet<>(Arrays.asList(pubSubTopic))).when(topicManager).listTopics();

    Store store = mock(Store.class);
    doReturn(store).when(internalAdmin).getStore(clusterName, pubSubTopic.getStoreName());

    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.killOfflinePush(clusterName, pubSubTopic.getName(), false);

    verify(internalAdmin).checkPreConditionForKillOfflinePush(clusterName, pubSubTopic.getName());
    verify(veniceWriter).put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getValue();
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.KILL_OFFLINE_PUSH_JOB.getValue());

    KillOfflinePushJob killJob = (KillOfflinePushJob) adminMessage.payloadUnion;
    assertEquals(killJob.clusterName.toString(), clusterName);
    assertEquals(killJob.kafkaTopic.toString(), pubSubTopic.getName());
  }

  @Test
  public void testIdempotentIncrementVersionWhenNoPreviousTopics() {
    String pushJobId = Utils.getUniqueString("push_job_id");
    doReturn(new Pair<>(true, new VersionImpl(storeName, 1, pushJobId))).when(internalAdmin)
        .addVersionAndTopicOnly(
            clusterName,
            storeName,
            pushJobId,
            VERSION_ID_UNSET,
            1,
            1,
            true,
            false,
            Version.PushType.BATCH,
            null,
            null,
            Optional.empty(),
            -1,
            -1,
            0,
            Optional.empty(),
            false,
            null,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(0).when(store).getLargestUsedRTVersionNumber();
    try (PartialMockVeniceParentHelixAdmin partialMockParentAdmin =
        new PartialMockVeniceParentHelixAdmin(internalAdmin, config)) {
      VeniceWriter veniceWriter = mock(VeniceWriter.class);
      partialMockParentAdmin.setVeniceWriterForCluster(clusterName, veniceWriter);

      doReturn(
          CompletableFuture.completedFuture(
              new SimplePubSubProduceResultImpl(topicName, partitionId, mock(PubSubPosition.class), -1)))
          .when(veniceWriter)
          .put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());
      partialMockParentAdmin.incrementVersionIdempotent(clusterName, storeName, pushJobId, 1, 1);
      verify(internalAdmin).addVersionAndTopicOnly(
          clusterName,
          storeName,
          pushJobId,
          VERSION_ID_UNSET,
          1,
          1,
          true,
          false,
          Version.PushType.BATCH,
          null,
          null,
          Optional.empty(),
          -1,
          -1,
          0,
          Optional.empty(),
          false,
          null,
          -1,
          DEFAULT_RT_VERSION_NUMBER,
          -1,
          false);
    }
  }

  /**
   * This class is used to assist unit test for {@link VeniceParentHelixAdmin#incrementVersionIdempotent(String, String, String, int, int)}
   * to mock various offline job status.
   */
  private static class PartialMockVeniceParentHelixAdmin extends VeniceParentHelixAdmin {
    private ExecutionStatus offlineJobStatus = ExecutionStatus.NOT_CREATED;

    /**
     * Key: store version
     * Value: True -> the corresponding push job is killed
     *        False -> the corresponding push job is still running
     */
    private Map<String, Boolean> storeVersionToKillJobStatus = new HashMap<>();

    public PartialMockVeniceParentHelixAdmin(VeniceHelixAdmin veniceHelixAdmin, VeniceControllerClusterConfig config) {
      super(veniceHelixAdmin, TestUtils.getMultiClusterConfigFromOneCluster(config), mock(MetricsRepository.class));
    }

    public void setOfflineJobStatus(ExecutionStatus executionStatus) {
      this.offlineJobStatus = executionStatus;
    }

    @Override
    public void killOfflinePush(String clusterName, String kafkaTopic, boolean isForcedKill) {
      storeVersionToKillJobStatus.put(kafkaTopic, true);
    }

    public boolean isJobKilled(String kafkaTopic) {
      if (storeVersionToKillJobStatus.containsKey(kafkaTopic)) {
        return storeVersionToKillJobStatus.get(kafkaTopic);
      }
      return false;
    }

    @Override
    public OfflinePushStatusInfo getOffLinePushStatus(String clusterName, String kafkaTopic) {
      return new OfflinePushStatusInfo(offlineJobStatus);
    }
  }

  @Test
  public void testIncrementVersionWhenPreviousTopicsExistAndOfflineJobIsStillRunning() {
    String storeName = Utils.getUniqueString("test_store");
    PubSubTopic previousKafkaTopic = pubSubTopicRepository.getTopic(storeName + "_v1");
    PubSubTopic unknownTopic = pubSubTopicRepository.getTopic("1unknown_topic_v1");
    doReturn(new HashSet<>(Arrays.asList(unknownTopic, previousKafkaTopic))).when(topicManager).listTopics();

    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);
    String pushJobId = "test_push_id";
    String pushJobId2 = "test_push_id2";
    store.addVersion(new VersionImpl(storeName, 1, pushJobId));
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(new StoreVersionInfo(store, store.getVersion(1))).when(internalAdmin)
        .waitVersion(eq(clusterName), eq(storeName), eq(1), any());

    try (PartialMockVeniceParentHelixAdmin partialMockParentAdmin =
        new PartialMockVeniceParentHelixAdmin(internalAdmin, config)) {
      partialMockParentAdmin.setOfflineJobStatus(ExecutionStatus.PROGRESS);

      assertThrows(
          VeniceException.class,
          () -> partialMockParentAdmin.incrementVersionIdempotent(clusterName, storeName, pushJobId2, 1, 1));
    }
  }

  @Test
  public void testIncrementVersionRejectedWhenIngestionIsPaused() {
    String storeName = Utils.getUniqueString("test_store");
    String pushJobId = "test_push_id";
    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);
    store.setIngestionPauseMode(IngestionPauseMode.ALL_VERSIONS);
    store.setIngestionPausedRegions(Arrays.asList("prod-lor1"));
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    try (PartialMockVeniceParentHelixAdmin partialMockParentAdmin =
        new PartialMockVeniceParentHelixAdmin(internalAdmin, config)) {
      VeniceHttpException ex = expectThrows(
          VeniceHttpException.class,
          () -> partialMockParentAdmin.incrementVersionIdempotent(clusterName, storeName, pushJobId, 1, 1));
      assertEquals(ex.getHttpStatusCode(), HttpStatus.SC_CONFLICT);
      assertTrue(
          String.valueOf(ex.getMessage()).contains("paused"),
          "Expected 'paused' in error message, got: " + ex.getMessage());
      assertTrue(
          String.valueOf(ex.getMessage()).contains("prod-lor1"),
          "Expected paused region in error message, got: " + ex.getMessage());
    }
  }

  @DataProvider(name = "version-creation-push-types")
  public Object[][] versionCreationPushTypes() {
    return new Object[][] { { Version.PushType.BATCH }, { Version.PushType.STREAM_REPROCESSING } };
  }

  @Test(dataProvider = "version-creation-push-types")
  public void testPushRetryCooldownRecordsFirstAttemptAndRejectsDifferentPushId(Version.PushType pushType) {
    String storeName = Utils.getUniqueString("test_store");
    TestMockTime mockTime = enablePushRetryCooldown();

    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "first-push", pushType);
    mockTime.addMilliseconds(1);

    VeniceHttpException exception = expectThrows(
        VeniceHttpException.class,
        () -> parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "second-push", pushType));

    assertEquals(exception.getHttpStatusCode(), HttpStatus.SC_TOO_MANY_REQUESTS);
    assertTrue(exception.getMessage().contains("Retry in " + (PUSH_RETRY_COOLDOWN_MS - 1) + " ms"));
    verify(adminStats).recordPushRetryCooldownRejection(pushType);
  }

  @Test
  public void testPushRetryCooldownSamePushIdDoesNotSlideTimestamp() {
    String storeName = Utils.getUniqueString("test_store");
    TestMockTime mockTime = enablePushRetryCooldown();

    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "first-push", Version.PushType.BATCH);
    mockTime.addMilliseconds(PUSH_RETRY_COOLDOWN_MS / 2);
    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "first-push", Version.PushType.BATCH);
    mockTime.addMilliseconds(PUSH_RETRY_COOLDOWN_MS / 2);
    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "second-push", Version.PushType.BATCH);

    verify(adminStats, never()).recordPushRetryCooldownRejection(Version.PushType.BATCH);
  }

  @Test
  public void testPushRetryCooldownRejectionDoesNotSlideWindow() {
    String storeName = Utils.getUniqueString("test_store");
    TestMockTime mockTime = enablePushRetryCooldown();

    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "first-push", Version.PushType.BATCH);
    mockTime.addMilliseconds(PUSH_RETRY_COOLDOWN_MS / 2);
    expectThrows(
        VeniceHttpException.class,
        () -> parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "rejected-push", Version.PushType.BATCH));
    mockTime.addMilliseconds(PUSH_RETRY_COOLDOWN_MS / 2);
    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "next-push", Version.PushType.BATCH);

    verify(adminStats).recordPushRetryCooldownRejection(Version.PushType.BATCH);
  }

  @Test
  public void testPushRetryCooldownExpiryBoundaryReplacesAttempt() {
    String storeName = Utils.getUniqueString("test_store");
    TestMockTime mockTime = enablePushRetryCooldown();

    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "first-push", Version.PushType.BATCH);
    mockTime.addMilliseconds(PUSH_RETRY_COOLDOWN_MS);
    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "second-push", Version.PushType.BATCH);

    verify(adminStats, never()).recordPushRetryCooldownRejection(Version.PushType.BATCH);
  }

  @DataProvider(name = "non-version-creation-push-types")
  public Object[][] nonVersionCreationPushTypes() {
    return new Object[][] { { Version.PushType.STREAM }, { Version.PushType.INCREMENTAL } };
  }

  @Test(dataProvider = "non-version-creation-push-types")
  public void testPushRetryCooldownBypassesNonVersionCreationPushTypes(Version.PushType pushType) {
    String storeName = Utils.getUniqueString("test_store");
    enablePushRetryCooldown();

    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "bypassed-push", pushType);
    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "batch-push", Version.PushType.BATCH);

    verify(adminStats, never()).recordPushRetryCooldownRejection(any());
  }

  @Test
  public void testPushRetryCooldownBypassesSystemStores() {
    enablePushRetryCooldown();
    String systemStoreName = VeniceSystemStoreUtils.getParticipantStoreNameForCluster(clusterName);

    parentAdmin.checkAndRecordPushAttempt(clusterName, systemStoreName, "first-push", Version.PushType.BATCH);
    parentAdmin.checkAndRecordPushAttempt(clusterName, systemStoreName, "second-push", Version.PushType.BATCH);

    verify(adminStats, never()).recordPushRetryCooldownRejection(any());
  }

  @Test
  public void testZeroPushRetryCooldownDoesNotRecordAttempt() {
    String storeName = Utils.getUniqueString("test_store");
    parentAdmin.setTimer(new TestMockTime(PUSH_ATTEMPT_TIME_MS));

    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "bypassed-push", Version.PushType.BATCH);
    doReturn(PUSH_RETRY_COOLDOWN_MS).when(config).getPushRetryCooldownMs();
    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "first-recorded-push", Version.PushType.BATCH);

    verify(adminStats, never()).recordPushRetryCooldownRejection(any());
  }

  @Test
  public void testPushRetryCooldownClearedOnSuccessfulJobCompletion() {
    String storeName = Utils.getUniqueString("test_store");
    TestMockTime mockTime = enablePushRetryCooldown();

    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "first-push", Version.PushType.BATCH);
    mockTime.addMilliseconds(1);

    // Simulate the first push job reaching a terminal COMPLETED status.
    doReturn(false).when(store).isIncrementalPushEnabled();
    doReturn(VersionStatus.STARTED).when(store).getVersionStatus(anyInt());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    Version version = mock(Version.class);
    doReturn(version).when(store).getVersion(1);
    doReturn(VersionStatus.CREATED).when(version).getStatus();
    doReturn(Version.PushType.BATCH).when(version).getPushType();
    doReturn("first-push").when(version).getPushJobId();

    Map<ExecutionStatus, ControllerClient> clientMap = getMockJobStatusQueryClient();
    Map<String, ControllerClient> completeMap = new HashMap<>();
    completeMap.put("cluster", clientMap.get(ExecutionStatus.COMPLETED));
    String kafkaTopic = Version.composeKafkaTopic(storeName, 1);
    parentAdmin.getOffLineJobStatus(clusterName, kafkaTopic, completeMap);

    // The successfully-completed push should release the cooldown slot immediately, so a different push ID is
    // admitted right away instead of waiting out the remainder of the 10-minute cooldown window.
    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "second-push", Version.PushType.BATCH);
    verify(adminStats, never()).recordPushRetryCooldownRejection(Version.PushType.BATCH);
  }

  @Test
  public void testPushRetryCooldownNotClearedByStaleSuccessNotification() {
    String storeName = Utils.getUniqueString("test_store");
    TestMockTime mockTime = enablePushRetryCooldown();

    // A later push is admitted first...
    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "first-push", Version.PushType.BATCH);
    mockTime.addMilliseconds(PUSH_RETRY_COOLDOWN_MS);
    parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "second-push", Version.PushType.BATCH);

    // ...then a stale COMPLETED notification for the earlier, already-superseded push ID arrives. It must not clear
    // the cooldown slot that is now tracking "second-push".
    doReturn(false).when(store).isIncrementalPushEnabled();
    doReturn(VersionStatus.STARTED).when(store).getVersionStatus(anyInt());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    Version version = mock(Version.class);
    doReturn(version).when(store).getVersion(1);
    doReturn(VersionStatus.CREATED).when(version).getStatus();
    doReturn(Version.PushType.BATCH).when(version).getPushType();
    doReturn("first-push").when(version).getPushJobId();

    Map<ExecutionStatus, ControllerClient> clientMap = getMockJobStatusQueryClient();
    Map<String, ControllerClient> completeMap = new HashMap<>();
    completeMap.put("cluster", clientMap.get(ExecutionStatus.COMPLETED));
    String kafkaTopic = Version.composeKafkaTopic(storeName, 1);
    parentAdmin.getOffLineJobStatus(clusterName, kafkaTopic, completeMap);

    mockTime.addMilliseconds(1);
    VeniceHttpException exception = expectThrows(
        VeniceHttpException.class,
        () -> parentAdmin.checkAndRecordPushAttempt(clusterName, storeName, "third-push", Version.PushType.BATCH));
    assertEquals(exception.getHttpStatusCode(), HttpStatus.SC_TOO_MANY_REQUESTS);
  }

  /**
   * Idempotent increment version should work because existing topic uses the same push ID as the request
   */
  @Test
  public void testIdempotentIncrementVersionWhenPreviousTopicsExistAndOfflineJobIsNotDoneForSamePushId() {
    String storeName = Utils.getUniqueString("test_store");
    String pushJobId = Utils.getUniqueString("push_job_id");
    PubSubTopic previousPubSubTopic = pubSubTopicRepository.getTopic(storeName + "_v1");
    doReturn(new HashSet<>(Arrays.asList(previousPubSubTopic))).when(topicManager).listTopics();
    Store store = spy(
        new ZKStore(
            storeName,
            "owner",
            System.currentTimeMillis(),
            PersistenceType.IN_MEMORY,
            RoutingStrategy.CONSISTENT_HASH,
            ReadStrategy.ANY_OF_ONLINE,
            OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
            1));
    Version version = new VersionImpl(storeName, 1, pushJobId);
    store.addVersion(version);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(version).when(store).getVersion(1);
    doReturn(new StoreVersionInfo(store, version)).when(internalAdmin)
        .waitVersion(eq(clusterName), eq(storeName), eq(version.getNumber()), any());
    try (PartialMockVeniceParentHelixAdmin partialMockParentAdmin =
        new PartialMockVeniceParentHelixAdmin(internalAdmin, config)) {
      partialMockParentAdmin.setOfflineJobStatus(ExecutionStatus.NEW);
      VeniceWriter veniceWriter = mock(VeniceWriter.class);
      partialMockParentAdmin.setVeniceWriterForCluster(clusterName, veniceWriter);
      doReturn(
          CompletableFuture.completedFuture(
              new SimplePubSubProduceResultImpl(topicName, partitionId, mock(PubSubPosition.class), -1)))
          .when(veniceWriter)
          .put(any(), any(), anyInt());
      Version newVersion = partialMockParentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          pushJobId,
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
      verify(internalAdmin, never()).addVersionAndTopicOnly(
          clusterName,
          storeName,
          pushJobId,
          VERSION_ID_UNSET,
          1,
          1,
          false,
          false,
          Version.PushType.BATCH,
          null,
          null,
          Optional.empty(),
          -1,
          -1,
          1,
          Optional.empty(),
          false,
          null,
          -1,
          DEFAULT_RT_VERSION_NUMBER,
          -1,
          false);
      assertEquals(newVersion, version);
    }
  }

  /**
   * Idempotent increment version should work because existing topic is truncated
   */
  @Test(expectedExceptions = ConcurrentBatchPushException.class)
  public void testIdempotentIncrementVersionWhenPreviousTopicsExistButTruncated() {
    String storeName = Utils.getUniqueString("test_store");
    String pushJobId = Utils.getUniqueString("push_job_id");
    Store store = new ZKStore(
        storeName,
        "owner",
        System.currentTimeMillis(),
        PersistenceType.IN_MEMORY,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);
    Version version = new VersionImpl(storeName, 1, pushJobId + "_different");
    store.addVersion(version);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(new Pair<>(true, new VersionImpl(storeName, 1, pushJobId))).when(internalAdmin)
        .addVersionAndTopicOnly(
            clusterName,
            storeName,
            pushJobId,
            VERSION_ID_UNSET,
            1,
            1,
            false,
            false,
            Version.PushType.BATCH,
            null,
            null,
            Optional.empty(),
            -1,
            -1,
            1,
            Optional.empty(),
            false,
            null,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false);
    try (PartialMockVeniceParentHelixAdmin partialMockParentAdmin =
        new PartialMockVeniceParentHelixAdmin(internalAdmin, config)) {
      partialMockParentAdmin.setOfflineJobStatus(ExecutionStatus.NEW);
      VeniceWriter veniceWriter = mock(VeniceWriter.class);
      partialMockParentAdmin.setVeniceWriterForCluster(clusterName, veniceWriter);
      doReturn(
          CompletableFuture.completedFuture(
              new SimplePubSubProduceResultImpl(topicName, partitionId, mock(PubSubPosition.class), -1)))
          .when(veniceWriter)
          .put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());
      partialMockParentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          pushJobId,
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    }
  }

  /**
   * Idempotent increment version should NOT work because existing topic uses different push ID than the request
   */
  @Test
  public void testIdempotentIncrementVersionWhenPreviousTopicsExistAndOfflineJobIsNotDoneForDifferentPushId() {
    String storeName = Utils.getUniqueString("test_store");
    String pushJobId = Utils.getUniqueString("push_job_id");
    PubSubTopic previousPubSubTopic = pubSubTopicRepository.getTopic(storeName + "_v1");
    doReturn(new HashSet<>(Arrays.asList(previousPubSubTopic))).when(topicManager).listTopics();
    Store store = new ZKStore(
        storeName,
        "owner",
        System.currentTimeMillis(),
        PersistenceType.IN_MEMORY,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);
    Version version = new VersionImpl(storeName, 1, Version.guidBasedDummyPushId());
    store.addVersion(version);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(new StoreVersionInfo(store, version)).when(internalAdmin)
        .waitVersion(eq(clusterName), eq(storeName), eq(version.getNumber()), any());
    try (PartialMockVeniceParentHelixAdmin partialMockParentAdmin =
        new PartialMockVeniceParentHelixAdmin(internalAdmin, config)) {
      partialMockParentAdmin.setOfflineJobStatus(ExecutionStatus.NEW);
      try {
        partialMockParentAdmin.incrementVersionIdempotent(clusterName, storeName, pushJobId, 1, 1);
      } catch (VeniceException e) {
        Assert.assertTrue(
            e.getMessage().contains(pushJobId),
            "Exception for topic exists when increment version should contain requested pushId");
      }
    }
  }

  @Test
  public void testIdempotentIncrementVersionPreviousTopicsDoNotExistVersionExistsForSamePushId() {
    String storeName = Utils.getUniqueString("test_store");
    String pushJobId = Utils.getUniqueString("push_job_id");
    Store store = new ZKStore(
        storeName,
        "owner",
        System.currentTimeMillis(),
        PersistenceType.IN_MEMORY,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);
    Version version = new VersionImpl(storeName, 1, pushJobId);
    store.addVersion(version);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(TimeUnit.MINUTES.toMillis(10)).when(config).getPushRetryCooldownMs();
    doReturn(new Pair<>(false, version)).when(internalAdmin)
        .addVersionAndTopicOnly(
            clusterName,
            storeName,
            pushJobId,
            VERSION_ID_UNSET,
            1,
            1,
            false,
            false,
            Version.PushType.BATCH,
            null,
            null,
            Optional.empty(),
            -1,
            -1,
            1,
            Optional.empty(),
            false,
            null,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false);
    try (PartialMockVeniceParentHelixAdmin partialMockParentAdmin =
        spy(new PartialMockVeniceParentHelixAdmin(internalAdmin, config))) {
      partialMockParentAdmin.setTimer(new TestMockTime(PUSH_ATTEMPT_TIME_MS));
      partialMockParentAdmin
          .checkAndRecordPushAttempt(clusterName, storeName, "different-push", Version.PushType.BATCH);
      Version newVersion = partialMockParentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          pushJobId,
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
      verify(partialMockParentAdmin, never()).sendAddVersionAdminMessage(
          clusterName,
          storeName,
          pushJobId,
          newVersion,
          1,
          Version.PushType.BATCH,
          null,
          -1,
          DEFAULT_RT_VERSION_NUMBER);
      assertEquals(newVersion.getNumber(), version.getNumber());
      verify(adminStats, never()).recordPushRetryCooldownRejection(Version.PushType.BATCH);
    }
  }

  @Test
  public void testIdempotentIncrementVersionWhenPreviousPushIsARepushAndIncomingPushIsABatchPush() {
    String storeName = Utils.getUniqueString("test-store");
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin mockInternalAdmin = mock(VeniceHelixAdmin.class);

    doReturn(mockInternalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();

    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);

    Version version = new VersionImpl(storeName, 1, Version.generateRePushId("test_push_id"));
    store.addVersion(version);
    doReturn(store).when(mockParentAdmin).getStore(clusterName, storeName);

    Map<String, VeniceControllerClusterConfig> configMap = new HashMap<>();
    configMap.put(clusterName, config);

    doReturn(
        (LingeringStoreVersionChecker) (
            store1,
            version1,
            time,
            controllerAdmin,
            requesterCert,
            identityParser) -> false)
        .when(mockParentAdmin)
        .getLingeringStoreVersionChecker();
    doReturn(mock(UserSystemStoreLifeCycleHelper.class)).when(mockParentAdmin).getSystemStoreLifeCycleHelper();
    doReturn(new VeniceControllerMultiClusterConfig(configMap)).when(mockParentAdmin).getMultiClusterConfigs();
    doReturn(Optional.of(version.kafkaTopicName())).when(mockParentAdmin)
        .getTopicForCurrentPushJob(eq(clusterName), eq(storeName), anyBoolean(), anyBoolean());

    String incomingPushId = "TEST_BATCH_PUSH";
    doCallRealMethod().when(mockParentAdmin)
        .incrementVersionIdempotent(
            clusterName,
            storeName,
            incomingPushId,
            1,
            1,
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.empty(),
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            -1);

    Version version2 = new VersionImpl(storeName, 2, incomingPushId);
    doReturn(new Pair(true, version2)).when(mockInternalAdmin)
        .addVersionAndTopicOnly(
            clusterName,
            storeName,
            incomingPushId,
            VERSION_ID_UNSET,
            1,
            1,
            false,
            false,
            Version.PushType.BATCH,
            null,
            null,
            Optional.empty(),
            -1,
            -1,
            1,
            Optional.empty(),
            false,
            null,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false);

    HelixVeniceClusterResources mockHelixVeniceClusterResources = mock(HelixVeniceClusterResources.class);
    doReturn(mockHelixVeniceClusterResources).when(mockInternalAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(mock(VeniceAdminStats.class)).when(mockHelixVeniceClusterResources).getVeniceAdminStats();

    mockParentAdmin.incrementVersionIdempotent(
        clusterName,
        storeName,
        incomingPushId,
        1,
        1,
        Version.PushType.BATCH,
        false,
        false,
        null,
        Optional.empty(),
        Optional.empty(),
        -1,
        -1,
        Optional.empty(),
        false,
        null,
        -1,
        -1);

    verify(mockParentAdmin, times(1)).killOfflinePush(clusterName, version.kafkaTopicName(), true);
  }

  @Test
  public void testIdempotentIncrementVersionWhenPreviousPushIsARepushAndIncomingPushIsARepush() {
    String storeName = Utils.getUniqueString("test-store");
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin mockInternalAdmin = mock(VeniceHelixAdmin.class);

    doReturn(mockInternalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();

    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);

    Version version = new VersionImpl(storeName, 1, Version.generateRePushId("test_push_id"));
    store.addVersion(version);
    doReturn(store).when(mockParentAdmin).getStore(clusterName, storeName);

    Map<String, VeniceControllerClusterConfig> configMap = new HashMap<>();
    configMap.put(clusterName, config);

    doReturn(
        (LingeringStoreVersionChecker) (
            store1,
            version1,
            time,
            controllerAdmin,
            requesterCert,
            identityParser) -> false)
        .when(mockParentAdmin)
        .getLingeringStoreVersionChecker();
    doReturn(mock(UserSystemStoreLifeCycleHelper.class)).when(mockParentAdmin).getSystemStoreLifeCycleHelper();
    doReturn(new VeniceControllerMultiClusterConfig(configMap)).when(mockParentAdmin).getMultiClusterConfigs();
    doReturn(Optional.of(version.kafkaTopicName())).when(mockParentAdmin)
        .getTopicForCurrentPushJob(eq(clusterName), eq(storeName), anyBoolean(), anyBoolean());

    String incomingPushId = Version.generateRePushId("TEST_BATCH_PUSH");
    doCallRealMethod().when(mockParentAdmin)
        .incrementVersionIdempotent(
            clusterName,
            storeName,
            incomingPushId,
            1,
            1,
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.empty(),
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            -1);

    Version version2 = new VersionImpl(storeName, 2, incomingPushId);
    doReturn(new Pair(true, version2)).when(mockInternalAdmin)
        .addVersionAndTopicOnly(
            clusterName,
            storeName,
            incomingPushId,
            VERSION_ID_UNSET,
            1,
            1,
            false,
            false,
            Version.PushType.BATCH,
            null,
            null,
            Optional.empty(),
            -1,
            -1,
            1,
            Optional.empty(),
            false,
            null,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false);

    HelixVeniceClusterResources mockHelixVeniceClusterResources = mock(HelixVeniceClusterResources.class);
    doReturn(mockHelixVeniceClusterResources).when(mockInternalAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(mock(VeniceAdminStats.class)).when(mockHelixVeniceClusterResources).getVeniceAdminStats();

    assertThrows(
        VeniceException.class,
        () -> mockParentAdmin.incrementVersionIdempotent(
            clusterName,
            storeName,
            incomingPushId,
            1,
            1,
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.empty(),
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            -1));

    verify(mockParentAdmin, never()).killOfflinePush(clusterName, version.kafkaTopicName(), true);
  }

  @Test
  public void testIdempotentIncrementVersionWhenPreviousPushIsARepushAndIncomingPushIsAnIncPushToRT() {
    String storeName = Utils.getUniqueString("test-store");
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin mockInternalAdmin = mock(VeniceHelixAdmin.class);

    doReturn(mockInternalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();

    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);

    Version version = new VersionImpl(storeName, 1, Version.generateRePushId("test_push_id"));
    store.addVersion(version);
    doReturn(store).when(mockParentAdmin).getStore(clusterName, storeName);

    Map<String, VeniceControllerClusterConfig> configMap = new HashMap<>();
    configMap.put(clusterName, config);

    doReturn(
        (LingeringStoreVersionChecker) (
            store1,
            version1,
            time,
            controllerAdmin,
            requesterCert,
            identityParser) -> false)
        .when(mockParentAdmin)
        .getLingeringStoreVersionChecker();
    doReturn(mock(UserSystemStoreLifeCycleHelper.class)).when(mockParentAdmin).getSystemStoreLifeCycleHelper();
    doReturn(new VeniceControllerMultiClusterConfig(configMap)).when(mockParentAdmin).getMultiClusterConfigs();
    doReturn(Optional.of(version.kafkaTopicName())).when(mockParentAdmin)
        .getTopicForCurrentPushJob(eq(clusterName), eq(storeName), anyBoolean(), anyBoolean());

    String incomingPushId = "TEST_INCREMENTAL_PUSH";
    doCallRealMethod().when(mockParentAdmin)
        .incrementVersionIdempotent(
            clusterName,
            storeName,
            incomingPushId,
            1,
            1,
            Version.PushType.INCREMENTAL,
            false,
            false,
            null,
            Optional.empty(),
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            -1);

    HelixVeniceClusterResources mockHelixVeniceClusterResources = mock(HelixVeniceClusterResources.class);
    doReturn(mockHelixVeniceClusterResources).when(mockInternalAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(mock(VeniceAdminStats.class)).when(mockHelixVeniceClusterResources).getVeniceAdminStats();

    mockParentAdmin.incrementVersionIdempotent(
        clusterName,
        storeName,
        incomingPushId,
        1,
        1,
        Version.PushType.INCREMENTAL,
        false,
        false,
        null,
        Optional.empty(),
        Optional.empty(),
        -1,
        -1,
        Optional.empty(),
        false,
        null,
        -1,
        -1);

    verify(mockParentAdmin, never()).killOfflinePush(clusterName, version.kafkaTopicName(), true);
  }

  @Test
  public void testIdempotentIncrementVersionWhenPreviousPushIsACompliancePushAndIncomingPushIsABatchPush() {
    String storeName = Utils.getUniqueString("test-store");
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin mockInternalAdmin = mock(VeniceHelixAdmin.class);

    doReturn(mockInternalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();

    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);

    // Create an ongoing compliance push
    Version version = new VersionImpl(storeName, 1, Version.generateCompliancePushId("compliance_push_id"));
    store.addVersion(version);
    doReturn(store).when(mockParentAdmin).getStore(clusterName, storeName);

    Map<String, VeniceControllerClusterConfig> configMap = new HashMap<>();
    configMap.put(clusterName, config);

    doReturn(
        (LingeringStoreVersionChecker) (
            store1,
            version1,
            time,
            controllerAdmin,
            requesterCert,
            identityParser) -> false)
        .when(mockParentAdmin)
        .getLingeringStoreVersionChecker();
    doReturn(mock(UserSystemStoreLifeCycleHelper.class)).when(mockParentAdmin).getSystemStoreLifeCycleHelper();
    doReturn(new VeniceControllerMultiClusterConfig(configMap)).when(mockParentAdmin).getMultiClusterConfigs();
    doReturn(Optional.of(version.kafkaTopicName())).when(mockParentAdmin)
        .getTopicForCurrentPushJob(eq(clusterName), eq(storeName), anyBoolean(), anyBoolean());

    // User-initiated batch push should be able to kill the compliance push
    String incomingPushId = "USER_BATCH_PUSH";
    doCallRealMethod().when(mockParentAdmin)
        .incrementVersionIdempotent(
            clusterName,
            storeName,
            incomingPushId,
            1,
            1,
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.empty(),
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            -1);

    Version version2 = new VersionImpl(storeName, 2, incomingPushId);
    doReturn(new Pair(true, version2)).when(mockInternalAdmin)
        .addVersionAndTopicOnly(
            clusterName,
            storeName,
            incomingPushId,
            VERSION_ID_UNSET,
            1,
            1,
            false,
            false,
            Version.PushType.BATCH,
            null,
            null,
            Optional.empty(),
            -1,
            -1,
            1,
            Optional.empty(),
            false,
            null,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false);

    HelixVeniceClusterResources mockHelixVeniceClusterResources = mock(HelixVeniceClusterResources.class);
    doReturn(mockHelixVeniceClusterResources).when(mockInternalAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(mock(VeniceAdminStats.class)).when(mockHelixVeniceClusterResources).getVeniceAdminStats();

    mockParentAdmin.incrementVersionIdempotent(
        clusterName,
        storeName,
        incomingPushId,
        1,
        1,
        Version.PushType.BATCH,
        false,
        false,
        null,
        Optional.empty(),
        Optional.empty(),
        -1,
        -1,
        Optional.empty(),
        false,
        null,
        -1,
        -1);

    // Verify that the compliance push was killed
    verify(mockParentAdmin, times(1)).killOfflinePush(clusterName, version.kafkaTopicName(), true);
  }

  @Test
  public void testIdempotentIncrementVersionWhenPreviousPushIsACompliancePushAndIncomingPushIsAlsoCompliancePush() {
    String storeName = Utils.getUniqueString("test-store");
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin mockInternalAdmin = mock(VeniceHelixAdmin.class);

    doReturn(mockInternalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();

    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);

    // Create an ongoing compliance push
    Version version = new VersionImpl(storeName, 1, Version.generateCompliancePushId("compliance_push_id"));
    store.addVersion(version);
    doReturn(store).when(mockParentAdmin).getStore(clusterName, storeName);

    Map<String, VeniceControllerClusterConfig> configMap = new HashMap<>();
    configMap.put(clusterName, config);

    doReturn(
        (LingeringStoreVersionChecker) (
            store1,
            version1,
            time,
            controllerAdmin,
            requesterCert,
            identityParser) -> false)
        .when(mockParentAdmin)
        .getLingeringStoreVersionChecker();
    doReturn(mock(UserSystemStoreLifeCycleHelper.class)).when(mockParentAdmin).getSystemStoreLifeCycleHelper();
    doReturn(new VeniceControllerMultiClusterConfig(configMap)).when(mockParentAdmin).getMultiClusterConfigs();
    doReturn(Optional.of(version.kafkaTopicName())).when(mockParentAdmin)
        .getTopicForCurrentPushJob(eq(clusterName), eq(storeName), anyBoolean(), anyBoolean());

    // Another compliance push should NOT be able to kill the existing compliance push
    String incomingPushId = Version.generateCompliancePushId("another_compliance_push");
    doCallRealMethod().when(mockParentAdmin)
        .incrementVersionIdempotent(
            clusterName,
            storeName,
            incomingPushId,
            1,
            1,
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.empty(),
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            -1);

    HelixVeniceClusterResources mockHelixVeniceClusterResources = mock(HelixVeniceClusterResources.class);
    doReturn(mockHelixVeniceClusterResources).when(mockInternalAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(mock(VeniceAdminStats.class)).when(mockHelixVeniceClusterResources).getVeniceAdminStats();

    // Should throw ConcurrentBatchPushException
    assertThrows(
        VeniceException.class,
        () -> mockParentAdmin.incrementVersionIdempotent(
            clusterName,
            storeName,
            incomingPushId,
            1,
            1,
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.empty(),
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            -1));

    // Verify that killOfflinePush was never called
    verify(mockParentAdmin, never()).killOfflinePush(clusterName, version.kafkaTopicName(), true);
  }

  @Test
  public void testCompliancePushCannotKillUserPush() {
    String storeName = Utils.getUniqueString("test-store");
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin mockInternalAdmin = mock(VeniceHelixAdmin.class);

    doReturn(mockInternalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();

    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);

    // Create an ongoing user push
    String userPushId = System.currentTimeMillis() + "_https://example.com/user-job";
    Version version = new VersionImpl(storeName, 1, userPushId);
    store.addVersion(version);
    doReturn(store).when(mockParentAdmin).getStore(clusterName, storeName);

    Map<String, VeniceControllerClusterConfig> configMap = new HashMap<>();
    configMap.put(clusterName, config);

    doReturn(
        (LingeringStoreVersionChecker) (
            store1,
            version1,
            time,
            controllerAdmin,
            requesterCert,
            identityParser) -> false)
        .when(mockParentAdmin)
        .getLingeringStoreVersionChecker();
    doReturn(mock(UserSystemStoreLifeCycleHelper.class)).when(mockParentAdmin).getSystemStoreLifeCycleHelper();
    doReturn(new VeniceControllerMultiClusterConfig(configMap)).when(mockParentAdmin).getMultiClusterConfigs();
    doReturn(Optional.of(version.kafkaTopicName())).when(mockParentAdmin)
        .getTopicForCurrentPushJob(eq(clusterName), eq(storeName), anyBoolean(), anyBoolean());

    // Compliance push should NOT be able to kill the user push
    String incomingPushId = Version.generateCompliancePushId("compliance_push");
    doCallRealMethod().when(mockParentAdmin)
        .incrementVersionIdempotent(
            clusterName,
            storeName,
            incomingPushId,
            1,
            1,
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.empty(),
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            -1);

    HelixVeniceClusterResources mockHelixVeniceClusterResources = mock(HelixVeniceClusterResources.class);
    doReturn(mockHelixVeniceClusterResources).when(mockInternalAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(mock(VeniceAdminStats.class)).when(mockHelixVeniceClusterResources).getVeniceAdminStats();

    // Should throw VeniceException because compliance push cannot kill user push
    try {
      mockParentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          incomingPushId,
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
      fail("Expected VeniceException to be thrown");
    } catch (VeniceException e) {
      assertTrue(
          e.getMessage()
              .contains("is still in progress and must complete or be terminated before another push can be started"));
    }

    // Verify that killOfflinePush was never called
    verify(mockParentAdmin, never()).killOfflinePush(clusterName, version.kafkaTopicName(), true);
  }

  @DataProvider(name = "deferredSwapRecovery")
  public Object[][] deferredSwapRecovery() {
    return new Object[][] { { null, new Integer[] { 1, 1 }, true }, { "", new Integer[] { 1, 1 }, true },
        { "", new Integer[] { 1, 0 }, false }, { "", new Integer[] { 1, IGNORED_CURRENT_VERSION }, false },
        { "", new Integer[] { 1, null }, false }, { "", new Integer[] {}, false }, { "", new Integer[] { 1 }, false },
        { "dc-0", new Integer[] { 1, 0 }, false }, { "dc-0", new Integer[] { 1, 1 }, false } };
  }

  @Test(dataProvider = "deferredSwapRecovery")
  public void testDeferredVersionSwapRecovery(
      String targetSwapRegion,
      Integer[] regionVersions,
      boolean shouldRecover) {
    verifyDeferredVersionSwapRecovery(targetSwapRegion, regionVersions, shouldRecover, (admin, name) -> {});
  }

  private void verifyDeferredVersionSwapRecovery(
      String targetSwapRegion,
      Integer[] regionVersions,
      boolean shouldRecover,
      BiConsumer<VeniceParentHelixAdmin, String> configureAdmin) {
    String storeName = Utils.getUniqueString("test-store");
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin mockInternalAdmin = mock(VeniceHelixAdmin.class);

    doReturn(mockInternalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();

    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);

    String userPushId = System.currentTimeMillis() + "_https://example.com/user-job";
    VersionImpl version = new VersionImpl(storeName, 1, userPushId);
    version.setVersionSwapDeferred(true);
    if (targetSwapRegion != null) {
      version.setTargetSwapRegion(targetSwapRegion);
    }
    version.setStatus(VersionStatus.PUSHED);
    store.addVersion(version);
    doReturn(store).when(mockParentAdmin).getStore(clusterName, storeName);

    Map<String, Integer> currentVersionsPerRegion = new HashMap<>();
    for (int i = 0; i < regionVersions.length; i++) {
      currentVersionsPerRegion.put("dc-" + i, regionVersions[i]);
    }
    doReturn(currentVersionsPerRegion).when(mockParentAdmin)
        .getCurrentVersionsForDeferredSwapRecovery(eq(clusterName), eq(storeName), anyLong());
    Map<String, ControllerClient> childClients = new HashMap<>();
    childClients.put("dc-0", mock(ControllerClient.class));
    childClients.put("dc-1", mock(ControllerClient.class));
    doReturn(childClients).when(mockInternalAdmin).getControllerClientMap(clusterName);
    doReturn(10L).when(mockInternalAdmin).getLastSucceededExecutionId(clusterName, storeName);
    ExecutionIdAccessor executionIdAccessor = mock(ExecutionIdAccessor.class);
    doReturn(executionIdAccessor).when(mockInternalAdmin).getExecutionIdAccessor();
    doReturn(10L).when(executionIdAccessor).getLastGeneratedExecutionId(clusterName);
    for (ControllerClient client: childClients.values()) {
      AdminTopicMetadataResponse response = new AdminTopicMetadataResponse();
      response.setExecutionId(10L);
      doReturn(response).when(client).getAdminTopicMetadataWithTimeout(eq(Optional.empty()), anyInt());
    }

    doReturn(Optional.of(version.kafkaTopicName())).when(mockParentAdmin)
        .getTopicForCurrentPushJob(eq(clusterName), eq(storeName), anyBoolean(), anyBoolean());

    // A compliance push cannot preempt the existing user push.
    String incomingPushId = Version.generateCompliancePushId("compliance_push");
    // Stub both the 5-arg overload and the full 17-arg impl it delegates to.
    doCallRealMethod().when(mockParentAdmin).incrementVersionIdempotent(clusterName, storeName, incomingPushId, 1, 1);
    doCallRealMethod().when(mockParentAdmin)
        .incrementVersionIdempotent(
            anyString(),
            anyString(),
            anyString(),
            anyInt(),
            anyInt(),
            any(),
            anyBoolean(),
            anyBoolean(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            any(),
            anyBoolean(),
            any(),
            anyInt(),
            anyInt());

    HelixVeniceClusterResources mockHelixVeniceClusterResources = mock(HelixVeniceClusterResources.class);
    doReturn(mockHelixVeniceClusterResources).when(mockInternalAdmin).getHelixVeniceClusterResources(clusterName);
    doReturn(mock(VeniceAdminStats.class)).when(mockHelixVeniceClusterResources).getVeniceAdminStats();
    doReturn(new ClusterLockManager(clusterName)).when(mockHelixVeniceClusterResources).getClusterLockManager();
    ReadWriteStoreRepository repository = mock(ReadWriteStoreRepository.class);
    doReturn(repository).when(mockHelixVeniceClusterResources).getStoreMetadataRepository();
    doReturn(store).when(repository).getStore(storeName);

    Version newVersion = new VersionImpl(storeName, 2, incomingPushId);
    doAnswer(invocation -> {
      assertEquals(store.getCurrentVersion(), 1);
      assertEquals(store.getVersion(1).getStatus(), ONLINE);
      return newVersion;
    }).when(mockParentAdmin)
        .addVersionAndTopicOnly(
            clusterName,
            storeName,
            incomingPushId,
            VERSION_ID_UNSET,
            1,
            1,
            Version.PushType.BATCH,
            true,
            false,
            null,
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            store.getLargestUsedRTVersionNumber(),
            -1,
            false);

    configureAdmin.accept(mockParentAdmin, storeName);
    if (shouldRecover) {
      assertSame(mockParentAdmin.incrementVersionIdempotent(clusterName, storeName, incomingPushId, 1, 1), newVersion);
      assertEquals(store.getVersion(1).getStatus(), ONLINE);
      assertEquals(store.getCurrentVersion(), 1);
      verify(repository).updateStore(store);
    } else {
      ConcurrentBatchPushException e = expectThrows(
          ConcurrentBatchPushException.class,
          () -> mockParentAdmin.incrementVersionIdempotent(clusterName, storeName, incomingPushId, 1, 1));
      assertTrue(
          e.getMessage().contains("waiting on deferred version swap"),
          "Blocking message should identify the deferred version swap wait: " + e.getMessage());
      if (targetSwapRegion != null && !targetSwapRegion.isEmpty()) {
        assertTrue(
            e.getMessage().contains("target swap region(s): " + targetSwapRegion),
            "Blocking message should include the target swap region: " + e.getMessage());
      }
      Assert.assertFalse(
          e.getMessage().contains("is still in progress"),
          "A deferred-swap wait must not be reported as an in-flight concurrent push: " + e.getMessage());
      assertEquals(store.getVersion(1).getStatus(), PUSHED);
      Assert.assertNotEquals(store.getCurrentVersion(), 1);
      verify(repository, never()).updateStore(any());
    }
    verify(mockParentAdmin, never()).killOfflinePush(anyString(), anyString(), anyBoolean());
  }

  @Test
  public void testDeferredVersionSwapRecoveryUsesClusterAdminCheckpoint() {
    verifyDeferredVersionSwapRecovery("", new Integer[] { 1, 1 }, true, (admin, name) -> {
      ExecutionIdAccessor accessor = admin.getVeniceHelixAdmin().getExecutionIdAccessor();
      doReturn(11L).when(accessor).getLastGeneratedExecutionId(clusterName);
      for (ControllerClient client: admin.getVeniceHelixAdmin().getControllerClientMap(clusterName).values()) {
        // Another store's command advances the cluster checkpoint, but not this store's checkpoint.
        AdminTopicMetadataResponse response = new AdminTopicMetadataResponse();
        response.setExecutionId(11L);
        doReturn(response).when(client).getAdminTopicMetadataWithTimeout(eq(Optional.empty()), anyInt());
      }
    });
  }

  @DataProvider(name = "deferredSwapAdminConsumption")
  public Object[][] deferredSwapAdminConsumption() {
    return new Object[][] { { "pending", "is behind required ID" }, { "allocated", "is behind required ID" },
        { "missing", "Missing generated admin execution ID" },
        { "generated-error", "Could not read generated admin execution ID" },
        { "error", "Cannot read child checkpoint" }, { "exception", "Could not verify child admin consumption" },
        { "missing-response", "missing response" }, { "missing-child-id", "missing execution ID" } };
  }

  @Test(dataProvider = "deferredSwapAdminConsumption")
  public void testDeferredVersionSwapRecoveryWaitsForChildAdminConsumption(String state, String expectedLog) {
    Logger logger = (Logger) LogManager.getLogger(VeniceParentHelixAdmin.class);
    InMemoryLogAppender appender = new InMemoryLogAppender.Builder().build();
    appender.start();
    logger.addAppender(appender);
    try {
      verifyDeferredVersionSwapRecovery("", new Integer[] { 1, 1 }, false, (admin, name) -> {
        VeniceHelixAdmin internal = admin.getVeniceHelixAdmin();
        ExecutionIdAccessor accessor = internal.getExecutionIdAccessor();
        ControllerClient client = internal.getControllerClientMap(clusterName).get("dc-0");
        AdminTopicMetadataResponse response = new AdminTopicMetadataResponse();
        response.setExecutionId(9L);
        if ("missing".equals(state)) {
          doReturn(null).when(accessor).getLastGeneratedExecutionId(clusterName);
        } else if ("generated-error".equals(state)) {
          doThrow(new VeniceException("Cannot read generated ID")).when(accessor)
              .getLastGeneratedExecutionId(clusterName);
        } else if ("error".equals(state)) {
          response.setError("Cannot read child checkpoint");
        } else if ("exception".equals(state)) {
          doThrow(new VeniceException("Cannot reach child")).when(client)
              .getAdminTopicMetadataWithTimeout(eq(Optional.empty()), anyInt());
          return;
        } else if ("missing-response".equals(state)) {
          response = null;
        } else if ("missing-child-id".equals(state)) {
          response.setExecutionId(-1L);
        } else if ("allocated".equals(state)) {
          doReturn(11L).when(accessor).getLastGeneratedExecutionId(clusterName);
          response.setExecutionId(10L);
        }
        doReturn(response).when(client).getAdminTopicMetadataWithTimeout(eq(Optional.empty()), anyInt());
      });
      assertTrue(
          appender.getLogs().stream().anyMatch(message -> message.contains(expectedLog)),
          appender.getLogs().toString());
    } finally {
      logger.removeAppender(appender);
      appender.stop();
    }
  }

  @DataProvider(name = "pendingDeferredSwapRollback")
  public Object[][] pendingDeferredSwapRollback() {
    return new Object[][] { { false, false }, { false, true }, { true, false }, { true, true } };
  }

  @Test(dataProvider = "pendingDeferredSwapRollback")
  public void testDeferredVersionSwapRecoveryWithPendingRollback(boolean deferredRollback, boolean parentConsumed) {
    AtomicReference<VeniceParentHelixAdmin> recoveryAdmin = new AtomicReference<>();
    AtomicReference<String> recoveryStoreName = new AtomicReference<>();
    verifyDeferredVersionSwapRecovery("", new Integer[] { 1, 1 }, false, (admin, name) -> {
      recoveryAdmin.set(admin);
      recoveryStoreName.set(name);
      VeniceHelixAdmin internal = admin.getVeniceHelixAdmin();
      ExecutionIdAccessor accessor = internal.getExecutionIdAccessor();
      doCallRealMethod().when(admin).rollbackToBackupVersion(clusterName, name, "dc-0");
      doCallRealMethod().when(admin).rollbackToBackupVersionForDeferredVersionSwap(clusterName, name, "dc-0");
      doAnswer(invocation -> {
        AdminOperation message = invocation.getArgument(2);
        assertEquals(message.operationType, AdminMessageType.ROLLBACK_CURRENT_VERSION.getValue());
        doReturn(11L).when(accessor).getLastGeneratedExecutionId(clusterName);
        if (!parentConsumed) {
          // Publication succeeded, but parent consumption times out with no recorded store exception.
          throw new AdminMessageConsumptionTimeoutException("Parent has not consumed rollback 11", null);
        }
        doReturn(11L).when(internal).getLastSucceededExecutionId(clusterName, name);
        return null;
      }).when(admin).sendAdminMessageAndWaitForConsumed(eq(clusterName), eq(name), any());
      Runnable rollback = () -> {
        if (deferredRollback) {
          admin.rollbackToBackupVersionForDeferredVersionSwap(clusterName, name, "dc-0");
        } else {
          admin.rollbackToBackupVersion(clusterName, name, "dc-0");
        }
      };
      if (parentConsumed) {
        rollback.run();
      } else {
        expectThrows(AdminMessageConsumptionTimeoutException.class, rollback::run);
        assertEquals(internal.getLastSucceededExecutionId(clusterName, name), Long.valueOf(10L));
        Assert.assertNull(internal.getLastExceptionForStore(clusterName, name));
      }
      assertEquals(admin.getStore(clusterName, name).getVersion(1).getStatus(), PUSHED);
    });
    VeniceParentHelixAdmin admin = recoveryAdmin.get();
    String name = recoveryStoreName.get();
    String incomingPushId = Version.generateCompliancePushId("compliance_push");
    for (ControllerClient client: admin.getVeniceHelixAdmin().getControllerClientMap(clusterName).values()) {
      AdminTopicMetadataResponse response = new AdminTopicMetadataResponse();
      response.setExecutionId(11L);
      doReturn(response).when(client).getAdminTopicMetadataWithTimeout(eq(Optional.empty()), anyInt());
    }
    Map<String, Integer> currentVersions = new HashMap<>();
    currentVersions.put("dc-0", 0);
    currentVersions.put("dc-1", 1);
    doReturn(currentVersions).when(admin)
        .getCurrentVersionsForDeferredSwapRecovery(eq(clusterName), eq(name), anyLong());
    expectThrows(
        ConcurrentBatchPushException.class,
        () -> admin.incrementVersionIdempotent(clusterName, name, incomingPushId, 1, 1));
    assertEquals(admin.getStore(clusterName, name).getVersion(1).getStatus(), PUSHED);

    // Recovery waits for every child to serve the version.
    currentVersions.put("dc-0", 1);
    assertEquals(admin.incrementVersionIdempotent(clusterName, name, incomingPushId, 1, 1).getNumber(), 2);
  }

  @Test
  public void testDeferredVersionSwapRecoverySerializesRollbackWithSnapshot() throws Exception {
    CountDownLatch rollbackAttempted = new CountDownLatch(1);
    AtomicBoolean rollbackBlocked = new AtomicBoolean();
    AtomicBoolean rollbackSent = new AtomicBoolean();
    ReentrantLock adminLock = new ReentrantLock();
    Thread recoveryThread = Thread.currentThread();
    CompletableFuture<?>[] rollback = new CompletableFuture<?>[1];
    try {
      verifyDeferredVersionSwapRecovery("", new Integer[] { 1, 1 }, true, (admin, name) -> {
        doAnswer(invocation -> {
          if (Thread.currentThread() != recoveryThread) {
            boolean acquired = adminLock.tryLock();
            rollbackBlocked.set(!acquired);
            rollbackAttempted.countDown();
            if (acquired) {
              return null;
            }
          }
          adminLock.lock();
          return null;
        }).when(admin).acquireAdminMessageLock(clusterName, name);
        doAnswer(invocation -> {
          adminLock.unlock();
          return null;
        }).when(admin).releaseAdminMessageLock(clusterName, name);
        doCallRealMethod().when(admin).rollbackToBackupVersionForDeferredVersionSwap(clusterName, name, "dc-0");
        doAnswer(invocation -> {
          rollbackSent.set(true);
          return null;
        }).when(admin).sendAdminMessageAndWaitForConsumed(eq(clusterName), eq(name), any());
        doAnswer(invocation -> {
          rollback[0] = CompletableFuture
              .runAsync(() -> admin.rollbackToBackupVersionForDeferredVersionSwap(clusterName, name, "dc-0"));
          assertTrue(rollbackAttempted.await(10, TimeUnit.SECONDS));
          assertTrue(rollbackBlocked.get(), "Rollback must not pass the admin lock between snapshot and finalization");
          Assert.assertFalse(rollbackSent.get());
          Map<String, Integer> currentVersions = new HashMap<>();
          currentVersions.put("dc-0", 1);
          currentVersions.put("dc-1", 1);
          return currentVersions;
        }).when(admin).getCurrentVersionsForDeferredSwapRecovery(eq(clusterName), eq(name), anyLong());
      });
    } finally {
      if (rollback[0] != null) {
        rollback[0].get(10, TimeUnit.SECONDS);
      }
    }
    assertTrue(rollbackSent.get(), "Rollback must proceed after recovery releases the admin lock");
  }

  @Test
  public void testDeferredVersionSwapRecoveryUsesOneDeadline() {
    verifyDeferredVersionSwapRecovery("", new Integer[] { 1, 1 }, false, (admin, name) -> {
      AtomicLong clock = new AtomicLong();
      doAnswer(invocation -> clock.get()).when(admin).deferredSwapRecoveryTimeNs();
      doCallRealMethod().when(admin).getCurrentVersionsForDeferredSwapRecovery(anyString(), anyString(), anyLong());
      for (ControllerClient client: admin.getVeniceHelixAdmin().getControllerClientMap(clusterName).values()) {
        doAnswer(invocation -> {
          assertTrue(invocation.<Integer>getArgument(1) <= 5000);
          // Exhaust the global budget inside the first blocking request, without sleeping.
          clock.set(TimeUnit.SECONDS.toNanos(10));
          AdminTopicMetadataResponse response = new AdminTopicMetadataResponse();
          response.setExecutionId(10);
          return response;
        }).when(client).getAdminTopicMetadataWithTimeout(eq(Optional.empty()), anyInt());
      }
    });
  }

  @Test
  public void testDeferredVersionSwapRecoveryShrinksRequestBudgetAcrossRegions() {
    verifyDeferredVersionSwapRecovery("", new Integer[] { 1, 1 }, true, (admin, name) -> {
      AtomicLong clock = new AtomicLong();
      doAnswer(invocation -> clock.get()).when(admin).deferredSwapRecoveryTimeNs();
      doCallRealMethod().when(admin).getCurrentVersionsForDeferredSwapRecovery(anyString(), anyString(), anyLong());
      for (ControllerClient client: admin.getVeniceHelixAdmin().getControllerClientMap(clusterName).values()) {
        doAnswer(invocation -> {
          assertEquals(
              invocation.<Integer>getArgument(1).intValue(),
              (int) Math.min(5000, 10000 - TimeUnit.NANOSECONDS.toMillis(clock.get())));
          clock.addAndGet(TimeUnit.SECONDS.toNanos(2));
          AdminTopicMetadataResponse response = new AdminTopicMetadataResponse();
          response.setExecutionId(10);
          return response;
        }).when(client).getAdminTopicMetadataWithTimeout(eq(Optional.empty()), anyInt());
        doAnswer(invocation -> {
          assertEquals(
              invocation.<Integer>getArgument(1).intValue(),
              (int) Math.min(5000, 10000 - TimeUnit.NANOSECONDS.toMillis(clock.get())));
          clock.addAndGet(TimeUnit.SECONDS.toNanos(2));
          StoreResponse response = new StoreResponse();
          StoreInfo child = new StoreInfo();
          child.setCurrentVersion(1);
          response.setStore(child);
          return response;
        }).when(client).getStoreWithTimeout(eq(name), anyInt());
      }
    });
  }

  @DataProvider
  public Object[][] explicitDeferredSwapRecovery() {
    return new Object[][] { { "complete", true }, { "allocated", false }, { "child-rollback-pending", false },
        { "missing-checkpoint", false }, { "checkpoint-error", false }, { "missing-child-id", false },
        { "missing-store", false }, { "store-error", false }, { "rolled-back", false }, { "deadline", false },
        { "targeted", false }, { "newer-parent-version", false }, { "empty-regions", false }, { "not-deferred", false },
        { "not-pushed", false }, { "filtered", true }, { "filtered-lagging", false },
        { "filtered-rolled-back", false } };
  }

  @Test(dataProvider = "explicitDeferredSwapRecovery")
  public void testRollForwardReconcilesAlreadyCurrentDeferredVersion(String state, boolean recover) {
    VeniceParentHelixAdmin admin = spy(parentAdmin);
    doNothing().when(admin).acquireAdminMessageLock(clusterName, storeName);
    doNothing().when(admin).releaseAdminMessageLock(clusterName, storeName);
    doReturn(store).when(admin).getStore(clusterName, storeName);
    Version version = new VersionImpl(storeName, 5, "synthetic-push");
    version.setVersionSwapDeferred(true);
    version.setStatus(PUSHED);
    if ("targeted".equals(state)) {
      version.setTargetSwapRegion("dc-0");
    }
    if ("not-deferred".equals(state)) {
      version.setVersionSwapDeferred(false);
    }
    if ("not-pushed".equals(state)) {
      version.setStatus(ONLINE);
    }
    if ("newer-parent-version".equals(state)) {
      doReturn(6).when(store).getCurrentVersion();
    }
    doReturn(Collections.singletonList(version)).when(store).getVersions();
    doReturn(version).when(store).getVersion(5);
    ExecutionIdAccessor accessor = internalAdmin.getExecutionIdAccessor();
    doReturn("allocated".equals(state) ? 11L : 10L).when(accessor).getLastGeneratedExecutionId(clusterName);
    Map<String, ControllerClient> clients = new HashMap<>();
    clients.put("dc-1", mock(ControllerClient.class));
    clients.put("dc-0", mock(ControllerClient.class));
    if ("empty-regions".equals(state)) {
      clients.clear();
    }
    doReturn(clients).when(internalAdmin).getControllerClientMap(clusterName);
    doReturn(Collections.singletonMap("dc-0", String.valueOf(Store.NON_EXISTING_VERSION))).when(admin)
        .getFutureVersionsForMultiColos(clusterName, storeName);
    AtomicLong clock = new AtomicLong();
    doAnswer(invocation -> clock.get()).when(admin).deferredSwapRecoveryTimeNs();
    for (ControllerClient client: clients.values()) {
      AdminTopicMetadataResponse checkpoint = new AdminTopicMetadataResponse();
      checkpoint.setExecutionId("child-rollback-pending".equals(state) ? 9 : 10);
      if ("filtered-lagging".equals(state) && client == clients.get("dc-1")) {
        checkpoint.setExecutionId(9L);
      }
      if ("missing-child-id".equals(state)) {
        checkpoint.setExecutionId(-1);
      }
      if ("checkpoint-error".equals(state)) {
        checkpoint.setError("Cannot read checkpoint");
      }
      if ("missing-checkpoint".equals(state)) {
        checkpoint = null;
      }
      doReturn(checkpoint).when(client).getAdminTopicMetadataWithTimeout(eq(Optional.empty()), anyInt());
      StoreResponse response = new StoreResponse();
      StoreInfo child = new StoreInfo();
      child.setCurrentVersion(
          "rolled-back".equals(state) || ("filtered-rolled-back".equals(state) && client == clients.get("dc-1"))
              ? 4
              : 5);
      if (!"missing-store".equals(state)) {
        response.setStore(child);
      }
      if ("store-error".equals(state)) {
        response.setError("Cannot read store");
      }
      doAnswer(invocation -> {
        if ("deadline".equals(state)) {
          clock.set(TimeUnit.SECONDS.toNanos(10));
        }
        return response;
      }).when(client).getStoreWithTimeout(eq(storeName), anyInt());
    }
    String regionFilter = state.startsWith("filtered") ? "dc-0" : "";
    if (recover) {
      admin.rollForwardToFutureVersion(clusterName, storeName, regionFilter);
      verify(store).updateVersionStatus(5, ONLINE);
      verify(store).setCurrentVersion(5);
    } else {
      expectThrows(VeniceException.class, () -> admin.rollForwardToFutureVersion(clusterName, storeName, regionFilter));
      verify(store, never()).updateVersionStatus(5, ONLINE);
      verify(store, never()).setCurrentVersion(5);
    }
    verify(admin).releaseAdminMessageLock(clusterName, storeName);
    verify(admin, never()).sendAdminMessageAndWaitForConsumed(anyString(), anyString(), any());
    for (ControllerClient client: clients.values()) {
      verify(client, never()).rollForwardToFutureVersion(anyString(), anyString(), anyInt());
    }
  }

  private Store runSystemStoreCleanup(int retention, int inFlightVersion, int[] existing, int... regionCurrents) {
    String storeName = VeniceSystemStoreUtils.getMetaStoreName("synthetic_store");
    Store store = new ZKStore(
        storeName,
        "test_owner",
        -1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_ALL_REPLICAS,
        1);
    for (int v: existing) {
      store.addVersion(new VersionImpl(storeName, v));
    }
    HelixReadWriteStoreRepository storeRepo = mock(HelixReadWriteStoreRepository.class);
    doReturn(store).when(storeRepo).getStore(storeName);
    doReturn(storeRepo).when(resources).getStoreMetadataRepository();
    doReturn(retention).when(config).getSystemStoreVersionRetentionCount();
    mockControllerClients(storeName, regionCurrents);
    parentAdmin.cleanupHistoricalVersions(clusterName, storeName, inFlightVersion);
    return store;
  }

  @Test
  public void testCleanupKeepsInFlightVersionWhenRegionalCurrentsDiffer() {
    // retention=2, distinct regional currents 6 and 7, and a new in-flight version 9
    Store store = runSystemStoreCleanup(2, 9, new int[] { 6, 7, 9 }, 6, 7);
    Assert.assertTrue(store.containsVersion(6));
    Assert.assertTrue(store.containsVersion(7));
    Assert.assertTrue(store.containsVersion(9), "In-flight version must survive cleanup");
  }

  @Test
  public void testCleanupWithAlignedRegionalCurrentsKeepsInFlightVersion() {
    Store store = runSystemStoreCleanup(2, 9, new int[] { 3, 7, 9 }, 7, 7);
    Assert.assertFalse(store.containsVersion(3));
    Assert.assertTrue(store.containsVersion(7));
    Assert.assertTrue(store.containsVersion(9));
  }

  @Test
  public void testCleanupStillDeletesEligibleHistoricalVersionsAroundInFlightVersion() {
    Store store = runSystemStoreCleanup(2, 9, new int[] { 1, 2, 6, 7, 9 }, 6, 7);
    Assert.assertFalse(store.containsVersion(1));
    Assert.assertFalse(store.containsVersion(2));
    Assert.assertTrue(store.containsVersion(6));
    Assert.assertTrue(store.containsVersion(7));
    Assert.assertTrue(store.containsVersion(9));
  }

  @Test
  public void testCleanupWithoutInFlightVersionStillDeletesOldest() {
    Store store = runSystemStoreCleanup(2, Store.NON_EXISTING_VERSION, new int[] { 6, 7, 9 }, 6, 7);
    Assert.assertFalse(store.containsVersion(9));
  }

  @Test
  public void testStoreVersionCleanUpWithFewerVersions() {
    String storeName = "test_store";
    Store testStore = new ZKStore(
        storeName,
        "test_owner",
        -1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_ALL_REPLICAS,
        1);
    testStore.addVersion(new VersionImpl(storeName, 1));
    testStore.addVersion(new VersionImpl(storeName, 2));
    HelixReadWriteStoreRepository storeRepo = mock(HelixReadWriteStoreRepository.class);
    doReturn(testStore).when(storeRepo).getStore(storeName);
    doReturn(storeRepo).when(resources).getStoreMetadataRepository();
    doReturn(5).when(config).getUserStoreVersionRetentionCount();
    parentAdmin.cleanupHistoricalVersions(clusterName, storeName, Store.NON_EXISTING_VERSION);
    verify(storeRepo).getStore(storeName);
    verify(storeRepo, never()).updateStore(any());
  }

  @Test
  public void testStoreVersionCleanUpWithMoreVersions() {
    String storeName = "test_store";
    Store testStore = new ZKStore(
        storeName,
        "test_owner",
        -1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_ALL_REPLICAS,
        1);
    for (int i = 1; i <= 10; ++i) {
      testStore.addVersion(new VersionImpl(storeName, i));
    }
    HelixReadWriteStoreRepository storeRepo = mock(HelixReadWriteStoreRepository.class);
    doReturn(testStore).when(storeRepo).getStore(storeName);
    doReturn(storeRepo).when(resources).getStoreMetadataRepository();
    doReturn(5).when(config).getUserStoreVersionRetentionCount();
    mockControllerClients(storeName);

    parentAdmin.cleanupHistoricalVersions(clusterName, storeName, Store.NON_EXISTING_VERSION);
    verify(storeRepo).getStore(storeName);
    ArgumentCaptor<Store> storeCaptor = ArgumentCaptor.forClass(Store.class);
    verify(storeRepo).updateStore(storeCaptor.capture());
    Store capturedStore = storeCaptor.getValue();
    int storeVersionRetentionCount =
        parentAdmin.getMultiClusterConfigs().getCommonConfig().getUserStoreVersionRetentionCount();
    assertEquals(capturedStore.getVersions().size(), storeVersionRetentionCount);

    for (int i = 1; i <= 3; ++i) {
      Assert.assertFalse(capturedStore.containsVersion(i));
    }
    // child region current versions 4,5,6 are persisted
    for (int i = 4; i <= 6; ++i) {
      Assert.assertTrue(capturedStore.containsVersion(i));
    }
    // last two probably failed pushes are persisted.
    for (int i = 9; i <= 10; ++i) {
      Assert.assertTrue(capturedStore.containsVersion(i));
    }
  }

  /**
   * Cross-fabric decision matrix for {@link VeniceParentHelixAdmin#deleteStrandedNonCurrentVersions}. Version 2 is
   * the candidate under test and version 1 is the serving version everywhere, except where version 2 is ONLINE and
   * therefore serving in that fabric. A {@code null} region status means the version is already absent in that
   * fabric. The version is only deleted with positive evidence of abandonment, meaning at least one fabric reports it
   * as ROLLED_BACK or KILLED, and no fabric is still serving or pushing it.
   */
  @DataProvider(name = "strandedVersionEvidence")
  public static Object[][] strandedVersionEvidence() {
    return new Object[][] {
        { "rolled back in one fabric, still PUSHED in the rest", ROLLED_BACK,
            Arrays.asList(ROLLED_BACK, PUSHED, PUSHED), true },
        { "killed in one fabric, still PUSHED in the rest", KILLED, Arrays.asList(KILLED, PUSHED, PUSHED), true },
        { "uniformly PUSHED, so possibly a healthy push awaiting its swap", PUSHED,
            Arrays.asList(PUSHED, PUSHED, PUSHED), false },
        { "already cleaned up in one fabric but never abandoned in any", PUSHED, Arrays.asList(null, PUSHED, PUSHED),
            false },
        { "rolled back in one fabric but still serving in another", ROLLED_BACK,
            Arrays.asList(ROLLED_BACK, ONLINE, PUSHED), false },
        { "rolled back in one fabric but still pushing in another", ROLLED_BACK,
            Arrays.asList(ROLLED_BACK, STARTED, PUSHED), false } };
  }

  @Test(dataProvider = "strandedVersionEvidence")
  public void testDeleteStrandedNonCurrentVersions(
      String scenario,
      VersionStatus parentStatus,
      List<VersionStatus> regionStatuses,
      boolean expectDelete) {
    String storeName = "stranded_store";
    mockParentStoreWithVersions(storeName, parentStatus);
    doReturn(buildStrandedRegionClients(regionStatuses)).when(internalAdmin).getControllerClientMap(anyString());

    parentAdmin.deleteStrandedNonCurrentVersions(clusterName, storeName);

    if (!expectDelete) {
      assertNoAdminMessageSent();
      return;
    }
    AdminOperation adminMessage = verifyAndGetSingleAdminOperation();
    assertEquals(adminMessage.operationType, AdminMessageType.DELETE_OLD_VERSION.getValue(), scenario);
    DeleteOldVersion deleteOldVersion = (DeleteOldVersion) adminMessage.payloadUnion;
    assertEquals(deleteOldVersion.versionNum, 2, scenario);
    assertEquals(deleteOldVersion.storeName.toString(), storeName, scenario);
  }

  /**
   * The ways a fabric's state can be unreadable. Each entry sabotages one region's controller client. All of them
   * must abort the cleanup, since a version cannot be proven abandoned without every fabric's state.
   */
  @DataProvider(name = "unreadableRegion")
  public static Object[][] unreadableRegion() {
    StoreResponse errorResponse = new StoreResponse();
    errorResponse.setError("region unavailable");
    return new Object[][] {
        { "read throws",
            (Consumer<ControllerClient>) client -> doThrow(new VeniceException("child read failed")).when(client)
                .getStore(anyString()) },
        { "error response",
            (Consumer<ControllerClient>) client -> doReturn(errorResponse).when(client).getStore(anyString()) },
        { "null store payload",
            (Consumer<ControllerClient>) client -> doReturn(new StoreResponse()).when(client).getStore(anyString()) },
        { "null response", (Consumer<ControllerClient>) client -> doReturn(null).when(client).getStore(anyString()) } };
  }

  @Test(dataProvider = "unreadableRegion")
  public void testDeleteStrandedNonCurrentVersionsSkipsWhenRegionStoreIsUnreadable(
      String scenario,
      Consumer<ControllerClient> sabotage) {
    String storeName = "stranded_store";
    mockParentStoreWithVersions(storeName, ROLLED_BACK);
    Map<String, ControllerClient> controllerClientMap =
        buildStrandedRegionClients(Arrays.asList(ROLLED_BACK, PUSHED, PUSHED));
    sabotage.accept(controllerClientMap.get("region1"));
    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(anyString());

    parentAdmin.deleteStrandedNonCurrentVersions(clusterName, storeName);

    assertNoAdminMessageSent();
  }

  private void assertNoAdminMessageSent() {
    verify(veniceWriter, never()).put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());
  }

  /**
   * Mocks the parent store returned by the internal admin with version 1 ONLINE (serving) and version 2 in the given
   * status. Version 2 is the stranded/failed-swap version under test.
   */
  private void mockParentStoreWithVersions(String storeName, VersionStatus versionTwoStatus) {
    Version versionOne = mock(Version.class);
    doReturn(1).when(versionOne).getNumber();
    doReturn(ONLINE).when(versionOne).getStatus();
    Version versionTwo = mock(Version.class);
    doReturn(2).when(versionTwo).getNumber();
    doReturn(versionTwoStatus).when(versionTwo).getStatus();
    Store parentStore = mock(Store.class);
    doReturn(Arrays.asList(versionOne, versionTwo)).when(parentStore).getVersions();
    doReturn(parentStore).when(internalAdmin).getStore(clusterName, storeName);
  }

  /**
   * Builds one mocked controller client per region. Version 2 is present with the given status per region, or absent
   * when the status entry is {@code null}. A region serves version 2 when its status there is ONLINE, and version 1
   * otherwise.
   */
  private Map<String, ControllerClient> buildStrandedRegionClients(List<VersionStatus> versionTwoStatusPerRegion) {
    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    for (int i = 0; i < versionTwoStatusPerRegion.size(); i++) {
      VersionStatus versionTwoStatus = versionTwoStatusPerRegion.get(i);
      StoreInfo storeInfo = mock(StoreInfo.class);
      doReturn(versionTwoStatus == ONLINE ? 2 : 1).when(storeInfo).getCurrentVersion();
      if (versionTwoStatus == null) {
        doReturn(Optional.empty()).when(storeInfo).getVersion(2);
      } else {
        Version regionVersionTwo = mock(Version.class);
        doReturn(2).when(regionVersionTwo).getNumber();
        doReturn(versionTwoStatus).when(regionVersionTwo).getStatus();
        doReturn(Optional.of(regionVersionTwo)).when(storeInfo).getVersion(2);
      }
      StoreResponse storeResponse = new StoreResponse();
      storeResponse.setStore(storeInfo);
      ControllerClient client = mock(ControllerClient.class);
      doReturn(storeResponse).when(client).getStore(anyString());
      controllerClientMap.put("region" + i, client);
    }
    return controllerClientMap;
  }

  private void mockControllerClients(String storeName) {
    mockControllerClients(storeName, 4, 5, 6);
  }

  private void mockControllerClients(String storeName, int... regionCurrentVersions) {
    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    Map<String, String> map = new HashMap<>();
    map.put(storeName, "1");

    for (int i = 0; i < regionCurrentVersions.length; i++) {
      ControllerClient client = mock(ControllerClient.class);
      StoreResponse storeResponse = new StoreResponse();
      Store s = TestUtils.createTestStore("s" + i, "test", System.currentTimeMillis());
      s.setCurrentVersion(regionCurrentVersions[i]);
      storeResponse.setStore(StoreInfo.fromStore(s));
      MultiStoreStatusResponse storeStatusResponse = mock(MultiStoreStatusResponse.class);
      doReturn(map).when(storeStatusResponse).getStoreStatusMap();
      doReturn(storeStatusResponse).when(client).getFutureVersions(anyString(), anyString());
      doReturn(storeResponse).when(client).getStore(anyString());
      controllerClientMap.put("region" + i, client);
    }

    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(anyString());
  }

  // get a map of mock client that can return vairable execution status
  Map<ExecutionStatus, ControllerClient> getMockJobStatusQueryClient() {
    Map<ExecutionStatus, ControllerClient> clientMap = new HashMap<>();
    for (ExecutionStatus status: ExecutionStatus.values()) {
      JobStatusQueryResponse response = new JobStatusQueryResponse();
      response.setStatus(status.toString());
      ControllerClient statusClient = mock(ControllerClient.class);
      doReturn(response).when(statusClient).queryJobStatus(anyString(), any());
      clientMap.put(status, statusClient);
    }

    return clientMap;
  }

  @Test
  public void testGetIncrementalPushVersion() {
    String storeName = "testStore";
    parentAdmin.getStore(storeName, clusterName);
    Version incrementalPushVersion = new VersionImpl(storeName, 1);
    assertEquals(
        parentAdmin.getIncrementalPushVersion(incrementalPushVersion, ExecutionStatus.COMPLETED),
        incrementalPushVersion);

    try {
      parentAdmin.getIncrementalPushVersion(incrementalPushVersion, ExecutionStatus.STARTED);
      fail();
    } catch (VeniceException e) {
    }

    try {
      parentAdmin.getIncrementalPushVersion(incrementalPushVersion, ExecutionStatus.ERROR);
      fail();
    } catch (VeniceException e) {
    }

    doReturn(false).when(internalAdmin).isTopicTruncated(eq(Utils.composeRealTimeTopic(storeName)));
    assertEquals(
        parentAdmin.getIncrementalPushVersion(incrementalPushVersion, ExecutionStatus.COMPLETED),
        incrementalPushVersion);

    doReturn(true).when(internalAdmin).isTopicTruncated(anyString());
    assertThrows(
        VeniceException.class,
        () -> parentAdmin.getIncrementalPushVersion(incrementalPushVersion, ExecutionStatus.COMPLETED));
  }

  @Test
  public void testGetExecutionStatus() {
    Map<String, VeniceControllerClusterConfig> configMap = new HashMap<>();
    configMap.put("IGNORED", config);
    configMap.put("mycluster", config);
    parentAdmin = new VeniceParentHelixAdmin(
        internalAdmin,
        new VeniceControllerMultiClusterConfig(configMap),
        mock(MetricsRepository.class));

    Map<ExecutionStatus, ControllerClient> clientMap = getMockJobStatusQueryClient();
    JobStatusQueryResponse failResponse = new JobStatusQueryResponse();
    failResponse.setError("error");
    ControllerClient failClient = mock(ControllerClient.class);
    doReturn(failResponse).when(failClient).queryJobStatus(anyString(), any());
    clientMap.put(null, failClient);

    // Completely failing client that cannot even complete leadership discovery.
    ControllerClient completelyFailingClient = mock(ControllerClient.class);
    doReturn(failResponse).when(completelyFailingClient).queryJobStatus(anyString(), any());
    String completelyFailingExceptionMessage = "Unable to discover leader controller";
    doThrow(new VeniceException(completelyFailingExceptionMessage)).when(completelyFailingClient)
        .getLeaderControllerUrl();

    // Verify clients work as expected
    for (ExecutionStatus status: ExecutionStatus.values()) {
      assertEquals(clientMap.get(status).queryJobStatus("topic", Optional.empty()).getStatus(), status.toString());
    }
    Assert.assertTrue(clientMap.get(null).queryJobStatus("topic", Optional.empty()).isError());

    Map<String, ControllerClient> completeMap = new HashMap<>();
    completeMap.put("cluster", clientMap.get(ExecutionStatus.COMPLETED));
    completeMap.put("cluster2", clientMap.get(ExecutionStatus.COMPLETED));
    completeMap.put("cluster3", clientMap.get(ExecutionStatus.COMPLETED));
    Store store = mock(Store.class);
    doReturn(false).when(store).isIncrementalPushEnabled();
    doReturn(null).when(store).getVersion(anyInt());
    doReturn(VersionStatus.STARTED).when(store).getVersionStatus(anyInt());
    doReturn(store).when(internalAdmin).getStore(anyString(), anyString());
    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class);
    doReturn(mock(ClusterLockManager.class)).when(resources).getClusterLockManager();
    doReturn(resources).when(internalAdmin).getHelixVeniceClusterResources(anyString());
    ReadWriteStoreRepository repository = mock(ReadWriteStoreRepository.class);
    doReturn(repository).when(resources).getStoreMetadataRepository();
    doReturn(store).when(repository).getStore(anyString());
    Version version = mock(Version.class);
    doReturn(version).when(store).getVersion(anyInt());
    doReturn(VersionStatus.CREATED).when(version).getStatus();
    doReturn(Version.PushType.BATCH).when(version).getPushType();
    Admin.OfflinePushStatusInfo offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic1_v1", completeMap);
    Map<String, String> extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.COMPLETED);
    assertEquals(extraInfo.get("cluster"), ExecutionStatus.COMPLETED.toString());
    assertEquals(extraInfo.get("cluster2"), ExecutionStatus.COMPLETED.toString());
    assertEquals(extraInfo.get("cluster3"), ExecutionStatus.COMPLETED.toString());

    completeMap.put("cluster-slow", clientMap.get(ExecutionStatus.NOT_CREATED));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic2_v1", completeMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.NOT_CREATED); // Do we want this to be
                                                                                      // Progress? limitation of
                                                                                      // ordering used in
                                                                                      // aggregation code
    assertEquals(extraInfo.get("cluster"), ExecutionStatus.COMPLETED.toString());
    assertEquals(extraInfo.get("cluster2"), ExecutionStatus.COMPLETED.toString());
    assertEquals(extraInfo.get("cluster3"), ExecutionStatus.COMPLETED.toString());
    assertEquals(extraInfo.get("cluster-slow"), ExecutionStatus.NOT_CREATED.toString());

    Map<String, ControllerClient> progressMap = new HashMap<>();
    progressMap.put("cluster", clientMap.get(ExecutionStatus.NOT_CREATED));
    progressMap.put("cluster3", clientMap.get(ExecutionStatus.NOT_CREATED));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic3_v1", progressMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.NOT_CREATED);
    verify(internalAdmin, never()).truncateKafkaTopic("topic3_v1");
    assertEquals(extraInfo.get("cluster"), ExecutionStatus.NOT_CREATED.toString());
    assertEquals(extraInfo.get("cluster3"), ExecutionStatus.NOT_CREATED.toString());

    progressMap.put("cluster5", clientMap.get(ExecutionStatus.NEW));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic4_v1", progressMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.NEW);
    verify(internalAdmin, never()).truncateKafkaTopic("topic4_v1");
    assertEquals(extraInfo.get("cluster"), ExecutionStatus.NOT_CREATED.toString());
    assertEquals(extraInfo.get("cluster3"), ExecutionStatus.NOT_CREATED.toString());
    assertEquals(extraInfo.get("cluster5"), ExecutionStatus.NEW.toString());

    progressMap.put("cluster7", clientMap.get(ExecutionStatus.PROGRESS));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic5_v1", progressMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.PROGRESS);
    verify(internalAdmin, never()).truncateKafkaTopic("topic5_v1");
    ;
    assertEquals(extraInfo.get("cluster7"), ExecutionStatus.PROGRESS.toString());

    progressMap.put("cluster9", clientMap.get(ExecutionStatus.STARTED));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic6_v1", progressMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.PROGRESS);
    verify(internalAdmin, never()).truncateKafkaTopic("topic6_v1");
    assertEquals(extraInfo.get("cluster9"), ExecutionStatus.STARTED.toString());

    progressMap.put("cluster11", clientMap.get(ExecutionStatus.END_OF_PUSH_RECEIVED));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic7_v1", progressMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.PROGRESS);
    verify(internalAdmin, never()).truncateKafkaTopic("topic7_v1");
    assertEquals(extraInfo.get("cluster11"), ExecutionStatus.END_OF_PUSH_RECEIVED.toString());

    progressMap.put("cluster13", clientMap.get(ExecutionStatus.COMPLETED));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic8_v1", progressMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.PROGRESS);
    verify(internalAdmin, never()).truncateKafkaTopic("topic8_v1");
    assertEquals(extraInfo.get("cluster13"), ExecutionStatus.COMPLETED.toString());

    Map<String, ControllerClient> failCompleteMap = new HashMap<>();
    failCompleteMap.put("cluster", clientMap.get(ExecutionStatus.COMPLETED));
    failCompleteMap.put("cluster2", clientMap.get(ExecutionStatus.COMPLETED));
    failCompleteMap.put("cluster3", clientMap.get(ExecutionStatus.COMPLETED));
    failCompleteMap.put("failcluster", clientMap.get(null));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("mycluster", "topic8_v1", failCompleteMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.UNKNOWN);
    assertEquals(extraInfo.get("cluster"), ExecutionStatus.COMPLETED.toString());
    assertEquals(extraInfo.get("cluster2"), ExecutionStatus.COMPLETED.toString());
    assertEquals(extraInfo.get("cluster3"), ExecutionStatus.COMPLETED.toString());
    assertEquals(extraInfo.get("failcluster"), ExecutionStatus.UNKNOWN.toString());

    // 2 problematic fabrics. One is failing completely and one is returning error response. It should still get the
    // status of other fabrics and return UNKNOWN for the unreachable fabrics.
    failCompleteMap.clear();
    failCompleteMap.put("fabric1", clientMap.get(ExecutionStatus.COMPLETED));
    failCompleteMap.put("fabric2", clientMap.get(ExecutionStatus.COMPLETED));
    failCompleteMap.put("failFabric", clientMap.get(null));
    failCompleteMap.put("completelyFailingFabric", completelyFailingClient);
    offlineJobStatus = parentAdmin.getOffLineJobStatus("mycluster", "topic8_v1", failCompleteMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(extraInfo.get("fabric1"), ExecutionStatus.COMPLETED.toString());
    assertEquals(extraInfo.get("fabric2"), ExecutionStatus.COMPLETED.toString());
    assertEquals(extraInfo.get("failFabric"), ExecutionStatus.UNKNOWN.toString());
    assertEquals(extraInfo.get("completelyFailingFabric"), ExecutionStatus.UNKNOWN.toString());
    Assert.assertTrue(
        offlineJobStatus.getExtraDetails().get("completelyFailingFabric").contains(completelyFailingExceptionMessage));

    Map<String, ControllerClient> errorMap = new HashMap<>();
    errorMap.put("cluster-err", clientMap.get(ExecutionStatus.ERROR));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("mycluster", "topic10_v1", errorMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.ERROR);
    assertEquals(extraInfo.get("cluster-err"), ExecutionStatus.ERROR.toString());

    errorMap.put("cluster-complete", clientMap.get(ExecutionStatus.COMPLETED));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("mycluster", "topic11_v1", errorMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.ERROR);
    assertEquals(extraInfo.get("cluster-complete"), ExecutionStatus.COMPLETED.toString());

    // Test whether errored topics will be truncated or not when 'maxErroredTopicNumToKeep' is > 0.
    parentAdmin.setMaxErroredTopicNumToKeep(2);
    offlineJobStatus = parentAdmin.getOffLineJobStatus("mycluster", "topic12_v1", errorMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    verify(internalAdmin, never()).truncateKafkaTopic("topic12_v1");
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.ERROR);
    // Reset
    parentAdmin.setMaxErroredTopicNumToKeep(0);

    errorMap.put("cluster-new", clientMap.get(ExecutionStatus.NEW));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("mycluster", "topic13_v1", errorMap);
    extraInfo = offlineJobStatus.getExtraInfo();
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.NEW); // Do we want this to be Progress?
                                                                              // limitation of ordering used in
                                                                              // aggregation code
    assertEquals(extraInfo.get("cluster-new"), ExecutionStatus.NEW.toString());

    doReturn(true).when(store).isIncrementalPushEnabled();
    doReturn(store).when(internalAdmin).getStore(anyString(), anyString());
    completeMap.remove("cluster-slow");
    offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic2_v1", completeMap);
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.COMPLETED);
  }

  @Test
  public void testKilledVersionExecutionStatus() {
    Map<ExecutionStatus, ControllerClient> clientMap = getMockJobStatusQueryClient();
    TopicManager topicManager = mock(TopicManager.class);

    Map<String, ControllerClient> notCreatedMap = new HashMap<>();
    notCreatedMap.put("cluster", clientMap.get(ExecutionStatus.ERROR));
    notCreatedMap.put("cluster2", clientMap.get(ExecutionStatus.NOT_CREATED));
    notCreatedMap.put("cluster3", clientMap.get(ExecutionStatus.ERROR));

    Set<PubSubTopic> pubSubTopics = new HashSet<>();
    pubSubTopics.add(pubSubTopicRepository.getTopic("topic_v1"));
    doReturn(pubSubTopics).when(topicManager).listTopics();

    Store store = mock(Store.class);
    doReturn(false).when(store).isIncrementalPushEnabled();
    doReturn(store).when(internalAdmin).getStore(anyString(), anyString());
    doReturn(VersionStatus.STARTED).when(store).getVersionStatus(anyInt());

    Version version = mock(Version.class);
    doReturn(version).when(store).getVersion(anyInt());
    doReturn(VersionStatus.KILLED).when(version).getStatus();
    doReturn(Version.PushType.BATCH).when(version).getPushType();

    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class);
    doReturn(mock(ClusterLockManager.class)).when(resources).getClusterLockManager();
    doReturn(resources).when(internalAdmin).getHelixVeniceClusterResources(anyString());
    ReadWriteStoreRepository repository = mock(ReadWriteStoreRepository.class);
    doReturn(repository).when(resources).getStoreMetadataRepository();
    doReturn(store).when(repository).getStore(anyString());

    Admin.OfflinePushStatusInfo offlineJobStatus =
        parentAdmin.getOffLineJobStatus("IGNORED", "topic1_v1", notCreatedMap);
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.ERROR);
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testDeletedStoreExecutionStatus(boolean isTargetRegionPushWithDeferredSwap) {
    String deletedStoreName = "deleted-store";
    String kafkaTopic = Version.composeKafkaTopic(deletedStoreName, 1);
    Map<String, ControllerClient> clientMap =
        Collections.singletonMap(regionName, getMockJobStatusQueryClient().get(ExecutionStatus.NOT_CREATED));
    doReturn(clientMap).when(internalAdmin).getControllerClientMap(clusterName);
    ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
    doReturn(null).when(repository).getStore(deletedStoreName);

    VeniceNoStoreException exception = expectThrows(
        VeniceNoStoreException.class,
        () -> parentAdmin.getOffLinePushStatus(
            clusterName,
            kafkaTopic,
            Optional.empty(),
            null,
            regionName,
            isTargetRegionPushWithDeferredSwap));

    assertEquals(exception.getStoreName(), deletedStoreName);
    assertEquals(exception.getClusterName(), clusterName);
    assertEquals(exception.getErrorType(), ErrorType.STORE_NOT_FOUND);
    assertEquals(exception.getHttpStatusCode(), HttpStatus.SC_NOT_FOUND);
    verify(internalAdmin, never()).truncateKafkaTopic(anyString());
  }

  @Test
  public void testDeletedVersionExecutionStatus() {
    // A client can keep polling job status for a version after it was deleted (e.g. a killed system push whose
    // stranded version was removed). In that case Store#getVersion returns null and Store#getVersionStatus returns
    // NOT_CREATED. The job status path must not dereference the null version, otherwise the controller returns HTTP
    // 500 for every poll instead of a valid execution status. A deleted version is treated as KILLED, so a
    // non-terminal aggregate status is reported as ERROR and the poller stops instead of waiting for its timeout.
    Map<ExecutionStatus, ControllerClient> clientMap = getMockJobStatusQueryClient();

    Map<String, ControllerClient> errorMap = new HashMap<>();
    errorMap.put("cluster", clientMap.get(ExecutionStatus.ERROR));
    errorMap.put("cluster2", clientMap.get(ExecutionStatus.NOT_CREATED));
    errorMap.put("cluster3", clientMap.get(ExecutionStatus.ERROR));

    Store store = mock(Store.class);
    doReturn(false).when(store).isIncrementalPushEnabled();
    doReturn(store).when(internalAdmin).getStore(anyString(), anyString());
    // Deleted version: getVersion is null and getVersionStatus falls back to NOT_CREATED (see AbstractStore), while the
    // largest used version number shows that v1 was created before.
    doReturn(null).when(store).getVersion(anyInt());
    doReturn(VersionStatus.NOT_CREATED).when(store).getVersionStatus(anyInt());
    doReturn(1).when(store).getLargestUsedVersionNumber();

    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class);
    doReturn(mock(ClusterLockManager.class)).when(resources).getClusterLockManager();
    doReturn(resources).when(internalAdmin).getHelixVeniceClusterResources(anyString());
    ReadWriteStoreRepository repository = mock(ReadWriteStoreRepository.class);
    doReturn(repository).when(resources).getStoreMetadataRepository();
    doReturn(store).when(repository).getStore(anyString());

    Admin.OfflinePushStatusInfo offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic1_v1", errorMap);
    // No NullPointerException; the children aggregate to NOT_CREATED (non-terminal), and the deleted version turns it
    // into a terminal ERROR instead of an HTTP 500.
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.ERROR);

    // A terminal aggregate status is returned as is, and the terminal handling does not dereference the deleted
    // version either.
    errorMap.put("cluster2", clientMap.get(ExecutionStatus.ERROR));
    offlineJobStatus = parentAdmin.getOffLineJobStatus("IGNORED", "topic1_v1", errorMap);
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.ERROR);

    // Same for a target region push with deferred swap, which checks the parent version status separately.
    doReturn(errorMap).when(internalAdmin).getControllerClientMap(anyString());
    offlineJobStatus =
        parentAdmin.getOffLinePushStatus("IGNORED", "topic1_v1", Optional.empty(), null, "cluster", true);
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.ERROR);
  }

  @Test
  public void testNotYetCreatedVersionExecutionStatus() {
    // A client can also poll job status before the push has created the version in the parent, e.g. right after it
    // started the push job. Store#getVersion returns null for it as well, but its number is larger than the largest
    // used version number, so it is not a deleted version: the job status has to stay non-terminal so the client keeps
    // polling, instead of failing the push with ERROR.
    Map<ExecutionStatus, ControllerClient> clientMap = getMockJobStatusQueryClient();

    Map<String, ControllerClient> notCreatedMap = new HashMap<>();
    notCreatedMap.put("cluster", clientMap.get(ExecutionStatus.NOT_CREATED));
    notCreatedMap.put("cluster2", clientMap.get(ExecutionStatus.NOT_CREATED));

    Store store = mock(Store.class);
    doReturn(false).when(store).isIncrementalPushEnabled();
    doReturn(store).when(internalAdmin).getStore(anyString(), anyString());
    // v1 is the largest used version number, and v2 has not been created yet.
    doReturn(null).when(store).getVersion(anyInt());
    doReturn(VersionStatus.NOT_CREATED).when(store).getVersionStatus(anyInt());
    doReturn(1).when(store).getLargestUsedVersionNumber();

    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class);
    doReturn(mock(ClusterLockManager.class)).when(resources).getClusterLockManager();
    doReturn(resources).when(internalAdmin).getHelixVeniceClusterResources(anyString());
    ReadWriteStoreRepository repository = mock(ReadWriteStoreRepository.class);
    doReturn(repository).when(resources).getStoreMetadataRepository();
    doReturn(store).when(repository).getStore(anyString());

    Admin.OfflinePushStatusInfo offlineJobStatus =
        parentAdmin.getOffLineJobStatus("IGNORED", "topic1_v2", notCreatedMap);
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.NOT_CREATED);

    // Same for a target region push with deferred swap.
    doReturn(notCreatedMap).when(internalAdmin).getControllerClientMap(anyString());
    offlineJobStatus =
        parentAdmin.getOffLinePushStatus("IGNORED", "topic1_v2", Optional.empty(), null, "cluster", true);
    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.NOT_CREATED);
  }

  @Test
  public void testTargetRegionDeferredSwapFailureHandledInSamePoll() {
    // In a target region push with deferred swap, the poll that sees the target region fail also moves the parent
    // version from STARTED to ERROR. The terminal handling in that same poll has to see ERROR, so the version status
    // must be read after that update, not before it.
    String storeName = Utils.getUniqueString("testTargetRegionDeferredSwapFailure");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    Version version = new VersionImpl(storeName, 1, "test_push_job_id");
    version.setStatus(STARTED);
    version.setVersionSwapDeferred(true);
    version.setTargetSwapRegion("cluster-err");
    version.setPushType(Version.PushType.STREAM_REPROCESSING);
    store.addVersion(version);
    doReturn(store).when(internalAdmin).getStore(anyString(), anyString());

    HelixVeniceClusterResources resources = mock(HelixVeniceClusterResources.class);
    doReturn(mock(ClusterLockManager.class)).when(resources).getClusterLockManager();
    doReturn(resources).when(internalAdmin).getHelixVeniceClusterResources(anyString());
    ReadWriteStoreRepository repository = mock(ReadWriteStoreRepository.class);
    doReturn(repository).when(resources).getStoreMetadataRepository();
    doReturn(store).when(repository).getStore(anyString());

    Map<ExecutionStatus, ControllerClient> clientMap = getMockJobStatusQueryClient();
    Map<String, ControllerClient> controllerClients = new HashMap<>();
    controllerClients.put("cluster-err", clientMap.get(ExecutionStatus.ERROR));
    controllerClients.put("cluster-complete", clientMap.get(ExecutionStatus.COMPLETED));
    doReturn(controllerClients).when(internalAdmin).getControllerClientMap(anyString());

    Admin.OfflinePushStatusInfo offlineJobStatus = parentAdmin.getOffLinePushStatus(
        clusterName,
        Version.composeKafkaTopic(storeName, 1),
        Optional.empty(),
        null,
        "cluster-err",
        true);

    assertEquals(offlineJobStatus.getExecutionStatus(), ExecutionStatus.ERROR);
    assertEquals(store.getVersionStatus(1), VersionStatus.ERROR);
    verify(internalAdmin).truncateKafkaTopic(Version.composeStreamReprocessingTopic(storeName, 1));
  }

  @Test
  public void testUpdateStore() {
    String storeName = Utils.getUniqueString("testUpdateStore");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    UpdateStoreQueryParams storeQueryParams1 = new UpdateStoreQueryParams().setBlobTransferEnabled(true);
    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.updateStore(clusterName, storeName, storeQueryParams1);

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getValue();
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.UPDATE_STORE.getValue());

    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    Assert.assertTrue(updateStore.blobTransferEnabled);

    long readQuota = 100L;
    boolean readability = true;
    boolean accessControlled = true;
    Map<String, String> testPartitionerParams = new HashMap<>();

    UpdateStoreQueryParams updateStoreQueryParams = new UpdateStoreQueryParams().setEnableReads(readability)
        .setIncrementalPushEnabled(false)
        .setPartitionCount(64)
        .setPartitionerClass("com.linkedin.venice.partitioner.DefaultVenicePartitioner")
        .setPartitionerParams(testPartitionerParams)
        .setReadQuotaInCU(readQuota)
        .setAccessControlled(accessControlled)
        .setCompressionStrategy(CompressionStrategy.GZIP)
        .setHybridRewindSeconds(135L)
        .setHybridOffsetLagThreshold(2000)
        .setHybridBufferReplayPolicy(REWIND_FROM_SOP)
        .setBootstrapToOnlineTimeoutInHours(48)
        .setReplicationFactor(2)
        .setBlobTransferEnabled(false)
        .setMaxRecordSizeBytes(7777)
        .setMaxNearlineRecordSizeBytes(6666);

    parentAdmin.updateStore(clusterName, storeName, updateStoreQueryParams);

    verify(veniceWriter, times(2)).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());
    valueBytes = valueCaptor.getValue();
    schemaId = schemaCaptor.getValue();
    adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    updateStore = (UpdateStore) adminMessage.payloadUnion;
    assertEquals(updateStore.clusterName.toString(), clusterName);
    assertEquals(updateStore.storeName.toString(), storeName);
    assertEquals(updateStore.readQuotaInCU, readQuota, "New read quota should be written into kafka message.");
    assertEquals(updateStore.enableReads, readability, "New read readability should be written into kafka message.");
    assertEquals(
        updateStore.currentVersion,
        AdminConsumptionTask.IGNORED_CURRENT_VERSION,
        "As we don't pass any current version into updateStore, a magic version number should be used to prevent current version being overrided in prod region.");
    Assert.assertNotNull(
        updateStore.hybridStoreConfig,
        "Hybrid store config should result in something not null in the avro object");
    assertEquals(updateStore.hybridStoreConfig.rewindTimeInSeconds, 135L);
    assertEquals(updateStore.hybridStoreConfig.offsetLagThresholdToGoOnline, 2000L);
    assertEquals(updateStore.hybridStoreConfig.bufferReplayPolicy, REWIND_FROM_SOP.getValue());
    assertEquals(updateStore.accessControlled, accessControlled);
    assertEquals(updateStore.bootstrapToOnlineTimeoutInHours, 48);
    assertEquals(updateStore.partitionerConfig.amplificationFactor, 1);
    assertEquals(updateStore.partitionerConfig.partitionerParams.toString(), testPartitionerParams.toString());
    assertEquals(
        updateStore.partitionerConfig.partitionerClass.toString(),
        "com.linkedin.venice.partitioner.DefaultVenicePartitioner");
    assertEquals(updateStore.replicationFactor, 2);
    Assert.assertFalse(updateStore.blobTransferEnabled);
    Assert.assertEquals(updateStore.maxRecordSizeBytes, 7777);
    Assert.assertEquals(updateStore.maxNearlineRecordSizeBytes, 6666);
    Assert.assertNull(updateStore.targetSwapRegion);
    // Disable Access Control
    accessControlled = false;
    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setAccessControlled(accessControlled));

    verify(veniceWriter, times(3)).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());
    valueBytes = valueCaptor.getValue();
    schemaId = schemaCaptor.getValue();
    adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    updateStore = (UpdateStore) adminMessage.payloadUnion;
    assertEquals(updateStore.accessControlled, accessControlled);

    // Update the store twice with the same parameter to make sure get methods in UpdateStoreQueryParams class can work
    // properly.
    parentAdmin.updateStore(clusterName, storeName, updateStoreQueryParams);
    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setNativeReplicationEnabled(true));

    // Verify the correct config was sent via veniceWriter
    verify(veniceWriter, times(5)).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());
    valueBytes = valueCaptor.getValue();
    schemaId = schemaCaptor.getValue();
    adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    updateStore = (UpdateStore) adminMessage.payloadUnion;
    Assert.assertTrue(
        updateStore.nativeReplicationEnabled,
        "Native replication was not set to true after updating the store!");
    // Test exception thrown for unsuccessful partitioner instance creation inside store update.
    try {
      parentAdmin.updateStore(
          clusterName,
          storeName,
          new UpdateStoreQueryParams().setPartitionerClass(InvalidKeySchemaPartitioner.class.getName()));
      fail("The partitioner creation should not be successful");
    } catch (Exception e) {
      Assert.assertTrue(e.getClass().isAssignableFrom(VeniceHttpException.class));
      Assert.assertTrue(e instanceof VeniceHttpException);
      VeniceHttpException veniceHttpException = (VeniceHttpException) e;
      assertEquals(veniceHttpException.getHttpStatusCode(), HttpStatus.SC_BAD_REQUEST);
      assertEquals(veniceHttpException.getErrorType(), ErrorType.INVALID_SCHEMA);
    }
  }

  @Test
  public void testUpdateStoreStorageModeAndExternalStorageReadMode() {
    String storeName = Utils.getUniqueString("testUpdateStoreExternalStorage");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    parentAdmin.initStorageCluster(clusterName);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setStorageMode(StorageMode.DUAL_WRITE)
        .setExternalStorageReadMode(ExternalStorageReadMode.DUAL_MODE_CONSISTENCY_CHECK)
        .setRegionsFilter("dc-0,dc-1");
    parentAdmin.updateStore(clusterName, storeName, params);

    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        any(byte[].class),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    AdminOperation adminMessage =
        adminOperationSerializer.deserialize(ByteBuffer.wrap(valueCaptor.getValue()), schemaCaptor.getValue());
    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;

    assertEquals(updateStore.storageMode, StorageMode.DUAL_WRITE.getValue());
    assertEquals(updateStore.externalStorageReadMode, ExternalStorageReadMode.DUAL_MODE_CONSISTENCY_CHECK.getValue());
    // regionsFilter travels on the admin op but is not added to updatedConfigsList.
    assertEquals(updateStore.regionsFilter.toString(), "dc-0,dc-1");

    List<CharSequence> updatedConfigs = updateStore.updatedConfigsList;
    Assert.assertTrue(
        updatedConfigs.stream().map(CharSequence::toString).anyMatch(name -> name.equals(STORAGE_MODE)),
        "STORAGE_MODE should be tracked in updatedConfigsList: " + updatedConfigs);
    Assert.assertTrue(
        updatedConfigs.stream().map(CharSequence::toString).anyMatch(name -> name.equals(EXTERNAL_STORAGE_READ_MODE)),
        "EXTERNAL_STORAGE_READ_MODE should be tracked in updatedConfigsList: " + updatedConfigs);
    Assert.assertFalse(
        updatedConfigs.stream().map(CharSequence::toString).anyMatch(name -> name.equals(REGIONS_FILTER)),
        "REGIONS_FILTER must not appear in updatedConfigsList (it scopes the op, not a store config): "
            + updatedConfigs);
  }

  @Test
  public void testUpdateStoreNativeReplicationSourceFabric() {
    String storeName = Utils.getUniqueString("testUpdateStore");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    parentAdmin.initStorageCluster(clusterName);
    parentAdmin
        .updateStore(clusterName, storeName, new UpdateStoreQueryParams().setNativeReplicationSourceFabric("dc1"));

    AdminOperation adminMessage = verifyAndGetSingleAdminOperation();
    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    assertEquals(
        updateStore.nativeReplicationSourceFabric.toString(),
        "dc1",
        "Native replication source fabric does not match after updating the store!");
  }

  @Test(description = "Test that update store sets target region swap configs correctly")
  public void testUpdateStoreTargetSwapRegion() {
    String storeName = Utils.getUniqueString("testUpdateStore");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    UpdateStoreQueryParams updateStoreQueryParams = new UpdateStoreQueryParams().setTargetRegionSwap("prod")
        .setTargetRegionSwapWaitTime(100)
        .setIsDavinciHeartbeatReported(false);
    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.updateStore(clusterName, storeName, updateStoreQueryParams);

    AdminOperation adminMessage = verifyAndGetSingleAdminOperation();
    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    Assert.assertEquals(updateStore.targetSwapRegion.toString(), "prod");
    Assert.assertEquals(updateStore.targetSwapRegionWaitTime, 100);
    Assert.assertEquals(updateStore.isDaVinciHeartBeatReported, false);
  }

  @Test
  public void testDisableHybridConfigWhenActiveActiveOrIncPushConfigIsEnabled() {
    String storeName = Utils.getUniqueString("testUpdateStore");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());

    store.setHybridStoreConfig(new HybridStoreConfigImpl(1000, 100, -1, BufferReplayPolicy.REWIND_FROM_EOP));
    store.setActiveActiveReplicationEnabled(true);
    store.setIncrementalPushEnabled(true);
    store.setNativeReplicationEnabled(true);
    store.setChunkingEnabled(true);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    parentAdmin.initStorageCluster(clusterName);
    // When user disable hybrid but also try to manually turn on A/A or Incremental Push, update operation should fail
    // loudly.
    assertThrows(
        () -> parentAdmin.updateStore(
            clusterName,
            storeName,
            new UpdateStoreQueryParams().setHybridRewindSeconds(-1)
                .setHybridOffsetLagThreshold(-1)
                .setActiveActiveReplicationEnabled(true)));
    assertThrows(
        () -> parentAdmin.updateStore(
            clusterName,
            storeName,
            new UpdateStoreQueryParams().setHybridRewindSeconds(-1)
                .setHybridOffsetLagThreshold(-1)
                .setIncrementalPushEnabled(true)));

    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setHybridOffsetLagThreshold(-1).setHybridRewindSeconds(-1));

    AdminOperation adminMessage = verifyAndGetSingleAdminOperation();
    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    Assert.assertFalse(HybridStoreConfigPolicy.isHybrid(updateStore.getHybridStoreConfig()));
    Assert.assertFalse(updateStore.incrementalPushEnabled);
    Assert.assertFalse(updateStore.activeActiveReplicationEnabled);
  }

  @Test
  public void testSetStoreViewConfig() {
    String storeName = Utils.getUniqueString("testUpdateStore");
    setupForStoreViewConfigUpdateTest(storeName);
    Map<String, String> viewConfig = new HashMap<>();
    viewConfig.put(
        "testView",
        "{\"viewClassName\" : \"" + MaterializedView.class.getCanonicalName() + "\", \"viewParameters\" : {\""
            + MaterializedViewParameters.MATERIALIZED_VIEW_PARTITION_COUNT.name() + "\":\"10\"}}");
    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setStoreViews(viewConfig));

    AdminOperation adminMessage = verifyAndGetSingleAdminOperation();
    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    Assert.assertTrue(updateStore.getViews().containsKey("testView"));
  }

  @Test
  public void testSetRePartitionViewConfig() {
    String storeName = Utils.getUniqueString("testUpdateStore");
    setupForStoreViewConfigUpdateTest(storeName);
    Map<String, String> viewConfig = new HashMap<>();
    String rePartitionViewConfigString = "{\"viewClassName\" : \"%s\", \"viewParameters\" : {\"%s\":\"%s\"}}";
    String rePartitionViewName = "rePartitionViewA";
    int rePartitionViewPartitionCount = 10;
    String viewString = String.format(
        rePartitionViewConfigString,
        MaterializedView.class.getCanonicalName(),
        MaterializedViewParameters.MATERIALIZED_VIEW_PARTITION_COUNT.name(),
        rePartitionViewPartitionCount);

    // Invalid re-partition view name
    viewConfig.put(rePartitionViewName + VERSION_SEPARATOR, viewString);
    Assert.assertThrows(
        () -> parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setStoreViews(viewConfig)));

    viewConfig.clear();
    viewConfig.put(rePartitionViewName, viewString);
    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setStoreViews(viewConfig));

    AdminOperation adminMessage = verifyAndGetSingleAdminOperation();
    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    Assert.assertTrue(updateStore.getViews().containsKey(rePartitionViewName));
    Map<String, CharSequence> rePartitionViewParameters =
        updateStore.getViews().get(rePartitionViewName).viewParameters;
    Assert.assertNotNull(rePartitionViewParameters.get(MaterializedViewParameters.MATERIALIZED_VIEW_NAME.name()));
    Assert.assertEquals(
        rePartitionViewParameters.get(MaterializedViewParameters.MATERIALIZED_VIEW_NAME.name()).toString(),
        rePartitionViewName);
    Assert.assertEquals(
        Integer.parseInt(
            rePartitionViewParameters.get(MaterializedViewParameters.MATERIALIZED_VIEW_PARTITION_COUNT.name())
                .toString()),
        rePartitionViewPartitionCount);
  }

  @Test
  public void testInsertStoreViewConfig() {
    String storeName = Utils.getUniqueString("testUpdateStore");
    Store store = setupForStoreViewConfigUpdateTest(storeName);
    store.setViewConfigs(
        Collections.singletonMap("testView", new ViewConfigImpl("testViewClassDummyName", Collections.emptyMap())));
    Map<String, String> viewClassParams = new HashMap<>();
    viewClassParams.put(MaterializedViewParameters.MATERIALIZED_VIEW_PARTITION_COUNT.name(), Integer.toString(10));
    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setViewName("newView")
            .setViewClassName(MaterializedView.class.getCanonicalName())
            .setViewClassParams(viewClassParams));

    AdminOperation adminMessage = verifyAndGetSingleAdminOperation();
    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    assertEquals(updateStore.getViews().size(), 2);
    Assert.assertTrue(updateStore.getViews().containsKey("newView"));
    assertEquals(
        updateStore.getViews().get("newView").viewClassName.toString(),
        MaterializedView.class.getCanonicalName());
  }

  @Test
  public void testInsertMaterializedViewConfig() {
    String storeName = Utils.getUniqueString("testUpdateStore");
    Store store = setupForStoreViewConfigUpdateTest(storeName);
    store.setViewConfigs(
        Collections.singletonMap("testView", new ViewConfigImpl("testViewClassDummyName", Collections.emptyMap())));
    String rePartitionViewName = "rePartitionViewA";
    int rePartitionViewPartitionCount = 10;
    Map<String, String> viewClassParams = new HashMap<>();
    viewClassParams.put(
        MaterializedViewParameters.MATERIALIZED_VIEW_PARTITION_COUNT.name(),
        Integer.toString(rePartitionViewPartitionCount));

    // Invalid re-partition view name
    Assert.assertThrows(
        () -> parentAdmin.updateStore(
            clusterName,
            storeName,
            new UpdateStoreQueryParams().setViewName(rePartitionViewName + VERSION_SEPARATOR)
                .setViewClassName(MaterializedView.class.getCanonicalName())
                .setViewClassParams(viewClassParams)));

    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setViewName(rePartitionViewName)
            .setViewClassName(MaterializedView.class.getCanonicalName())
            .setViewClassParams(viewClassParams));

    AdminOperation adminMessage = verifyAndGetSingleAdminOperation();
    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    assertEquals(updateStore.getViews().size(), 2);
    Assert.assertTrue(updateStore.getViews().containsKey(rePartitionViewName));
    Map<String, CharSequence> rePartitionViewParameters =
        updateStore.getViews().get(rePartitionViewName).viewParameters;
    Assert.assertNotNull(rePartitionViewParameters.get(MaterializedViewParameters.MATERIALIZED_VIEW_NAME.name()));
    Assert.assertEquals(
        rePartitionViewParameters.get(MaterializedViewParameters.MATERIALIZED_VIEW_NAME.name()).toString(),
        rePartitionViewName);
    Assert.assertEquals(
        Integer.parseInt(
            rePartitionViewParameters.get(MaterializedViewParameters.MATERIALIZED_VIEW_PARTITION_COUNT.name())
                .toString()),
        rePartitionViewPartitionCount);
  }

  @Test
  public void testRemoveStoreViewConfig() {
    String storeName = Utils.getUniqueString("testUpdateStore");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    store.setActiveActiveReplicationEnabled(true);
    store.setChunkingEnabled(true);
    store.setViewConfigs(
        Collections.singletonMap(
            "testView",
            new ViewConfigImpl(MaterializedView.class.getCanonicalName(), Collections.emptyMap())));
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setViewName("testView").setDisableStoreView());

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);

    verify(veniceWriter, times(1)).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    assertEquals(updateStore.getViews().size(), 0);
  }

  @Test
  public void testUpdateStoreWithBadPartitionerConfigs() {
    String storeName = Utils.getUniqueString("testUpdateStore");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    parentAdmin.initStorageCluster(clusterName);

    assertThrows(
        () -> parentAdmin.updateStore(
            clusterName,
            storeName,
            new UpdateStoreQueryParams().setPartitionerClass("com.linkedin.im.a.bad.man")));
    verify(veniceWriter, times(0)).put(any(), any(), anyInt());

    Assert.assertThrows(
        () -> parentAdmin
            .updateStore(clusterName, storeName, new UpdateStoreQueryParams().setWriteComputationEnabled(true)));
    verify(veniceWriter, times(0)).put(any(), any(), anyInt());

    Assert.assertThrows(
        () -> parentAdmin
            .updateStore(clusterName, storeName, new UpdateStoreQueryParams().setActiveActiveReplicationEnabled(true)));
    verify(veniceWriter, times(0)).put(any(), any(), anyInt());
  }

  @Test
  public void testAbortMigrationDeleteStore() {
    String storeName = "test-testAbortMigrationCreateStore";
    String owner = "unitTest";
    Store store = TestUtils.createTestStore(storeName, owner, System.currentTimeMillis());

    doReturn(store).when(internalAdmin).getStore(eq(clusterName), eq(storeName));
    doReturn(store).when(internalAdmin).checkPreConditionForDeletion(eq(clusterName), eq(storeName));
    assertTrue(!store.isMigrating());
    parentAdmin.initStorageCluster(clusterName);
    Exception exp = Assert
        .expectThrows(VeniceException.class, () -> parentAdmin.deleteStore(clusterName, storeName, true, 0, true));
    assertEquals(
        "Store test-testAbortMigrationCreateStore's migrating flag is false. Not safe to delete a store "
            + "that is assumed to be migrating without the migrating flag setup as true.",
        exp.getMessage());
  }

  @Test
  public void testDeleteStore() {
    String storeName = "test-testReCreateStore";
    String owner = "unittest";
    Store store = TestUtils.createTestStore(storeName, owner, System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(eq(clusterName), eq(storeName));
    doReturn(store).when(internalAdmin).checkPreConditionForDeletion(eq(clusterName), eq(storeName));

    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.deleteStore(clusterName, storeName, false, 0, true);

    verify(veniceWriter).put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getValue();
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.DELETE_STORE.getValue());

    DeleteStore deleteStore = (DeleteStore) adminMessage.payloadUnion;
    assertEquals(deleteStore.clusterName.toString(), clusterName);
    assertEquals(deleteStore.storeName.toString(), storeName);
    assertEquals(deleteStore.largestUsedVersionNumber, 0);
  }

  @Test
  public void testGetCurrentVersionForMultiRegions() {
    int regionCount = 4;
    Map<String, ControllerClient> controllerClientMap = prepareForCurrentVersionTest(regionCount);
    ParentVersionOrchestrator versionOrchestrator = new ParentVersionOrchestrator(parentAdmin);
    Map<String, Integer> result =
        versionOrchestrator.getCurrentVersionForMultiRegions(clusterName, "test", controllerClientMap);
    assertEquals(result.size(), regionCount, "Should return the current versions for all regions.");
    for (int i = 0; i < regionCount; i++) {
      assertEquals(result.get("region" + i).intValue(), i);
    }
  }

  @Test
  public void testGetClusterProvisionedVeniceUnitsUsesLocalStoreMetadata() {
    Store userStore = TestUtils.createTestStore("user_store", "owner", 0);
    userStore.setVeniceUnits(20);
    Store systemStore = TestUtils.createTestStore(Store.SYSTEM_STORE_NAME_PREFIX + "metadata", "owner", 0);
    systemStore.setVeniceUnits(100);
    doReturn(Arrays.asList(userStore, systemStore)).when(internalAdmin).getAllStores(clusterName);
    doCallRealMethod().when(internalAdmin).getClusterProvisionedVeniceUnits(clusterName);

    assertEquals(parentAdmin.getClusterProvisionedVeniceUnits(clusterName), 20L);
    verify(internalAdmin).getClusterProvisionedVeniceUnits(clusterName);
    doThrow(new VeniceException("Not the leader")).when(internalAdmin).getAllStores(clusterName);
    assertThrows(VeniceException.class, () -> parentAdmin.getClusterProvisionedVeniceUnits(clusterName));
  }

  @Test
  public void testGetLiveStorageNodeCountAcrossChildFabrics() {
    ControllerClient firstClient = mock(ControllerClient.class);
    ControllerClient secondClient = mock(ControllerClient.class);
    Map<String, ControllerClient> clients = new LinkedHashMap<>();
    clients.put("dc-0", firstClient);
    clients.put("dc-1", secondClient);
    doReturn(clients).when(internalAdmin).getControllerClientMap(clusterName);
    LiveStorageNodeCountResponse firstResponse = new LiveStorageNodeCountResponse();
    firstResponse.setLiveStorageNodeCountPerFabric(Collections.singletonMap("dc-0", 3));
    LiveStorageNodeCountResponse secondResponse = new LiveStorageNodeCountResponse();
    secondResponse.setLiveStorageNodeCountPerFabric(Collections.singletonMap("dc-1", 0));
    doReturn(firstResponse).when(firstClient).getLiveStorageNodeCount();
    doReturn(secondResponse).when(secondClient).getLiveStorageNodeCount();

    Map<String, Integer> expected = new HashMap<>();
    expected.put("dc-0", 3);
    expected.put("dc-1", 0);
    assertEquals(parentAdmin.getLiveStorageNodeCount(clusterName), expected);
    verify(firstClient).getLiveStorageNodeCount();
    verify(secondClient).getLiveStorageNodeCount();

    secondResponse.setError("Child unavailable");
    VeniceException error = expectThrows(VeniceException.class, () -> parentAdmin.getLiveStorageNodeCount(clusterName));
    assertTrue(error.getMessage().contains("dc-1"));
    assertTrue(error.getMessage().contains("Child unavailable"));
  }

  @DataProvider
  public Object[][] invalidLiveStorageNodeCounts() {
    Map<String, Integer> extraFabric = new HashMap<>();
    extraFabric.put("dc-0", 1);
    extraFabric.put("dc-1", 2);
    return new Object[][] { { null }, { Collections.emptyMap() }, { Collections.singletonMap("wrong-fabric", 1) },
        { Collections.singletonMap("dc-0", null) }, { Collections.singletonMap("dc-0", -1) }, { extraFabric } };
  }

  @Test(dataProvider = "invalidLiveStorageNodeCounts")
  public void testGetLiveStorageNodeCountRejectsInvalidChildCounts(Map<String, Integer> counts) {
    ControllerClient client = mock(ControllerClient.class);
    doReturn(Collections.singletonMap("dc-0", client)).when(internalAdmin).getControllerClientMap(clusterName);
    LiveStorageNodeCountResponse response = new LiveStorageNodeCountResponse();
    response.setLiveStorageNodeCountPerFabric(counts);
    doReturn(response).when(client).getLiveStorageNodeCount();

    VeniceException error = expectThrows(VeniceException.class, () -> parentAdmin.getLiveStorageNodeCount(clusterName));
    assertTrue(error.getMessage().contains("dc-0"));
    assertTrue(error.getMessage().contains("invalid fabric counts"));
  }

  @Test
  public void testGetLiveStorageNodeCountRejectsChildRequestFailures() {
    ControllerClient client = mock(ControllerClient.class);
    doReturn(Collections.singletonMap("dc-0", client)).when(internalAdmin).getControllerClientMap(clusterName);
    doReturn(null).when(client).getLiveStorageNodeCount();
    VeniceException nullResponseError =
        expectThrows(VeniceException.class, () -> parentAdmin.getLiveStorageNodeCount(clusterName));
    assertTrue(nullResponseError.getMessage().contains("dc-0"));
    assertTrue(nullResponseError.getMessage().contains("null response"));

    VeniceException cause = new VeniceException("Request failed");
    doThrow(cause).when(client).getLiveStorageNodeCount();
    VeniceException requestError =
        expectThrows(VeniceException.class, () -> parentAdmin.getLiveStorageNodeCount(clusterName));
    assertTrue(requestError.getMessage().contains("dc-0"));
    assertSame(requestError.getCause(), cause);
  }

  @Test
  public void testGetLiveStorageNodeCountRequiresParentLeadership() {
    ControllerClient client = mock(ControllerClient.class);
    doReturn(Collections.singletonMap("dc-0", client)).when(internalAdmin).getControllerClientMap(clusterName);
    doThrow(new VeniceException("Not the leader")).when(internalAdmin).checkControllerLeadershipFor(clusterName);

    assertThrows(VeniceException.class, () -> parentAdmin.getLiveStorageNodeCount(clusterName));
    verify(client, never()).getLiveStorageNodeCount();
  }

  @Test
  public void testGetStorageModePerRegion() {
    String storeName = "test_store_per_region_storage_mode";
    Map<String, ControllerClient> controllerClientMap = new HashMap<>();

    ControllerClient dc0Client = mock(ControllerClient.class);
    StoreResponse dc0Response = new StoreResponse();
    Store dc0Store = TestUtils.createTestStore(storeName, "owner", System.currentTimeMillis());
    dc0Store.setStorageMode(StorageMode.DUAL_WRITE);
    dc0Response.setStore(StoreInfo.fromStore(dc0Store));
    doReturn(dc0Response).when(dc0Client).getStore(anyString());
    controllerClientMap.put("dc-0", dc0Client);

    ControllerClient dc1Client = mock(ControllerClient.class);
    StoreResponse dc1Response = new StoreResponse();
    Store dc1Store = TestUtils.createTestStore(storeName, "owner", System.currentTimeMillis());
    dc1Store.setStorageMode(StorageMode.INTERNAL);
    dc1Response.setStore(StoreInfo.fromStore(dc1Store));
    doReturn(dc1Response).when(dc1Client).getStore(anyString());
    controllerClientMap.put("dc-1", dc1Client);

    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(anyString());

    Map<String, StorageMode> result = parentAdmin.getStorageModePerRegion(clusterName, storeName);
    assertEquals(result.size(), 2);
    assertEquals(result.get("dc-0"), StorageMode.DUAL_WRITE);
    assertEquals(result.get("dc-1"), StorageMode.INTERNAL);
  }

  @Test
  public void testGetStorageModePerRegionThrowsOnChildError() {
    String storeName = "test_store_per_region_storage_mode_error";
    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    ControllerClient errorClient = mock(ControllerClient.class);
    StoreResponse errorResponse = new StoreResponse();
    errorResponse.setError("Simulated error fetching store for storage-mode resolution.");
    doReturn(errorResponse).when(errorClient).getStore(anyString());
    controllerClientMap.put("dc-0", errorClient);
    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(anyString());

    assertThrows(VeniceException.class, () -> parentAdmin.getStorageModePerRegion(clusterName, storeName));
  }

  @Test
  public void testGetStorageModePerRegionThrowsOnNullStore() {
    String storeName = "test_store_per_region_storage_mode_null_store";
    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    ControllerClient client = mock(ControllerClient.class);
    // Non-error response whose store payload is null must fail fast with region context rather than NPE.
    StoreResponse nullStoreResponse = new StoreResponse();
    doReturn(nullStoreResponse).when(client).getStore(anyString());
    controllerClientMap.put("dc-0", client);
    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(anyString());

    assertThrows(VeniceException.class, () -> parentAdmin.getStorageModePerRegion(clusterName, storeName));
  }

  /**
   * The parent resolves the regions filter into one call per target region, so only the targeted region's child
   * controller — the one that knows it is the affected region — is asked to downgrade and to count the failure.
   */
  @Test
  public void testUpdateStoreVersionStorageModeTargetsOnlyRequestedRegions() {
    String storeName = "test_store_version_storage_mode_targeted";
    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    ControllerClient dc0Client = mock(ControllerClient.class);
    ControllerClient dc1Client = mock(ControllerClient.class);
    controllerClientMap.put("dc-0", dc0Client);
    controllerClientMap.put("dc-1", dc1Client);
    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(clusterName);

    ControllerResponse response = new ControllerResponse();
    doReturn(response).when(dc1Client)
        .updateStoreVersionStorageMode(
            storeName,
            1,
            StorageMode.INTERNAL,
            null,
            VersionStorageModeUpdateReason.EXTERNAL_WRITE_FAILURE);

    parentAdmin.updateStoreVersionStorageMode(
        clusterName,
        storeName,
        1,
        StorageMode.INTERNAL,
        "dc-1",
        VersionStorageModeUpdateReason.EXTERNAL_WRITE_FAILURE);

    verify(dc0Client, never()).updateStoreVersionStorageMode(anyString(), anyInt(), any(), any(), any());
    verify(dc1Client).updateStoreVersionStorageMode(
        storeName,
        1,
        StorageMode.INTERNAL,
        null,
        VersionStorageModeUpdateReason.EXTERNAL_WRITE_FAILURE);
  }

  /** A caller that supplies no reason must reach the children unchanged, as UNSPECIFIED. */
  @Test
  public void testUpdateStoreVersionStorageModeWithoutReasonForwardsUnspecified() {
    String storeName = "test_store_version_storage_mode_no_reason";
    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    ControllerClient dc0Client = mock(ControllerClient.class);
    controllerClientMap.put("dc-0", dc0Client);
    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(clusterName);

    doReturn(new ControllerResponse()).when(dc0Client)
        .updateStoreVersionStorageMode(
            storeName,
            1,
            StorageMode.INTERNAL,
            null,
            VersionStorageModeUpdateReason.UNSPECIFIED);

    parentAdmin.updateStoreVersionStorageMode(clusterName, storeName, 1, StorageMode.INTERNAL, "dc-0");

    verify(dc0Client).updateStoreVersionStorageMode(
        storeName,
        1,
        StorageMode.INTERNAL,
        null,
        VersionStorageModeUpdateReason.UNSPECIFIED);
  }

  @Test
  public void testUpdateStoreVersionStorageModeThrowsOnChildError() {
    String storeName = "test_store_version_storage_mode_error";
    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    ControllerClient dc0Client = mock(ControllerClient.class);
    controllerClientMap.put("dc-0", dc0Client);
    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(clusterName);

    ControllerResponse errorResponse = new ControllerResponse();
    errorResponse.setError("simulated child failure");
    doReturn(errorResponse).when(dc0Client)
        .updateStoreVersionStorageMode(
            storeName,
            1,
            StorageMode.INTERNAL,
            null,
            VersionStorageModeUpdateReason.EXTERNAL_WRITE_FAILURE);

    assertThrows(
        VeniceException.class,
        () -> parentAdmin.updateStoreVersionStorageMode(
            clusterName,
            storeName,
            1,
            StorageMode.INTERNAL,
            "dc-0",
            VersionStorageModeUpdateReason.EXTERNAL_WRITE_FAILURE));
  }

  @Test
  public void testDeferredRollbackSkipsParentStatusPolling() {
    String rollbackStoreName = "test-deferred-rollback-status";
    doReturn(2).when(store).getCurrentVersion();
    VeniceParentHelixAdmin adminSpy = spy(parentAdmin);
    doReturn(store).when(adminSpy).getStore(clusterName, rollbackStoreName);
    doNothing().when(adminSpy)
        .sendAdminMessageAndWaitForConsumed(eq(clusterName), eq(rollbackStoreName), any(AdminOperation.class));

    ControllerClient childControllerClient = mock(ControllerClient.class);
    doReturn(Collections.singletonMap(regionName, childControllerClient)).when(internalAdmin)
        .getControllerClientMap(clusterName);

    adminSpy.rollbackToBackupVersionForDeferredVersionSwap(clusterName, rollbackStoreName, regionName);

    verify(adminSpy)
        .sendAdminMessageAndWaitForConsumed(eq(clusterName), eq(rollbackStoreName), any(AdminOperation.class));
    verify(childControllerClient, never()).getStore(eq(rollbackStoreName), anyInt());
  }

  @Test
  public void checkNewPushCapacityFromChildrenBlocksWhenChildRolledBackWithinRetention() {
    String store = "npc_from_children_rollback_block";
    long promotionTimestamp = 1_000_000;
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    doReturn(internalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();
    mockNewPushCapacityConfig(mockParentAdmin, TimeUnit.HOURS.toMillis(24), 2, TimeUnit.HOURS.toMillis(1));
    doCallRealMethod().when(mockParentAdmin).checkNewPushCapacityFromChildren(any(), any());
    mockParentAdmin.setTimer(new TestMockTime(promotionTimestamp));

    // Child dc-0 still holds a ROLLED_BACK version within retention -> the parent must block the push.
    Map<String, ControllerClient> map = new HashMap<>();
    map.put("dc-0", childClient(rolledBackOriginStore(store, promotionTimestamp)));
    doReturn(map).when(internalAdmin).getControllerClientMap(anyString());

    assertThrows(VeniceException.class, () -> mockParentAdmin.checkNewPushCapacityFromChildren(clusterName, store));
  }

  @Test
  public void checkNewPushCapacityFromChildrenBlocksWhenChildHasPendingBackupWithinDelay() {
    String store = "npc_from_children_backup_block";
    long currentTimestamp = 1_000_000;
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    doReturn(internalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();
    mockNewPushCapacityConfig(mockParentAdmin, TimeUnit.HOURS.toMillis(24), 2, TimeUnit.HOURS.toMillis(1));
    doCallRealMethod().when(mockParentAdmin).checkNewPushCapacityFromChildren(any(), any());
    TestMockTime mockTime = new TestMockTime(currentTimestamp);
    mockParentAdmin.setTimer(mockTime);

    // Child dc-0 has a KILLED backup pending deletion, promoted just now -> parent must block.
    Map<String, ControllerClient> map = new HashMap<>();
    map.put("dc-0", childClient(backupPendingStore(store, currentTimestamp)));
    doReturn(map).when(internalAdmin).getControllerClientMap(anyString());

    assertThrows(VeniceException.class, () -> mockParentAdmin.checkNewPushCapacityFromChildren(clusterName, store));
    assertEquals(mockTime.getMilliseconds(), currentTimestamp);
  }

  @Test
  public void checkNewPushCapacityFromChildrenSamplesTimeAfterFetchingChildSnapshot() {
    // Fetching the child snapshot costs a cross-region RPC, so a clock read taken before that call
    // is already stale by the round-trip duration when compared against the child's promotion
    // timestamp. Simulate a 50ms RPC across a 20ms retention window: the window has expired by the
    // time the snapshot is in hand, so the rolled-back version must no longer block the push.
    String store = "npc_from_children_time_sampled_after_fetch";
    long promotionTimestamp = 1_000_000;
    long rpcDurationMs = 50;
    long rolledBackRetentionMs = 20;
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    doReturn(internalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();
    mockNewPushCapacityConfig(mockParentAdmin, rolledBackRetentionMs, 2, TimeUnit.HOURS.toMillis(1));
    doCallRealMethod().when(mockParentAdmin).checkNewPushCapacityFromChildren(any(), any());
    TestMockTime mockTime = new TestMockTime(promotionTimestamp);
    mockParentAdmin.setTimer(mockTime);

    ControllerClient slowClient = mock(ControllerClient.class);
    StoreResponse response = new StoreResponse();
    response.setStore(StoreInfo.fromStore(rolledBackOriginStore(store, promotionTimestamp)));
    doAnswer(invocation -> {
      mockTime.addMilliseconds(rpcDurationMs);
      return response;
    }).when(slowClient).getStore(anyString(), anyInt());
    doReturn(Collections.singletonMap("dc-0", slowClient)).when(internalAdmin).getControllerClientMap(anyString());

    mockParentAdmin.checkNewPushCapacityFromChildren(clusterName, store);
  }

  @Test
  public void checkNewPushCapacityFromChildrenAllowsWhenChildrenClean() {
    // LIVE child status shows neither a rolled-back version nor a backup pending deletion, so the
    // push must be allowed rather than blocked on (potentially stale) parent metadata.
    String store = "npc_from_children_allow";
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    doReturn(internalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();
    mockNewPushCapacityConfig(mockParentAdmin, TimeUnit.HOURS.toMillis(24), 2, TimeUnit.HOURS.toMillis(1));
    doCallRealMethod().when(mockParentAdmin).checkNewPushCapacityFromChildren(any(), any());

    Map<String, ControllerClient> map = new HashMap<>();
    map.put("dc-0", childClient(noBackupPendingStore(store)));
    map.put("dc-1", childClient(noBackupPendingStore(store)));
    doReturn(map).when(internalAdmin).getControllerClientMap(anyString());

    // Should not throw — all children are clean for both guards.
    mockParentAdmin.checkNewPushCapacityFromChildren(clusterName, store);
  }

  @Test
  public void checkNewPushCapacityFromChildrenSkipsErroredRegion() {
    // A transient child-query failure must not wedge pushes: the errored region is skipped.
    String store = "npc_from_children_error";
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    doReturn(internalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();
    mockNewPushCapacityConfig(mockParentAdmin, TimeUnit.HOURS.toMillis(24), 2, TimeUnit.HOURS.toMillis(1));
    doCallRealMethod().when(mockParentAdmin).checkNewPushCapacityFromChildren(any(), any());

    ControllerClient errorClient = mock(ControllerClient.class);
    StoreResponse errorResponse = new StoreResponse();
    errorResponse.setError("Simulated error fetching store for new-push capacity checks.");
    doReturn(errorResponse).when(errorClient).getStore(anyString(), anyInt());
    Map<String, ControllerClient> map = new HashMap<>();
    map.put("dc-0", errorClient);
    doReturn(map).when(internalAdmin).getControllerClientMap(anyString());

    // Should not throw — the errored region is skipped.
    mockParentAdmin.checkNewPushCapacityFromChildren(clusterName, store);
  }

  @Test
  public void checkNewPushCapacityFromChildrenSkipsWhenNoChildClients() {
    // No children to verify against. Parent metadata can be stale, so we must NOT fall back to
    // enforcing against it (that is the false-block this check exists to avoid) -> allow the push.
    String store = "npc_from_children_no_clients";
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    doReturn(internalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();
    mockNewPushCapacityConfig(mockParentAdmin, TimeUnit.HOURS.toMillis(24), 2, TimeUnit.HOURS.toMillis(1));
    doCallRealMethod().when(mockParentAdmin).checkNewPushCapacityFromChildren(any(), any());
    doReturn(new HashMap<String, ControllerClient>()).when(internalAdmin).getControllerClientMap(anyString());

    // Should not throw.
    mockParentAdmin.checkNewPushCapacityFromChildren(clusterName, store);
  }

  @Test
  public void checkNewPushCapacityFromChildrenSkipsRegionWhenGetStoreThrows() {
    // ControllerClient#getStore can throw (e.g. VeniceHttpException/leader-discovery); a throw must
    // be treated as a skipped region, not abort push-start.
    String store = "npc_from_children_throws";
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    doReturn(internalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();
    mockNewPushCapacityConfig(mockParentAdmin, TimeUnit.HOURS.toMillis(24), 2, TimeUnit.HOURS.toMillis(1));
    doCallRealMethod().when(mockParentAdmin).checkNewPushCapacityFromChildren(any(), any());

    ControllerClient throwingClient = mock(ControllerClient.class);
    doThrow(new VeniceException("Simulated getStore failure")).when(throwingClient).getStore(anyString(), anyInt());
    Map<String, ControllerClient> map = new HashMap<>();
    map.put("dc-0", throwingClient);
    doReturn(map).when(internalAdmin).getControllerClientMap(anyString());

    // Should not throw — the region is skipped.
    mockParentAdmin.checkNewPushCapacityFromChildren(clusterName, store);
  }

  @Test
  public void checkNewPushCapacityFromChildrenSkipsRegionWhenChildVersionsNull() {
    // StoreInfo defaults versions to null; a null-versions payload must be skipped, not NPE and
    // abort push-start.
    String store = "npc_from_children_null_versions";
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    doReturn(internalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();
    mockNewPushCapacityConfig(mockParentAdmin, TimeUnit.HOURS.toMillis(24), 2, TimeUnit.HOURS.toMillis(1));
    doCallRealMethod().when(mockParentAdmin).checkNewPushCapacityFromChildren(any(), any());

    ControllerClient nullVersionsClient = mock(ControllerClient.class);
    StoreResponse response = new StoreResponse();
    response.setStore(new StoreInfo()); // versions default to null
    doReturn(response).when(nullVersionsClient).getStore(anyString(), anyInt());
    Map<String, ControllerClient> map = new HashMap<>();
    map.put("dc-0", nullVersionsClient);
    doReturn(map).when(internalAdmin).getControllerClientMap(anyString());

    // Should not throw — the region is skipped.
    mockParentAdmin.checkNewPushCapacityFromChildren(clusterName, store);
  }

  private void mockNewPushCapacityConfig(
      VeniceParentHelixAdmin admin,
      long retentionMs,
      int minVersions,
      long cleanupDelayMs) {
    VeniceControllerClusterConfig clusterConfig = mock(VeniceControllerClusterConfig.class);
    doReturn(retentionMs).when(clusterConfig).getRolledBackVersionRetentionMs();
    doReturn(cleanupDelayMs).when(clusterConfig).getBackupVersionMinCleanupDelayMs();
    VeniceControllerMultiClusterConfig multiConfig = mock(VeniceControllerMultiClusterConfig.class);
    doReturn(clusterConfig).when(multiConfig).getControllerConfig(anyString());
    doReturn(minVersions).when(multiConfig).getMinNumberOfStoreVersionsToPreserve();
    doReturn(multiConfig).when(admin).getMultiClusterConfigs();
    doCallRealMethod().when(admin).setTimer(any());
    admin.setTimer(new TestMockTime(System.currentTimeMillis()));
  }

  private static Store backupPendingStore(String storeName, long promotionTimestamp) {
    Store store = TestUtils.createTestStore(storeName, "owner", promotionTimestamp);
    store.addVersion(new VersionImpl(storeName, 1, "push1"));
    store.addVersion(new VersionImpl(storeName, 2, "push2"));
    // v1 KILLED is always pending deletion (canDelete); v2 was just promoted -> within cleanup delay.
    store.updateVersionStatus(1, VersionStatus.KILLED);
    store.updateVersionStatus(2, VersionStatus.ONLINE);
    store.setCurrentVersion(2);
    store.setLatestVersionPromoteToCurrentTimestamp(promotionTimestamp);
    return store;
  }

  private static Store noBackupPendingStore(String storeName) {
    Store store = TestUtils.createTestStore(storeName, "owner", System.currentTimeMillis());
    store.addVersion(new VersionImpl(storeName, 1, "push1"));
    // Only the current version exists, so nothing is pending deletion.
    store.updateVersionStatus(1, VersionStatus.ONLINE);
    store.setCurrentVersion(1);
    store.setLatestVersionPromoteToCurrentTimestamp(System.currentTimeMillis());
    return store;
  }

  private static ControllerClient childClient(Store store) {
    ControllerClient client = mock(ControllerClient.class);
    StoreResponse response = new StoreResponse();
    response.setStore(StoreInfo.fromStore(store));
    doReturn(response).when(client).getStore(anyString(), anyInt());
    return client;
  }

  private static Store rolledBackOriginStore(String storeName, long promotionTimestamp) {
    Store store = TestUtils.createTestStore(storeName, "owner", promotionTimestamp);
    store.addVersion(new VersionImpl(storeName, 1, "push1"));
    store.addVersion(new VersionImpl(storeName, 2, "push2"));
    store.updateVersionStatus(1, VersionStatus.ONLINE);
    store.updateVersionStatus(2, VersionStatus.ROLLED_BACK);
    store.setCurrentVersion(1);
    store.setLatestVersionPromoteToCurrentTimestamp(promotionTimestamp);
    return store;
  }

  @Test
  public void testGetCurrentVersionForMultiRegionsWithError() {
    int regionCount = 4;
    Map<String, ControllerClient> controllerClientMap = prepareForCurrentVersionTest(regionCount - 1);
    ControllerClient errorClient = mock(ControllerClient.class);
    StoreResponse errorResponse = new StoreResponse();
    errorResponse.setError("Error getting store for testing.");
    doReturn(errorResponse).when(errorClient).getStore(anyString());
    controllerClientMap.put("region4", errorClient);

    ParentVersionOrchestrator versionOrchestrator = new ParentVersionOrchestrator(parentAdmin);
    Map<String, Integer> result =
        versionOrchestrator.getCurrentVersionForMultiRegions(clusterName, "test", controllerClientMap);
    assertEquals(result.size(), regionCount, "Should return the current versions for all regions.");
    for (int i = 0; i < regionCount - 1; i++) {
      assertEquals(result.get("region" + i).intValue(), i);
    }
    assertEquals(
        result.get("region4").intValue(),
        AdminConsumptionTask.IGNORED_CURRENT_VERSION,
        "Met an error while querying a current version from a region, should return -1.");
  }

  private Map<String, ControllerClient> prepareForCurrentVersionTest(int regionCount) {
    Map<String, ControllerClient> controllerClientMap = new HashMap<>();

    for (int i = 0; i < regionCount; i++) {
      ControllerClient client = mock(ControllerClient.class);
      StoreResponse storeResponse = new StoreResponse();
      Store s = TestUtils.createTestStore("s" + i, "test", System.currentTimeMillis());
      s.setCurrentVersion(i);
      storeResponse.setStore(StoreInfo.fromStore(s));
      doReturn(storeResponse).when(client).getStore(anyString());
      controllerClientMap.put("region" + i, client);
    }
    return controllerClientMap;
  }

  @Test
  public void testGetTopicForCurrentPushJob() {
    String storeName = Utils.getUniqueString("test-store");
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    doReturn(internalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();
    ControllerClient client = mock(ControllerClient.class);
    Map<String, ControllerClient> map = new HashMap<>();
    map.put("dc-0", client);
    doReturn(map).when(internalAdmin).getControllerClientMap(anyString());
    Map<String, VeniceControllerClusterConfig> configMap = new HashMap<>();
    configMap.put(clusterName, config);
    doReturn(new VeniceControllerMultiClusterConfig(configMap)).when(mockParentAdmin).getMultiClusterConfigs();
    HelixVeniceClusterResources clusterResources = internalAdmin.getHelixVeniceClusterResources(clusterName);
    doReturn(clusterResources).when(internalAdmin).getHelixVeniceClusterResources(clusterName);
    doCallRealMethod().when(mockParentAdmin).getTopicForCurrentPushJob(clusterName, storeName, false, false);

    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);
    VersionImpl version = new VersionImpl(storeName, 1, "test_push_id");
    version.setStatus(VersionStatus.ONLINE);
    store.addVersion(version);
    doReturn(store).when(mockParentAdmin).getStore(clusterName, storeName);
    StoreResponse response = mock(StoreResponse.class);
    StoreInfo info = mock(StoreInfo.class);
    doReturn(response).when(client).getStore(anyString());
    doReturn(info).when(response).getStore();
    doReturn(new StoreVersionInfo(store, store.getVersion(1))).when(internalAdmin)
        .waitVersion(eq(clusterName), eq(storeName), eq(1), any());

    // Latest version ONLINE: the push already completed, so the parent allows the next push through
    // (returns empty) WITHOUT polling offline push status. Any pending deferred-swap roll-forward is
    // orchestrated by DeferredVersionSwapService and a subsequent push simply supersedes it.
    Assert.assertFalse(mockParentAdmin.getTopicForCurrentPushJob(clusterName, storeName, false, false).isPresent());
    verify(mockParentAdmin, never()).getOffLinePushStatus(eq(clusterName), anyString());

    Optional<String> currentPush;

    version = new VersionImpl(storeName, 2, "test_push_id");
    version.setStatus(VersionStatus.KILLED);
    store.addVersion(version);
    doReturn(store).when(mockParentAdmin).getStore(clusterName, storeName);
    response = mock(StoreResponse.class);
    info = mock(StoreInfo.class);
    doReturn(response).when(client).getStore(anyString());
    doReturn(info).when(response).getStore();
    doReturn(new StoreVersionInfo(store, store.getVersion(1))).when(internalAdmin)
        .waitVersion(eq(clusterName), eq(storeName), eq(1), any());
    currentPush = mockParentAdmin.getTopicForCurrentPushJob(clusterName, storeName, false, false);
    Assert.assertFalse(currentPush.isPresent());

    // Latest version in ROLLED_BACK status: parent treats this as terminal and lets a new push
    // proceed (returns empty), matching the behavior for KILLED / ERROR.
    Store rolledBackStore = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);
    VersionImpl rolledBackVersion = new VersionImpl(storeName, 1, "test_push_id");
    rolledBackVersion.setStatus(VersionStatus.ROLLED_BACK);
    rolledBackStore.addVersion(rolledBackVersion);
    doReturn(rolledBackStore).when(mockParentAdmin).getStore(clusterName, storeName);
    Assert.assertFalse(mockParentAdmin.getTopicForCurrentPushJob(clusterName, storeName, false, false).isPresent());

    // Latest version in PARTIALLY_ONLINE status (parent-only state from region-filtered rollback):
    // also treated as terminal — return empty so the next push isn't blocked waiting on a state
    // that will never become ONLINE on the parent.
    Store partiallyOnlineStore = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);
    VersionImpl partiallyOnlineVersion = new VersionImpl(storeName, 1, "test_push_id");
    partiallyOnlineVersion.setStatus(VersionStatus.PARTIALLY_ONLINE);
    partiallyOnlineStore.addVersion(partiallyOnlineVersion);
    doReturn(partiallyOnlineStore).when(mockParentAdmin).getStore(clusterName, storeName);
    Assert.assertFalse(mockParentAdmin.getTopicForCurrentPushJob(clusterName, storeName, false, false).isPresent());

    // Latest version in NOT_CREATED status (e.g. the rolling-deployment fallback for an unrecognized
    // status id, see VersionStatus#getVersionStatusFromInt): documented to be inert and non-blocking,
    // so the parent returns empty and lets a new push proceed.
    Store notCreatedStore = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);
    VersionImpl notCreatedVersion = new VersionImpl(storeName, 1, "test_push_id");
    notCreatedVersion.setStatus(VersionStatus.NOT_CREATED);
    notCreatedStore.addVersion(notCreatedVersion);
    doReturn(notCreatedStore).when(mockParentAdmin).getStore(clusterName, storeName);
    Assert.assertFalse(mockParentAdmin.getTopicForCurrentPushJob(clusterName, storeName, false, false).isPresent());
  }

  @Test
  public void testGetTopicForCurrentPushJobBlocksInProgressVersion() {
    // Regression coverage for the in-progress branch of getTopicForCurrentPushJob. Terminal statuses
    // early-exit (see testGetTopicForCurrentPushJob); a non-terminal latest version must instead block
    // the next push immediately and return the in-flight topic, without polling getOffLinePushStatus.
    // STARTED is not polled because a terminal job-status poll only reflects ingestion completion, not
    // deferred version-swap completion, so polling could let a concurrent push slip in during the
    // STARTED -> PUSHED transition. This guards the stuck-push prevention behavior.
    String storeName = Utils.getUniqueString("test-store");
    VeniceParentHelixAdmin mockParentAdmin = mock(VeniceParentHelixAdmin.class);
    doReturn(internalAdmin).when(mockParentAdmin).getVeniceHelixAdmin();
    ControllerClient client = mock(ControllerClient.class);
    Map<String, ControllerClient> map = new HashMap<>();
    map.put("dc-0", client);
    doReturn(map).when(internalAdmin).getControllerClientMap(anyString());
    Map<String, VeniceControllerClusterConfig> configMap = new HashMap<>();
    configMap.put(clusterName, config);
    doReturn(new VeniceControllerMultiClusterConfig(configMap)).when(mockParentAdmin).getMultiClusterConfigs();
    HelixVeniceClusterResources clusterResources = internalAdmin.getHelixVeniceClusterResources(clusterName);
    doReturn(clusterResources).when(internalAdmin).getHelixVeniceClusterResources(clusterName);
    doCallRealMethod().when(mockParentAdmin).getTopicForCurrentPushJob(clusterName, storeName, false, false);

    String latestTopic = storeName + "_v1";

    // CREATED and PUSHED always block the next push immediately and return the in-flight topic, without
    // polling offline push status.
    for (VersionStatus status: Arrays.asList(VersionStatus.CREATED, VersionStatus.PUSHED)) {
      doReturn(inProgressStore(storeName, status)).when(mockParentAdmin).getStore(clusterName, storeName);
      Optional<String> currentPush = mockParentAdmin.getTopicForCurrentPushJob(clusterName, storeName, false, false);
      Assert.assertTrue(currentPush.isPresent(), "Expected status " + status + " to block the next push");
      assertEquals(currentPush.get(), latestTopic);
    }

    doReturn(inProgressStore(storeName, VersionStatus.STARTED)).when(mockParentAdmin).getStore(clusterName, storeName);
    Optional<String> currentPush = mockParentAdmin.getTopicForCurrentPushJob(clusterName, storeName, false, false);
    Assert.assertTrue(currentPush.isPresent(), "Expected non-current STARTED version to block the next push");
    assertEquals(currentPush.get(), latestTopic);

    Store currentStartedStore = inProgressStore(storeName, VersionStatus.STARTED);
    currentStartedStore.setCurrentVersion(1);
    doReturn(currentStartedStore).when(mockParentAdmin).getStore(clusterName, storeName);
    currentPush = mockParentAdmin.getTopicForCurrentPushJob(clusterName, storeName, false, false);
    Assert.assertFalse(
        currentPush.isPresent(),
        "A non-deferred STARTED version that is already current should not block the next push");

    Store deferredCurrentStartedStore = inProgressStore(storeName, VersionStatus.STARTED);
    deferredCurrentStartedStore.setCurrentVersion(1);
    deferredCurrentStartedStore.deleteVersion(1);
    VersionImpl deferredVersion = new VersionImpl(storeName, 1, "test_push_id");
    deferredVersion.setStatus(VersionStatus.STARTED);
    deferredVersion.setVersionSwapDeferred(true);
    deferredCurrentStartedStore.addVersion(deferredVersion);
    doReturn(deferredCurrentStartedStore).when(mockParentAdmin).getStore(clusterName, storeName);
    currentPush = mockParentAdmin.getTopicForCurrentPushJob(clusterName, storeName, false, false);
    Assert.assertTrue(
        currentPush.isPresent(),
        "A deferred-swap STARTED version should block even if it is already current");
    assertEquals(currentPush.get(), latestTopic);
    verify(mockParentAdmin, never()).getOffLinePushStatus(eq(clusterName), anyString());
  }

  private Store inProgressStore(String storeName, VersionStatus status) {
    Store store = new ZKStore(
        storeName,
        "test_owner",
        1,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        1);
    VersionImpl version = new VersionImpl(storeName, 1, "test_push_id");
    version.setStatus(status);
    store.addVersion(version);
    return store;
  }

  public void testAdminCanKillLingeringVersion(boolean isIncrementalPush) {
    try (PartialMockVeniceParentHelixAdmin partialMockParentAdmin =
        new PartialMockVeniceParentHelixAdmin(internalAdmin, config)) {
      long startTime = System.currentTimeMillis();
      TestMockTime mockTime = new TestMockTime(startTime);
      partialMockParentAdmin.setTimer(mockTime);
      mockTime.addMilliseconds(TimeUnit.HOURS.toMillis(30));
      String storeName = "test_store";
      String existingTopicName = storeName + "_v1";
      Store store = mock(Store.class);
      Version version = new VersionImpl(storeName, 1, "test-push");
      version.setStatus(VersionStatus.STARTED);
      partialMockParentAdmin.setOfflineJobStatus(ExecutionStatus.STARTED);
      String newPushJobId = "new-test-push";
      Version newVersion = new VersionImpl(storeName, 2, newPushJobId);

      doReturn(24).when(store).getBootstrapToOnlineTimeoutInHours();
      doReturn(-1).when(store).getRmdVersion();
      doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
      doReturn(1).when(store).getLargestUsedVersionNumber();
      doReturn(version).when(store).getVersion(1);
      doReturn(new StoreVersionInfo(store, version)).when(internalAdmin)
          .waitVersion(eq(clusterName), eq(storeName), eq(version.getNumber()), any());
      List<PubSubTopic> pubSubTopics =
          Arrays.asList(pubSubTopicRepository.getTopic(topicName), pubSubTopicRepository.getTopic(existingTopicName));
      doReturn(new HashSet<>(pubSubTopics)).when(topicManager).listTopics();
      doReturn(new Pair<>(true, newVersion)).when(internalAdmin)
          .addVersionAndTopicOnly(
              clusterName,
              storeName,
              newPushJobId,
              VERSION_ID_UNSET,
              3,
              3,
              false,
              true,
              Version.PushType.BATCH,
              null,
              null,
              Optional.empty(),
              -1,
              -1,
              1,
              Optional.empty(),
              false,
              null,
              -1,
              DEFAULT_RT_VERSION_NUMBER,
              -1,
              false);

      VeniceWriter veniceWriter = mock(VeniceWriter.class);
      partialMockParentAdmin.setVeniceWriterForCluster(clusterName, veniceWriter);
      doReturn(
          CompletableFuture.completedFuture(
              new SimplePubSubProduceResultImpl(topicName, partitionId, mock(PubSubPosition.class), -1)))
          .when(veniceWriter)
          .put(any(), any(), anyInt(), any(), any(), anyLong(), any(), any(), any(), any());
      mockControllerClients(storeName);

      if (isIncrementalPush) {
        /**
         * Parent shouldn't allow an incremental push happen on an incompleted batch push;
         * notice that the batch push might already be completed but is reported as incompleted
         * due to transient issues. Either way, incremental push should fail.
         */
        try {
          partialMockParentAdmin.incrementVersionIdempotent(
              clusterName,
              storeName,
              newPushJobId,
              3,
              3,
              Version.PushType.INCREMENTAL,
              false,
              true,
              null,
              Optional.empty(),
              Optional.empty(),
              -1,
              -1,
              Optional.empty(),
              false,
              null,
              -1,
              -1);
          fail("Incremental push should fail if the previous batch push is not in COMPLETE state.");
        } catch (Exception e) {
          /**
           * Make sure that parent will not kill previous batch push.
           */
          Assert.assertFalse(partialMockParentAdmin.isJobKilled(version.kafkaTopicName()));
        }
      } else {
        assertEquals(
            partialMockParentAdmin.incrementVersionIdempotent(
                clusterName,
                storeName,
                newPushJobId,
                3,
                3,
                Version.PushType.BATCH,
                false,
                true,
                null,
                Optional.empty(),
                Optional.empty(),
                -1,
                -1,
                Optional.empty(),
                false,
                null,
                -1,
                -1),
            newVersion,
            "Unexpected new version returned by incrementVersionIdempotent");
        // Parent should kill the lingering job.
        Assert.assertTrue(partialMockParentAdmin.isJobKilled(version.kafkaTopicName()));
      }
    }
  }

  @Test
  public void testAdminMessageIsolation() {
    String storeA = "test_store_A";
    String storeB = "test_store_B";
    Version storeAVersion = new VersionImpl(storeA, 1, "");
    Version storeBVersion = new VersionImpl(storeB, 1, "");

    doReturn(new Pair<>(true, storeAVersion)).when(internalAdmin)
        .addVersionAndTopicOnly(
            clusterName,
            storeA,
            "",
            VERSION_ID_UNSET,
            3,
            3,
            true,
            false,
            Version.PushType.BATCH,
            null,
            null,
            Optional.empty(),
            -1,
            -1,
            0,
            Optional.empty(),
            false,
            null,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false);
    doReturn(new Pair<>(true, storeBVersion)).when(internalAdmin)
        .addVersionAndTopicOnly(
            clusterName,
            storeB,
            "",
            VERSION_ID_UNSET,
            3,
            3,
            true,
            false,
            Version.PushType.BATCH,
            null,
            null,
            Optional.empty(),
            -1,
            -1,
            0,
            Optional.empty(),
            false,
            null,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false);
    doReturn(new Exception("test")).when(internalAdmin).getLastExceptionForStore(clusterName, storeA);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeA);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeB);
    doReturn(0).when(store).getLargestUsedRTVersionNumber();

    try {
      parentAdmin.incrementVersionIdempotent(clusterName, storeA, "", 3, 3);
      fail("Admin operations to a store with existing exception should be blocked");
    } catch (VeniceException e) {
      Assert.assertTrue(e.getMessage().contains("due to existing exception"));
    }
    // store B should still be able to process admin operations.
    assertEquals(
        parentAdmin.incrementVersionIdempotent(clusterName, storeB, "", 3, 3),
        storeBVersion,
        "Unexpected new version returned");

    doReturn(null).when(internalAdmin).getLastExceptionForStore(clusterName, storeA);
    // Store A is unblocked and should be able to process admin operations now.
    assertEquals(
        parentAdmin.incrementVersionIdempotent(clusterName, storeA, "", 3, 3),
        storeAVersion,
        "Unexpected new version returned");
  }

  /**
   * all ACL related api should throw exception as the autorizerservice is not enabled here.
   */
  @Test
  public void testAclException() {
    String storeName = "test-store-authorizer";
    assertThrows(
        VeniceUnsupportedOperationException.class,
        () -> parentAdmin.updateAclForStore(clusterName, storeName, ""));
    assertThrows(VeniceUnsupportedOperationException.class, () -> parentAdmin.getAclForStore(clusterName, storeName));
    assertThrows(
        VeniceUnsupportedOperationException.class,
        () -> parentAdmin.deleteAclForStore(clusterName, storeName));
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testHybridAndIncrementalUpdateStoreCommands(boolean aaEnabled) {
    String storeName = Utils.getUniqueString("testUpdateStore");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setHybridOffsetLagThreshold(20000).setHybridRewindSeconds(60));

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getValue();
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.UPDATE_STORE.getValue());

    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    assertEquals(updateStore.hybridStoreConfig.offsetLagThresholdToGoOnline, 20000);
    assertEquals(updateStore.hybridStoreConfig.rewindTimeInSeconds, 60);

    store.setActiveActiveReplicationEnabled(aaEnabled);
    store.setHybridStoreConfig(new HybridStoreConfigImpl(60, 20000, 0, BufferReplayPolicy.REWIND_FROM_EOP));
    // Incremental push can be enabled on a hybrid store, default inc push policy is inc push to RT now
    if (aaEnabled) {
      parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setIncrementalPushEnabled(true));
      // veniceWriter.put will be called again for the second update store command
      verify(veniceWriter, times(2)).put(
          keyCaptor.capture(),
          valueCaptor.capture(),
          schemaCaptor.capture(),
          any(),
          any(),
          anyLong(),
          any(),
          any(),
          any(),
          any());
    } else {
      assertThrows(
          () -> parentAdmin
              .updateStore(clusterName, storeName, new UpdateStoreQueryParams().setIncrementalPushEnabled(true)));
    }
  }

  @Test
  public void testSetVersionShouldFailOnParentController() {
    try {
      parentAdmin.setStoreCurrentVersion(clusterName, "any_store", 1);
      fail("Set version should not be allowed on parent controllers.");
    } catch (VeniceUnsupportedOperationException e) {
      // Expected
    } catch (Throwable e) {
      fail("SetVersion command on parent controller should fail with VeniceUnsupportedOperationException");
    }
  }

  @Test
  public void testSendAdminMessageAcquiresClusterReadLock() {
    parentAdmin.initStorageCluster(clusterName);
    String storeName = "test-store";
    String owner = "test-owner";
    String keySchemaStr = "\"string\"";
    String valueSchemaStr = "\"string\"";
    // To support the store update during store creation.
    Store store = TestUtils.createTestStore(storeName, owner, System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.createStore(clusterName, storeName, owner, keySchemaStr, valueSchemaStr);
    doReturn(clusterLockManager).when(resources).getClusterLockManager();
    verify(clusterLockManager, times(2)).createClusterReadLock();
  }

  @Test
  public void testDataRecoveryAPIs() {
    final String storeName = "test";
    final String owner = "test";
    final int numOfPartition = 5;
    final int replicationFactor = 3;
    final String kafkaTopic = "test_v1";

    OfflinePushStatus status = new OfflinePushStatus(
        kafkaTopic,
        numOfPartition,
        replicationFactor,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION);
    LocalDateTime now = LocalDateTime.now();

    for (int i = 0; i < numOfPartition; i++) {
      PartitionStatus partition = new PartitionStatus(i);
      for (int j = 0; j < replicationFactor; j++) {
        partition.updateReplicaStatus("instanceId-" + j, ExecutionStatus.STARTED);
        partition.updateReplicaStatus("instanceId-" + j, ExecutionStatus.COMPLETED);
      }
      status.setPartitionStatus(partition);
    }

    status.getStatusHistory().add(new StatusSnapshot(ExecutionStatus.STARTED, now.toString()));
    status.getStatusHistory().add(new StatusSnapshot(ExecutionStatus.COMPLETED, now.plusHours(1).toString()));
    doReturn(status).when(internalAdmin).retrievePushStatus(anyString(), any());

    Store s = TestUtils.createTestStore(storeName, owner, System.currentTimeMillis());
    s.addVersion(new VersionImpl(s.getName(), 1, "pushJobId"));
    s.setCurrentVersion(1);
    when(internalAdmin.getRegionPushDetails(anyString(), anyString(), anyBoolean())).thenCallRealMethod();
    doReturn(s).when(internalAdmin).getStore(anyString(), anyString());

    RegionPushDetails details = internalAdmin.getRegionPushDetails(clusterName, storeName, true);
    assertEquals(details.getPushEndTimestamp(), now.plusHours(1).toString());
    assertEquals(details.getVersions().size(), 1);
    assertEquals(details.getCurrentVersion().intValue(), 1);
    assertEquals(details.getPartitionDetails().size(), numOfPartition);
    for (int i = 0; i < numOfPartition; i++) {
      assertEquals(details.getPartitionDetails().get(i).getReplicaDetails().size(), replicationFactor);
    }

    doReturn(null).when(internalAdmin).getStore(anyString(), anyString());
    assertThrows(VeniceNoStoreException.class, () -> internalAdmin.getRegionPushDetails(clusterName, storeName, true));
  }

  @Test
  public void testTargetedRegionValidation() {
    enablePushRetryCooldown();
    try {
      HelixVeniceClusterResources clusterResources = internalAdmin.getHelixVeniceClusterResources(clusterName);
      doReturn(clusterResources).when(internalAdmin).getHelixVeniceClusterResources(clusterName);
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          "test",
          "test",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          null,
          null,
          -1,
          -1,
          null,
          false,
          "invalidRegion",
          -1,
          -1);
      fail("Test should fail, but doesn't");
    } catch (VeniceException e) {
      assertEquals(
          e.getMessage(),
          "One of the targeted region invalidRegion is not a valid region in cluster test-cluster");
    }

    parentAdmin.checkAndRecordPushAttempt(clusterName, "test", "valid-push", Version.PushType.BATCH);
    verify(adminStats, never()).recordPushRetryCooldownRejection(any());
  }

  @Test
  public void testUpdateAdminOperationProtocolVersion() {
    String clusterName = "test-cluster";
    Long adminProtocolVersion = 10L;
    VeniceParentHelixAdmin veniceParentHelixAdmin = mock(VeniceParentHelixAdmin.class);
    VeniceHelixAdmin veniceHelixAdmin = mock(VeniceHelixAdmin.class);
    when(veniceParentHelixAdmin.getVeniceHelixAdmin()).thenReturn(veniceHelixAdmin);
    doCallRealMethod().when(veniceParentHelixAdmin)
        .updateAdminOperationProtocolVersion(clusterName, adminProtocolVersion);
    doCallRealMethod().when(veniceHelixAdmin).updateAdminOperationProtocolVersion(clusterName, adminProtocolVersion);
    AdminConsumerService adminConsumerService = mock(AdminConsumerService.class);
    when(veniceHelixAdmin.getAdminConsumerService(clusterName)).thenReturn(adminConsumerService);

    veniceParentHelixAdmin.updateAdminOperationProtocolVersion(clusterName, adminProtocolVersion);
    verify(adminConsumerService, times(1)).updateAdminOperationProtocolVersion(clusterName, adminProtocolVersion);
  }

  @Test(expectedExceptions = VeniceException.class, expectedExceptionsMessageRegExp = "Roll forward failed without any future version")
  public void testRollForwardNoFutureVersions() {
    VeniceParentHelixAdmin adminSpy = spy(parentAdmin);
    doNothing().when(adminSpy).acquireAdminMessageLock(clusterName, storeName);
    doNothing().when(adminSpy).releaseAdminMessageLock(clusterName, storeName);
    doReturn(Collections.emptyMap()).when(adminSpy).getFutureVersionsForMultiColos(clusterName, storeName);
    adminSpy.rollForwardToFutureVersion(clusterName, storeName, "");
  }

  @Test
  public void testRollForwardSuccess() {
    VeniceParentHelixAdmin adminSpy = spy(parentAdmin);
    doNothing().when(adminSpy).acquireAdminMessageLock(clusterName, storeName);
    doNothing().when(adminSpy).releaseAdminMessageLock(clusterName, storeName);

    Map<String, String> future = Collections.singletonMap("r1", "5");
    doReturn(future).when(adminSpy).getFutureVersionsForMultiColos(clusterName, storeName);

    doNothing().when(adminSpy)
        .sendAdminMessageAndWaitForConsumed(eq(clusterName), eq(storeName), any(AdminOperation.class));

    Map<String, Integer> after = Collections.singletonMap("r1", 5);
    doReturn(after).when(adminSpy).getCurrentVersionsForMultiColos(clusterName, storeName);
    Version version = mock(Version.class);
    doReturn(true).when(version).isVersionSwapDeferred();
    doReturn(version).when(store).getVersion(5);
    doReturn(store).when(adminSpy).getStore(anyString(), anyString());

    for (Map.Entry<String, ControllerClient> entry: controllerClients.entrySet()) {
      ControllerResponse response = new ControllerResponse();
      doReturn(response).when(entry.getValue()).rollForwardToFutureVersion(any(), any(), anyInt());
    }
    adminSpy.rollForwardToFutureVersion(clusterName, storeName, "r1");

    verify(store).updateVersionStatus(5, VersionStatus.ONLINE);
    verify(store).setCurrentVersion(5);
  }

  @Test(expectedExceptions = VeniceException.class, expectedExceptionsMessageRegExp = "Roll forward failed in the following regions.*")
  public void testRollForwardPartialFailure() {
    VeniceParentHelixAdmin adminSpy = spy(parentAdmin);
    doNothing().when(adminSpy).acquireAdminMessageLock(clusterName, storeName);
    doNothing().when(adminSpy).releaseAdminMessageLock(clusterName, storeName);

    Map<String, String> future = new HashMap<>();
    future.put("r1", "5");
    future.put("r2", "5");
    doReturn(future).when(adminSpy).getFutureVersionsForMultiColos(clusterName, storeName);

    doNothing().when(adminSpy)
        .sendAdminMessageAndWaitForConsumed(eq(clusterName), eq(storeName), any(AdminOperation.class));

    for (Map.Entry<String, ControllerClient> entry: controllerClients.entrySet()) {
      ControllerResponse response = new ControllerResponse();
      response.setError("test error");
      doReturn(response).when(entry.getValue()).rollForwardToFutureVersion(any(), any(), anyInt());
    }
    adminSpy.rollForwardToFutureVersion(clusterName, storeName, null);
  }

  @Test
  public void testRollForwardNotAllRegionsServingFutureVersionSkipsParentUpdate() {
    VeniceParentHelixAdmin adminSpy = spy(parentAdmin);
    doNothing().when(adminSpy).acquireAdminMessageLock(clusterName, storeName);
    doNothing().when(adminSpy).releaseAdminMessageLock(clusterName, storeName);

    Map<String, String> future = new HashMap<>();
    future.put("r1", "5");
    future.put("r2", "5");
    doReturn(future).when(adminSpy).getFutureVersionsForMultiColos(clusterName, storeName);

    doNothing().when(adminSpy)
        .sendAdminMessageAndWaitForConsumed(eq(clusterName), eq(storeName), any(AdminOperation.class));

    // r1 rolled forward to version 5, but r2 is still on version 4
    Map<String, Integer> currentVersions = new HashMap<>();
    currentVersions.put("r1", 5);
    currentVersions.put("r2", 4);
    doReturn(currentVersions).when(adminSpy).getCurrentVersionsForMultiColos(clusterName, storeName);

    Version version = mock(Version.class);
    doReturn(true).when(version).isVersionSwapDeferred();
    doReturn(version).when(store).getVersion(5);
    doReturn(store).when(adminSpy).getStore(anyString(), anyString());

    for (Map.Entry<String, ControllerClient> entry: controllerClients.entrySet()) {
      ControllerResponse response = new ControllerResponse();
      doReturn(response).when(entry.getValue()).rollForwardToFutureVersion(any(), any(), anyInt());
    }
    adminSpy.rollForwardToFutureVersion(clusterName, storeName, null);

    // Parent store should NOT be updated to ONLINE since not all regions are serving the future version
    verify(store, never()).updateVersionStatus(anyInt(), eq(VersionStatus.ONLINE));
    verify(store, never()).setCurrentVersion(anyInt());
  }

  @Test
  public void testUpdateStoreETLConfig() {
    String storeName = Utils.getUniqueString("testUpdatedStoreETLConfigs");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    String etlUserProxyAccount = "test";
    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setRegularVersionETLEnabled(true).setEtledProxyUserAccount(etlUserProxyAccount));
    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getValue();
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.UPDATE_STORE.getValue());

    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    ETLStoreConfigRecord etlStoreConfigRecord = updateStore.getETLStoreConfig();
    Assert.assertNotNull(etlStoreConfigRecord);
    Assert.assertTrue(etlStoreConfigRecord.regularVersionETLEnabled);
    Assert.assertEquals(etlStoreConfigRecord.etledUserProxyAccount.toString(), etlUserProxyAccount);
    Assert.assertFalse(etlStoreConfigRecord.futureVersionETLEnabled);
    Assert.assertEquals(etlStoreConfigRecord.etlStrategy, VeniceETLStrategy.EXTERNAL_SERVICE.getValue());
  }

  @Test
  public void testUpdateStoreEtlActiveFabricsPropagatesToAdminMessage() {
    String storeName = Utils.getUniqueString("testUpdatedStoreEtlActiveFabrics");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    List<String> fabrics = Arrays.asList("dc-0", "dc-1");
    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setEtlActiveFabrics(fabrics));

    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter)
        .put(any(), valueCaptor.capture(), schemaCaptor.capture(), any(), any(), anyLong(), any(), any(), any(), any());

    AdminOperation adminMessage =
        adminOperationSerializer.deserialize(ByteBuffer.wrap(valueCaptor.getValue()), schemaCaptor.getValue());
    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    ETLStoreConfigRecord etlStoreConfigRecord = updateStore.getETLStoreConfig();
    Assert.assertNotNull(etlStoreConfigRecord);
    // The Avro field is List<CharSequence>; convert each element to String to compare with input.
    List<String> actualFabrics =
        etlStoreConfigRecord.etlActiveFabrics.stream().map(CharSequence::toString).collect(Collectors.toList());
    Assert.assertEquals(actualFabrics, fabrics);
  }

  @Test
  public void testUpdateStoreEmptyEtlActiveFabricsRejected() {
    String storeName = Utils.getUniqueString("testEmptyEtlActiveFabrics");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    VeniceException ex = expectThrows(
        VeniceException.class,
        () -> parentAdmin.updateStore(
            clusterName,
            storeName,
            new UpdateStoreQueryParams().setEtlActiveFabrics(Collections.emptyList())));
    Assert.assertTrue(
        ex.getMessage().contains("etlActiveFabrics cannot be set to an empty list"),
        "Expected empty-list rejection message, got: " + ex.getMessage());
  }

  @Test
  public void testUpdateStoreFlinkVeniceViewsEnable() {
    String storeName = Utils.getUniqueString("testUpdateStoreFlinkVeniceViewsEnable");
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setFlinkVeniceViewsEnabled(true));

    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());

    byte[] keyBytes = keyCaptor.getValue();
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    assertEquals(schemaId, AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION);
    assertEquals(keyBytes.length, 0);

    AdminOperation adminMessage = adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
    assertEquals(adminMessage.operationType, AdminMessageType.UPDATE_STORE.getValue());

    UpdateStore updateStore = (UpdateStore) adminMessage.payloadUnion;
    assertTrue(updateStore.flinkVeniceViewsEnabled);
  }

  private Store setupForStoreViewConfigUpdateTest(String storeName) {
    Store store = TestUtils.createTestStore(storeName, "test", System.currentTimeMillis());
    store.setActiveActiveReplicationEnabled(true);
    store.setChunkingEnabled(true);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    parentAdmin.initStorageCluster(clusterName);
    return store;
  }

  /**
   * Verifies that target region push with deferred swap configs are ignored for system stores but preserved for
   * regular stores. When {@code isSystemStore=true}, {@code versionSwapDeferred} and {@code targetedRegions} passed
   * to {@link VeniceParentHelixAdmin#incrementVersionIdempotent} should be reset before reaching
   * {@link VeniceHelixAdmin#addVersionAndTopicOnly}.
   */
  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testIncrementVersionDeferredSwapIgnoredForSystemStore(boolean isSystemStore) {
    String pushJobId = Utils.getUniqueString("push_job_id");
    String testStoreName = isSystemStore
        ? VeniceSystemStoreType.META_STORE.getSystemStoreName(Utils.getUniqueString("test_store"))
        : Utils.getUniqueString("regular_store");
    Version newVersion = new VersionImpl(testStoreName, 1, pushJobId);
    if (isSystemStore) {
      stubSingleEnabledMetadataSource();
    }

    // For system stores the configs should be reset; for regular stores they should pass through unchanged
    boolean expectedVersionSwapDeferred = !isSystemStore;
    String expectedTargetedRegions = isSystemStore ? null : regionName;
    Optional<String> expectedSourceRegion = isSystemStore ? Optional.of(regionName) : Optional.empty();

    doReturn(new Pair<>(false, newVersion)).when(internalAdmin)
        .addVersionAndTopicOnly(
            clusterName,
            testStoreName,
            pushJobId,
            VERSION_ID_UNSET,
            1,
            1,
            true,
            false,
            Version.PushType.BATCH,
            null,
            null,
            expectedSourceRegion,
            -1,
            -1,
            0,
            Optional.empty(),
            expectedVersionSwapDeferred,
            expectedTargetedRegions,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false);
    doReturn(store).when(internalAdmin).getStore(clusterName, testStoreName);
    doReturn(0).when(store).getLargestUsedRTVersionNumber();

    try (PartialMockVeniceParentHelixAdmin partialMockParentAdmin =
        new PartialMockVeniceParentHelixAdmin(internalAdmin, config)) {
      VeniceWriter veniceWriter = mock(VeniceWriter.class);
      partialMockParentAdmin.setVeniceWriterForCluster(clusterName, veniceWriter);

      // Always call with versionSwapDeferred=true and targetedRegions set
      Version result = partialMockParentAdmin.incrementVersionIdempotent(
          clusterName,
          testStoreName,
          pushJobId,
          1,
          1,
          Version.PushType.BATCH,
          true,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          true, // versionSwapDeferred input - reset to false for system stores
          regionName, // targetedRegions input - reset to null for system stores
          -1,
          -1);

      assertEquals(result, newVersion);
      // Verify addVersionAndTopicOnly was called with the expected (possibly reset) values
      verify(internalAdmin).addVersionAndTopicOnly(
          clusterName,
          testStoreName,
          pushJobId,
          VERSION_ID_UNSET,
          1,
          1,
          true,
          false,
          Version.PushType.BATCH,
          null,
          null,
          expectedSourceRegion,
          -1,
          -1,
          0,
          Optional.empty(),
          expectedVersionSwapDeferred,
          expectedTargetedRegions,
          -1,
          DEFAULT_RT_VERSION_NUMBER,
          -1,
          false);
    }
  }

  private void stubSingleEnabledMetadataSource() {
    ControllerClient source = mock(ControllerClient.class);
    StoreResponse childState = new StoreResponse();
    childState.setStore(new StoreInfo());
    doReturn(childState).when(source).getStoreWithTimeout(anyString(), anyInt());
    doReturn(Collections.singletonMap(regionName, source)).when(internalAdmin).getControllerClientMap(clusterName);
    doReturn(regionName).when(internalAdmin)
        .getNativeReplicationSourceFabric(eq(clusterName), any(), any(), any(), eq(regionName));
  }

  @Test
  public void testExplicitDisableRejectsParentMetadataAllocationBeforeFirstVersion() {
    String regularName = "disabled-before-parent-allocation";
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(regularName);
    Store regular = TestUtils.createTestStore(regularName, "owner", 1L);
    regular.setStoreMetaSystemStoreExplicitlyDisabled(true);
    com.linkedin.venice.meta.ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
    doReturn(regular).when(repository).getStore(regularName);
    doCallRealMethod().when(internalAdmin).checkMetaSystemStoreNotExplicitlyDisabled(clusterName, metaName);
    parentAdmin.initStorageCluster(clusterName);

    expectThrows(
        MetaSystemStoreDisabledException.class,
        () -> parentAdmin.addVersionAndTopicOnly(
            clusterName,
            metaName,
            "blocked",
            1,
            1,
            1,
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false));

    assertTrue(regular.getSystemStores().isEmpty());
    verify(internalAdmin, never()).addVersionAndTopicOnly(
        anyString(),
        anyString(),
        anyString(),
        anyInt(),
        anyInt(),
        anyInt(),
        anyBoolean(),
        anyBoolean(),
        any(),
        any(),
        any(),
        any(),
        anyLong(),
        anyLong(),
        anyInt(),
        any(),
        anyBoolean(),
        any(),
        anyInt(),
        anyInt(),
        anyInt(),
        anyBoolean());
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testMetadataSourceRejectsEffectiveEmergencyOutsideEnabledTargets(boolean explicitOverride) {
    String regularName = "regional-source";
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(regularName);
    Store regular = TestUtils.createTestStore(regularName, "owner", 1L);
    Store metadata = TestUtils.createTestStore(metaName, "owner", 1L);
    metadata.setNativeReplicationSourceFabric("west");
    doReturn(metadata).when(internalAdmin).getStore(clusterName, metaName);
    com.linkedin.venice.meta.ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
    doReturn(regular).when(repository).getStore(regularName);
    doCallRealMethod().when(internalAdmin).checkMetaSystemStoreNotExplicitlyDisabled(clusterName, metaName);
    ControllerClient west = mock(ControllerClient.class);
    ControllerClient east = mock(ControllerClient.class);
    StoreResponse westResponse = new StoreResponse();
    westResponse.setStore(StoreInfo.fromStore(regular));
    doReturn(westResponse).when(west).getStoreWithTimeout(eq(regularName), anyInt());
    Map<String, ControllerClient> clients = new HashMap<>();
    clients.put("east", east);
    clients.put("west", west);
    doReturn(clients).when(internalAdmin).getControllerClientMap(clusterName);
    if (!explicitOverride) {
      doReturn("east").when(config).getEmergencySourceRegion();
    }
    parentAdmin.initStorageCluster(clusterName);

    VeniceHttpException failure = expectThrows(
        VeniceHttpException.class,
        () -> parentAdmin.addVersionAndTopicOnly(
            clusterName,
            metaName,
            "blocked-emergency",
            1,
            1,
            1,
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.of("west"),
            -1,
            -1,
            explicitOverride ? Optional.of("east") : Optional.empty(),
            false,
            "west",
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false));

    assertTrue(failure.getMessage().contains("Emergency source east"));
    verify(east, never()).getStoreWithTimeout(anyString(), anyInt());
    assertTrue(metadata.getVersions().isEmpty());
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testMetadataSourceUsesConfiguredRegionWithAvailableOrUnavailableSibling(boolean siblingAvailable) {
    String regularName = "metadata-source-fallback";
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(regularName);
    String preferredRegion = "configured-source";
    Store regular = TestUtils.createTestStore(regularName, "owner", 1L);
    Store metadata = TestUtils.createTestStore(metaName, "owner", 1L);
    doReturn(metadata).when(internalAdmin).getStore(clusterName, metaName);
    doReturn(preferredRegion).when(config).getNativeReplicationSourceFabric();
    doReturn(TestUtils.getMultiClusterConfigFromOneCluster(config)).when(internalAdmin).getMultiClusterConfigs();
    doCallRealMethod().when(internalAdmin)
        .getNativeReplicationSourceFabric(eq(clusterName), eq(metadata), any(), any(), anyString());
    StoreResponse childState = new StoreResponse();
    childState.setStore(StoreInfo.fromStore(regular));
    ControllerClient preferred = mock(ControllerClient.class);
    ControllerClient alternate = mock(ControllerClient.class);
    doReturn(childState).when(preferred).getStoreWithTimeout(eq(regularName), anyInt());
    StoreResponse unavailable = new StoreResponse();
    unavailable.setError("child is unavailable");
    doAnswer(invocation -> {
      assertTrue(invocation.<Integer>getArgument(1) <= 2500, "The probe must use less than the issue-lock timeout");
      return siblingAvailable ? childState : unavailable;
    }).when(alternate).getStoreWithTimeout(eq(regularName), anyInt());
    doReturn(Map.of("alternate-source", alternate, preferredRegion, preferred)).when(internalAdmin)
        .getControllerClientMap(clusterName);
    Version version = new VersionImpl(metaName, 1, "cluster-fallback");
    doAnswer(invocation -> {
      assertEquals(invocation.getArgument(11), Optional.of(preferredRegion));
      return new Pair<>(false, version);
    }).when(internalAdmin)
        .addVersionAndTopicOnly(
            anyString(),
            anyString(),
            anyString(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean(),
            anyBoolean(),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            anyInt(),
            any(),
            anyBoolean(),
            any(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean());
    parentAdmin.initStorageCluster(clusterName);
    VeniceParentHelixAdmin parent = spy(parentAdmin);
    doNothing().when(parent).deleteStrandedNonCurrentVersions(clusterName, metaName);
    doNothing().when(parent).cleanupHistoricalVersions(clusterName, metaName, 1);

    assertEquals(
        parent.addVersionAndTopicOnly(
            clusterName,
            metaName,
            version.getPushJobId(),
            1,
            1,
            1,
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.empty(),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false),
        version);
    verify(internalAdmin).getNativeReplicationSourceFabric(
        eq(clusterName),
        eq(metadata),
        eq(Optional.empty()),
        eq(Optional.empty()),
        argThat(
            regions -> regions.contains(preferredRegion) && regions.contains("alternate-source") == siblingAvailable));
  }

  @Test
  public void testParentMetadataStatusUpdatePreservesConcurrentDisable() {
    String regularName = "metadata-status-control";
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(regularName);
    Store enabled = TestUtils.createTestStore(metaName, "owner", 1L);
    enabled.setStoreMetaSystemStoreEnabled(true);
    enabled.addVersion(new VersionImpl(metaName, 1, "metadata-push"));
    Store disabled = enabled.cloneStore();
    disabled.setStoreMetaSystemStoreExplicitlyDisabled(true);
    disabled.setStoreMetaSystemStoreEnabled(false);
    AtomicReference<Store> current = new AtomicReference<>(enabled);
    ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
    when(repository.getStore(metaName)).thenAnswer(invocation -> current.get());
    doReturn(disabled).when(internalAdmin).getStore(clusterName, metaName);
    parentAdmin.initStorageCluster(clusterName);
    doAnswer(invocation -> {
      current.set(disabled);
      return null;
    }).when(clusterLockManager).createStoreWriteLock(anyString());

    ControllerClient child = getMockJobStatusQueryClient().get(ExecutionStatus.COMPLETED);
    StoreResponse childState = new StoreResponse();
    childState.setStore(StoreInfo.fromStore(TestUtils.createTestStore(regularName, "owner", 1L)));
    doReturn(childState).when(child).getStoreWithTimeout(eq(regularName), anyInt());
    doReturn(Collections.singletonMap("child", child)).when(internalAdmin).getControllerClientMap(clusterName);
    Admin.OfflinePushStatusInfo result =
        parentAdmin.getMetaStoreRepairPushStatus(clusterName, Version.composeKafkaTopic(metaName, 1)).get();

    ArgumentCaptor<Store> persisted = ArgumentCaptor.forClass(Store.class);
    verify(repository).updateStore(persisted.capture());
    verify(child).getStoreWithTimeout(eq(regularName), anyInt());
    assertEquals(result.getExecutionStatus(), ExecutionStatus.COMPLETED);
    assertTrue(persisted.getValue().isStoreMetaSystemStoreExplicitlyDisabled());
    assertFalse(persisted.getValue().isStoreMetaSystemStoreEnabled());
  }

  @Test
  public void testRegularIdempotentVersionDoesNotReleaseAnUnacquiredMetadataLock() {
    String storeName = "regular-idempotent";
    Store regular = TestUtils.createTestStore(storeName, "owner", 1L);
    Version version = new VersionImpl(storeName, 1, "existing-push");
    regular.addVersion(version);
    doReturn(regular).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(new Pair<>(false, version)).when(internalAdmin)
        .addVersionAndTopicOnly(
            anyString(),
            anyString(),
            anyString(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean(),
            anyBoolean(),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            anyInt(),
            any(),
            anyBoolean(),
            any(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean());
    parentAdmin.initStorageCluster(clusterName);
    VeniceParentHelixAdmin parent = spy(parentAdmin);
    doNothing().when(parent).deleteStrandedNonCurrentVersions(anyString(), anyString());
    doNothing().when(parent).cleanupHistoricalVersions(anyString(), anyString(), anyInt());
    parent.acquireAdminMessageLock(clusterName, storeName);
    parent.releaseAdminMessageLock(clusterName, storeName);

    Version result = parent.addVersionAndTopicOnly(
        clusterName,
        storeName,
        version.getPushJobId(),
        1,
        1,
        1,
        Version.PushType.BATCH,
        false,
        false,
        null,
        Optional.empty(),
        -1,
        -1,
        Optional.empty(),
        false,
        null,
        -1,
        DEFAULT_RT_VERSION_NUMBER,
        -1,
        false);

    assertEquals(result, version);
    assertEquals(regular.getVersions().size(), 1);
    verify(parent, times(1)).releaseAdminMessageLock(clusterName, storeName);
  }

  @DataProvider(name = "metadataEndOfPushSourceStates")
  public Object[][] metadataEndOfPushSourceStates() {
    return new Object[][] { { "disabled" }, { "unknown" }, { "enabled" } };
  }

  @Test(dataProvider = "metadataEndOfPushSourceStates")
  public void testMetadataEndOfPushRequiresItsPersistedSourceRegionToRemainEnabled(String sourceState) {
    String regularName = "metadata-eop-source";
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(regularName);
    Store regular = TestUtils.createTestStore(regularName, "owner", 1L);
    Store metadata = TestUtils.createTestStore(metaName, "owner", 1L);
    metadata.setNativeReplicationSourceFabric("source");
    Version version = new VersionImpl(metaName, 1, "persisted-source");
    version.setNativeReplicationSourceFabric("source");
    metadata.addVersion(version);
    doReturn(metadata).when(internalAdmin).getStore(clusterName, metaName);
    com.linkedin.venice.meta.ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
    doReturn(regular).when(repository).getStore(regularName);
    doCallRealMethod().when(internalAdmin).checkMetaSystemStoreNotExplicitlyDisabled(clusterName, metaName);
    ControllerClient source = mock(ControllerClient.class);
    StoreResponse response = new StoreResponse();
    if (sourceState.equals("unknown")) {
      response.setError("unavailable authoritative source");
    } else {
      StoreInfo info = StoreInfo.fromStore(regular);
      info.setStoreMetaSystemStoreExplicitlyDisabled(sourceState.equals("disabled"));
      response.setStore(info);
    }
    if (sourceState.equals("disabled")) {
      AdminMetadata parentCheckpoint = new AdminMetadata();
      parentCheckpoint.setExecutionId(11L);
      doReturn(parentCheckpoint).when(internalAdmin)
          .getProcessedStoreAdminCheckpoint(eq(clusterName), eq(regularName), anyLong());
      StoreResponse afterEarlierEnable = new StoreResponse();
      afterEarlierEnable.setStore(StoreInfo.fromStore(regular));
      doReturn(response, afterEarlierEnable).when(source).getStoreWithTimeout(eq(regularName), anyInt());
    } else {
      doReturn(response).when(source).getStoreWithTimeout(eq(regularName), anyInt());
    }
    doReturn(Collections.singletonMap("source", source)).when(internalAdmin).getControllerClientMap(clusterName);
    parentAdmin.initStorageCluster(clusterName);
    Runnable eop = () -> parentAdmin.writeEndOfPush(clusterName, metaName, 1, true);

    if (sourceState.equals("enabled")) {
      eop.run();
    } else {
      VeniceException failure = expectThrows(VeniceException.class, eop::run);
      assertEquals(failure instanceof MetaSystemStoreDisabledException, sourceState.equals("disabled"));
    }
    verify(internalAdmin, sourceState.equals("enabled") ? times(1) : never())
        .writeEndOfPush(eq(clusterName), eq(metaName), eq(1), eq(true), any());
    if (sourceState.equals("disabled")) {
      verify(source).getStoreWithTimeout(eq(regularName), anyInt());
      verify(source, never()).getAdminTopicMetadataWithTimeout(any(), anyInt());
    }
    assertEquals(metadata.getLargestUsedVersionNumber(), 1);
    assertEquals(metadata.getVersions().size(), 1);
  }

  @Test(timeOut = 30_000)
  public void testMetadataRecoveryDoesNotChangeDavinciPushStatusIssueLockScope() throws Exception {
    String regularName = "independent-davinci-lock";
    String davinciName = VeniceSystemStoreType.DAVINCI_PUSH_STATUS_STORE.getSystemStoreName(regularName);
    parentAdmin.initStorageCluster(clusterName);
    java.util.concurrent.ExecutorService worker = java.util.concurrent.Executors.newSingleThreadExecutor();
    java.util.concurrent.atomic.AtomicInteger regularUpdates = new java.util.concurrent.atomic.AtomicInteger();
    parentAdmin.acquireAdminMessageLock(clusterName, davinciName);
    try {
      java.util.concurrent.Future<?> regularOperation = worker.submit(() -> {
        parentAdmin.acquireAdminMessageLock(clusterName, regularName);
        try {
          regularUpdates.incrementAndGet();
        } finally {
          parentAdmin.releaseAdminMessageLock(clusterName, regularName);
        }
      });
      regularOperation.get(10, java.util.concurrent.TimeUnit.SECONDS);
      assertEquals(regularUpdates.get(), 1, "regular work must complete while the independent DVC issue lock is held");
    } finally {
      parentAdmin.releaseAdminMessageLock(clusterName, davinciName);
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
    }
  }

  private AdminOperation verifyAndGetSingleAdminOperation() {
    ArgumentCaptor<byte[]> keyCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter, times(1)).put(
        keyCaptor.capture(),
        valueCaptor.capture(),
        schemaCaptor.capture(),
        any(),
        any(),
        anyLong(),
        any(),
        any(),
        any(),
        any());
    byte[] valueBytes = valueCaptor.getValue();
    int schemaId = schemaCaptor.getValue();
    return adminOperationSerializer.deserialize(ByteBuffer.wrap(valueBytes), schemaId);
  }

  // --- Incremental push blocking tests ---
  // These call actual production code (parentAdmin.incrementVersionIdempotent)

  @Test
  public void testIncrementalPushBlockedWhenDegradedDcsExist() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    doReturn(states).when(internalAdmin).getDegradedDatacenters(clusterName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.INCREMENTAL,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
      fail("Should have thrown VeniceException for blocked incremental push");
    } catch (VeniceException e) {
      assertTrue(e.getMessage().contains("Incremental push blocked"));
    }
  }

  @Test
  public void testIncrementalPushAllowedWhenNoDegradedDcs() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(Collections.emptyMap()).when(internalAdmin).getDegradedDatacenters(clusterName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.INCREMENTAL,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    } catch (VeniceException e) {
      Assert.assertFalse(
          e.getMessage().contains("Incremental push blocked"),
          "Should not block incremental push when no DCs are degraded");
    }
  }

  @Test
  public void testIncrementalPushAllowedWhenFeatureFlagOff() {
    doReturn(false).when(internalAdmin).isDegradedModeEnabled(clusterName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.INCREMENTAL,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    } catch (VeniceException e) {
      Assert.assertFalse(
          e.getMessage().contains("Incremental push blocked"),
          "Should not block incremental push when feature flag is off");
    }
    // getDegradedDatacenters should NOT have been called since feature is off
    verify(internalAdmin, never()).getDegradedDatacenters(anyString());
  }

  // --- Auto-conversion tests (Step 2) ---
  // These call actual production code (parentAdmin.incrementVersionIdempotent)

  @Test
  public void testAutoConversionSkippedForHybridStore() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    doReturn(states).when(internalAdmin).getDegradedDatacenters(clusterName);
    doReturn(true).when(store).isHybrid();

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    } catch (Exception e) {
      String msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
      Assert.assertFalse(msg.contains("all DCs are degraded"));
      Assert.assertFalse(msg.contains("Incremental push blocked"));
    } finally {
      doReturn(false).when(store).isHybrid();
    }
    verify(internalAdmin, never()).getChildDataCenterControllerUrlMap(anyString());
  }

  @Test
  public void testAutoConversionThrowsWhenAllDcsDegraded() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-0", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    doReturn(states).when(internalAdmin).getDegradedDatacenters(clusterName);
    doReturn(false).when(store).isHybrid();
    Map<String, String> childClusterMap = new HashMap<>();
    childClusterMap.put("dc-0", "http://dc0:1234");
    childClusterMap.put("dc-1", "http://dc1:1234");
    doReturn(childClusterMap).when(internalAdmin).getChildDataCenterControllerUrlMap(clusterName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
      fail("Should have thrown VeniceException when all DCs are degraded");
    } catch (VeniceException e) {
      assertTrue(e.getMessage().contains("requested target DCs are all degraded"));
    }
  }

  @Test
  public void testBatchPushNotBlockedByIncrementalGuard() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    doReturn(states).when(internalAdmin).getDegradedDatacenters(clusterName);
    Map<String, String> childClusterMap = new HashMap<>();
    childClusterMap.put("dc-0", "http://dc0:1234");
    childClusterMap.put("dc-1", "http://dc1:1234");
    childClusterMap.put("dc-2", "http://dc2:1234");
    doReturn(childClusterMap).when(internalAdmin).getChildDataCenterControllerUrlMap(clusterName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    } catch (VeniceException e) {
      Assert.assertFalse(e.getMessage().contains("Incremental push blocked"));
    }
  }

  @Test
  public void testAutoConversionSkippedWhenFeatureDisabled() {
    doReturn(false).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    } catch (Exception e) {
      String msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
      Assert.assertFalse(msg.contains("all DCs are degraded"));
    }
    verify(internalAdmin, never()).getDegradedDatacenters(anyString());
  }

  @Test
  public void testAutoConversionSkippedWhenNoDegradedDcs() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(Collections.emptyMap()).when(internalAdmin).getDegradedDatacenters(clusterName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    } catch (Exception e) {
      String msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
      Assert.assertFalse(msg.contains("all DCs are degraded"));
    }
    verify(internalAdmin, never()).getChildDataCenterControllerUrlMap(anyString());
  }

  /**
   * Production VPJ pushes already set {@code targetedRegions}. Without intersection logic, the
   * earlier short-circuit "skip auto-convert when targetedRegions is preset" made degraded mode
   * a no-op for every real push. With intersection, the caller-supplied target set is filtered
   * to exclude degraded DCs.
   */
  @Test
  public void testAutoConversionIntersectsSuppliedTargetedRegionsWithHealthyDcs() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    doReturn(states).when(internalAdmin).getDegradedDatacenters(clusterName);
    Map<String, String> childClusterMap = new HashMap<>();
    childClusterMap.put("dc-0", "http://dc0:1234");
    childClusterMap.put("dc-1", "http://dc1:1234");
    childClusterMap.put("dc-2", "http://dc2:1234");
    doReturn(childClusterMap).when(internalAdmin).getChildDataCenterControllerUrlMap(clusterName);

    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    controllerClientMap.put("dc-0", mock(ControllerClient.class));
    controllerClientMap.put("dc-1", mock(ControllerClient.class));
    controllerClientMap.put("dc-2", mock(ControllerClient.class));
    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(clusterName);

    Version mockVersion = mock(Version.class);
    doReturn(1).when(mockVersion).getNumber();
    doReturn(storeName).when(mockVersion).getStoreName();
    doReturn(false).when(mockVersion).isActiveActiveReplicationEnabled();
    doReturn(new com.linkedin.venice.utils.Pair<>(true, mockVersion)).when(internalAdmin)
        .addVersionAndTopicOnly(
            anyString(),
            anyString(),
            anyString(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean(),
            anyBoolean(),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            anyInt(),
            any(),
            anyBoolean(),
            anyString(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean());

    try {
      // VPJ-style call: supplied targetedRegions includes the degraded dc-1.
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          "dc-0,dc-1,dc-2",
          -1,
          -1);
    } catch (Exception e) {
      Assert.assertNotNull(e);
    }

    ArgumentCaptor<Boolean> deferredSwapCaptor = ArgumentCaptor.forClass(Boolean.class);
    ArgumentCaptor<String> targetedRegionsCaptor = ArgumentCaptor.forClass(String.class);
    verify(internalAdmin).addVersionAndTopicOnly(
        eq(clusterName),
        eq(storeName),
        anyString(),
        anyInt(),
        anyInt(),
        anyInt(),
        anyBoolean(),
        anyBoolean(),
        any(),
        any(),
        any(),
        any(),
        anyLong(),
        anyLong(),
        anyInt(),
        any(),
        deferredSwapCaptor.capture(),
        targetedRegionsCaptor.capture(),
        anyInt(),
        anyInt(),
        anyInt(),
        anyBoolean());
    assertTrue(
        deferredSwapCaptor.getValue(),
        "versionSwapDeferred should be flipped to true when intersection drops a degraded DC");
    String capturedRegions = targetedRegionsCaptor.getValue();
    Assert.assertNotNull(capturedRegions);
    assertTrue(capturedRegions.contains("dc-0"));
    assertTrue(capturedRegions.contains("dc-2"));
    Assert.assertFalse(capturedRegions.contains("dc-1"));
  }

  /**
   * VPJ supplies only the degraded DC as the target — no healthy intersection — must throw.
   */
  @Test
  public void testAutoConversionThrowsWhenAllSuppliedTargetsAreDegraded() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    doReturn(states).when(internalAdmin).getDegradedDatacenters(clusterName);
    Map<String, String> childClusterMap = new HashMap<>();
    childClusterMap.put("dc-0", "http://dc0:1234");
    childClusterMap.put("dc-1", "http://dc1:1234");
    childClusterMap.put("dc-2", "http://dc2:1234");
    doReturn(childClusterMap).when(internalAdmin).getChildDataCenterControllerUrlMap(clusterName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          "dc-1",
          -1,
          -1);
      Assert.fail("Expected VeniceException because the only requested target DC is degraded");
    } catch (VeniceException e) {
      String msg = e.getMessage();
      assertTrue(
          msg != null && msg.contains("requested target DCs are all degraded"),
          "Expected message about all requested targets being degraded, got: " + msg);
    }
  }

  /**
   * When the caller-supplied target set already excludes every degraded DC, intersection is a
   * no-op — we must not flip versionSwapDeferred or record the auto-conversion metric.
   */
  @Test
  public void testAutoConversionNoOpWhenSuppliedTargetsAlreadyExcludeDegradedDcs() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    doReturn(states).when(internalAdmin).getDegradedDatacenters(clusterName);
    Map<String, String> childClusterMap = new HashMap<>();
    childClusterMap.put("dc-0", "http://dc0:1234");
    childClusterMap.put("dc-1", "http://dc1:1234");
    childClusterMap.put("dc-2", "http://dc2:1234");
    doReturn(childClusterMap).when(internalAdmin).getChildDataCenterControllerUrlMap(clusterName);

    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    controllerClientMap.put("dc-0", mock(ControllerClient.class));
    controllerClientMap.put("dc-1", mock(ControllerClient.class));
    controllerClientMap.put("dc-2", mock(ControllerClient.class));
    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(clusterName);

    Version mockVersion = mock(Version.class);
    doReturn(1).when(mockVersion).getNumber();
    doReturn(storeName).when(mockVersion).getStoreName();
    doReturn(false).when(mockVersion).isActiveActiveReplicationEnabled();
    doReturn(new com.linkedin.venice.utils.Pair<>(true, mockVersion)).when(internalAdmin)
        .addVersionAndTopicOnly(
            anyString(),
            anyString(),
            anyString(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean(),
            anyBoolean(),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            anyInt(),
            any(),
            anyBoolean(),
            anyString(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean());

    try {
      // Caller already excluded the degraded dc-1 — nothing for us to intersect away.
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          true, // versionSwapDeferred supplied as true (VPJ pattern)
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          "dc-0,dc-2",
          -1,
          -1);
    } catch (Exception e) {
      Assert.assertNotNull(e);
    }

    ArgumentCaptor<String> targetedRegionsCaptor = ArgumentCaptor.forClass(String.class);
    verify(internalAdmin).addVersionAndTopicOnly(
        eq(clusterName),
        eq(storeName),
        anyString(),
        anyInt(),
        anyInt(),
        anyInt(),
        anyBoolean(),
        anyBoolean(),
        any(),
        any(),
        any(),
        any(),
        anyLong(),
        anyLong(),
        anyInt(),
        any(),
        anyBoolean(),
        targetedRegionsCaptor.capture(),
        anyInt(),
        anyInt(),
        anyInt(),
        anyBoolean());
    // Effective targetedRegions should be exactly what the caller supplied — no rewrite.
    Assert.assertEquals(targetedRegionsCaptor.getValue(), "dc-0,dc-2");
  }

  @Test
  public void testAutoConversionHandlesEmptyDegradedDatacenters() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(Collections.emptyMap()).when(internalAdmin).getDegradedDatacenters(clusterName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    } catch (Exception e) {
      Assert.assertNotNull(e, "Exception expected from downstream missing mocks");
    }
    verify(internalAdmin, never()).getChildDataCenterControllerUrlMap(anyString());
  }

  @Test
  public void testAutoConversionWorksForRepush() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    doReturn(states).when(internalAdmin).getDegradedDatacenters(clusterName);
    Map<String, String> childClusterMap = new HashMap<>();
    childClusterMap.put("dc-0", "http://dc0:1234");
    childClusterMap.put("dc-1", "http://dc1:1234");
    childClusterMap.put("dc-2", "http://dc2:1234");
    doReturn(childClusterMap).when(internalAdmin).getChildDataCenterControllerUrlMap(clusterName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.STREAM_REPROCESSING,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    } catch (Exception e) {
      Assert.assertNotNull(e);
    }
    verify(internalAdmin).getChildDataCenterControllerUrlMap(clusterName);
  }

  @Test
  public void testAutoConversionSkippedForSystemStore() {
    String systemStoreName = VeniceSystemStoreUtils.getMetaStoreName(storeName);
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    Store systemStore = mock(Store.class);
    doReturn(systemStoreName).when(systemStore).getName();
    doReturn(false).when(systemStore).isHybrid();
    doReturn(systemStore).when(internalAdmin).getStore(clusterName, systemStoreName);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    doReturn(states).when(internalAdmin).getDegradedDatacenters(clusterName);

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          systemStoreName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    } catch (Exception e) {
      String msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
      Assert.assertFalse(msg.contains("all DCs are degraded"));
    }
    verify(internalAdmin, never()).getChildDataCenterControllerUrlMap(anyString());
  }

  @Test
  public void testAutoConversionSetsCorrectTargetedRegionsAndDeferredSwap() {
    doReturn(true).when(internalAdmin).isDegradedModeEnabled(clusterName);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 120, "op"));
    doReturn(states).when(internalAdmin).getDegradedDatacenters(clusterName);
    Map<String, String> childClusterMap = new HashMap<>();
    childClusterMap.put("dc-0", "http://dc0:1234");
    childClusterMap.put("dc-1", "http://dc1:1234");
    childClusterMap.put("dc-2", "http://dc2:1234");
    doReturn(childClusterMap).when(internalAdmin).getChildDataCenterControllerUrlMap(clusterName);

    Map<String, ControllerClient> controllerClientMap = new HashMap<>();
    controllerClientMap.put("dc-0", mock(ControllerClient.class));
    controllerClientMap.put("dc-1", mock(ControllerClient.class));
    controllerClientMap.put("dc-2", mock(ControllerClient.class));
    doReturn(controllerClientMap).when(internalAdmin).getControllerClientMap(clusterName);

    Version mockVersion = mock(Version.class);
    doReturn(1).when(mockVersion).getNumber();
    doReturn(storeName).when(mockVersion).getStoreName();
    doReturn(false).when(mockVersion).isActiveActiveReplicationEnabled();
    doReturn(new com.linkedin.venice.utils.Pair<>(true, mockVersion)).when(internalAdmin)
        .addVersionAndTopicOnly(
            anyString(),
            anyString(),
            anyString(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean(),
            anyBoolean(),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            anyInt(),
            any(),
            anyBoolean(),
            anyString(),
            anyInt(),
            anyInt(),
            anyInt(),
            anyBoolean());

    try {
      parentAdmin.incrementVersionIdempotent(
          clusterName,
          storeName,
          "push-1",
          1,
          1,
          Version.PushType.BATCH,
          false,
          false,
          null,
          Optional.empty(),
          Optional.empty(),
          -1,
          -1,
          Optional.empty(),
          false,
          null,
          -1,
          -1);
    } catch (Exception e) {
      Assert.assertNotNull(e);
    }

    ArgumentCaptor<Boolean> deferredSwapCaptor = ArgumentCaptor.forClass(Boolean.class);
    ArgumentCaptor<String> targetedRegionsCaptor = ArgumentCaptor.forClass(String.class);
    verify(internalAdmin).addVersionAndTopicOnly(
        eq(clusterName),
        eq(storeName),
        anyString(),
        anyInt(),
        anyInt(),
        anyInt(),
        anyBoolean(),
        anyBoolean(),
        any(),
        any(),
        any(),
        any(),
        anyLong(),
        anyLong(),
        anyInt(),
        any(),
        deferredSwapCaptor.capture(),
        targetedRegionsCaptor.capture(),
        anyInt(),
        anyInt(),
        anyInt(),
        anyBoolean());

    assertTrue(deferredSwapCaptor.getValue(), "versionSwapDeferred should be true after auto-conversion");
    String capturedRegions = targetedRegionsCaptor.getValue();
    Assert.assertNotNull(capturedRegions);
    assertTrue(capturedRegions.contains("dc-0"));
    assertTrue(capturedRegions.contains("dc-2"));
    Assert.assertFalse(capturedRegions.contains("dc-1"));
  }

  /**
   * The absolute rewind-epoch field was introduced in AdminOperation schema v106. Until the cluster's agreed
   * admin-operation protocol version (ZK) advances to v106, a non-default epoch must be suppressed so the
   * SemanticDetector serialization guard does not reject the AddVersion message; the relative rewind override
   * carries the behavior in the meantime. Once the cluster reaches v106 the exact epoch flows through unchanged.
   */
  @Test
  public void testGetAddVersionMessageAppliesProtocolAwareRewindEpochFallback() {
    String hybridStoreName = "test-rewind-epoch-store";
    long configuredEpoch = 1_700_000_000L;

    // Legacy cluster still pinned below v106: epoch must be suppressed, relative override preserved.
    AddVersion suppressed = buildAddVersionMessage(
        hybridStoreName,
        configuredEpoch,
        (long) (VeniceParentHelixAdmin.REWIND_EPOCH_ADMIN_OPERATION_PROTOCOL_VERSION - 1));
    assertEquals(
        suppressed.rewindEpochTimeInSecondsOverride,
        -1L,
        "Absolute epoch must be suppressed when the cluster protocol version is below v106");
    assertEquals(suppressed.rewindTimeInSecondsOverride, 100L, "Relative rewind override must still be propagated");

    // Cluster at exactly v106: epoch flows through.
    AddVersion atTargetVersion = buildAddVersionMessage(
        hybridStoreName,
        configuredEpoch,
        (long) VeniceParentHelixAdmin.REWIND_EPOCH_ADMIN_OPERATION_PROTOCOL_VERSION);
    assertEquals(
        atTargetVersion.rewindEpochTimeInSecondsOverride,
        configuredEpoch,
        "Absolute epoch must flow through once the cluster protocol version reaches v106");

    // Unset protocol version (defaults to latest): epoch flows through.
    AddVersion unsetVersion = buildAddVersionMessage(hybridStoreName, configuredEpoch, null);
    assertEquals(
        unsetVersion.rewindEpochTimeInSecondsOverride,
        configuredEpoch,
        "Absolute epoch must flow through when the protocol version is unset (defaults to latest)");
  }

  private AddVersion buildAddVersionMessage(String hybridStoreName, long configuredEpoch, Long adminProtocolVersion) {
    AdminMetadata metadata = new AdminMetadata();
    metadata.setAdminOperationProtocolVersion(adminProtocolVersion);
    doReturn(metadata).when(adminTopicMetadataAccessor).getMetadata(clusterName);

    HybridStoreConfigImpl hybridStoreConfig =
        new HybridStoreConfigImpl(100L, 1000L, 10L, BufferReplayPolicy.REWIND_FROM_EOP);
    hybridStoreConfig.setRewindEpochTimeInSecondsOverride(configuredEpoch);
    Version version = new VersionImpl(hybridStoreName, 1, "test-push-id");
    version.setHybridStoreConfig(hybridStoreConfig);

    return parentAdmin.getAddVersionMessage(
        clusterName,
        hybridStoreName,
        "test-push-id",
        version,
        1,
        Version.PushType.BATCH,
        null,
        -1,
        -1);
  }
}
