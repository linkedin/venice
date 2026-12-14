package com.linkedin.venice.controller.kafka.consumer;

import static com.linkedin.venice.controllerapi.ControllerApiConstants.DISABLE_META_STORE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.GLOBAL_RT_DIV_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.READ_QUOTA_IN_CU;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.THROUGHPUT_QUOTA_IN_BYTES;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.THROUGHPUT_QUOTA_IN_RECORDS;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.TTL_REPUSH_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.WRITE_QUOTA_ENABLED;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.controller.ExecutionIdAccessor;
import com.linkedin.venice.controller.StoreUpdateCallbackException;
import com.linkedin.venice.controller.StoreUpdateHandler;
import com.linkedin.venice.controller.VeniceHelixAdmin;
import com.linkedin.venice.controller.kafka.protocol.admin.AddVersion;
import com.linkedin.venice.controller.kafka.protocol.admin.AdminOperation;
import com.linkedin.venice.controller.kafka.protocol.admin.MetaSystemStoreAutoCreationValidation;
import com.linkedin.venice.controller.kafka.protocol.admin.StoreCreation;
import com.linkedin.venice.controller.kafka.protocol.admin.UpdateStore;
import com.linkedin.venice.controller.kafka.protocol.enums.AdminMessageType;
import com.linkedin.venice.controller.kafka.protocol.enums.SchemaType;
import com.linkedin.venice.controller.kafka.protocol.serializer.AdminOperationSerializer;
import com.linkedin.venice.controller.stats.AdminConsumptionStats;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.exceptions.MetaSystemStoreDisabledException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceNoStoreException;
import com.linkedin.venice.exceptions.VeniceRetriableException;
import com.linkedin.venice.exceptions.VeniceUnsupportedOperationException;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.pubsub.api.PubSubPosition;
import com.linkedin.venice.pubsub.mock.InMemoryPubSubPosition;
import com.linkedin.venice.utils.TestUtils;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.logging.log4j.Logger;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class AdminExecutionTaskTest {
  @DataProvider(name = "writeQuotaCreationVersions")
  public Object[][] writeQuotaCreationVersions() {
    return new Object[][] { { 104, false }, { 105, false }, { 105, true } };
  }

  @Test(dataProvider = "writeQuotaCreationVersions")
  public void testStoreCreationIgnoresUnusedWriteQuotaField(int schemaId, boolean enabled) {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    AdminOperationWrapper wrapper = createMockAdminOperationWrapper(1L);
    AdminOperation operation = wrapper.getAdminOperation();
    ((StoreCreation) operation.payloadUnion).writeQuotaEnabled = enabled;
    AdminOperationSerializer serializer = new AdminOperationSerializer();
    AdminOperation decoded =
        serializer.deserialize(ByteBuffer.wrap(serializer.serialize(operation, schemaId)), schemaId);
    operation.payloadUnion = decoded.payloadUnion;

    runWriteQuotaTask(wrapper, false, StoreUpdateHandler.NO_OP);

    verify(mockAdmin).createStore(clusterName, storeName, "test-owner", "\"string\"", "\"string\"", false);
    assertEquals(lastSucceededExecutionIdMap.get(storeName), Long.valueOf(1L));
  }

  @DataProvider(name = "writeQuotaUpdates")
  public Object[][] writeQuotaUpdates() {
    return new Object[][] { { true, false, true, true }, { false, false, true, true }, { true, true, false, true },
        { false, true, false, true }, { false, false, false, true }, { true, false, true, false },
        { false, false, true, false }, { true, true, false, false }, { false, true, false, false },
        { false, false, false, false } };
  }

  @Test(dataProvider = "writeQuotaUpdates")
  public void testWriteQuotaUpdateSelectionAndCallback(
      boolean enabled,
      boolean replicateAll,
      boolean specified,
      boolean parent) {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    store.setWriteQuotaEnabled(true);
    when(mockAdmin.getStore(clusterName, storeName)).thenReturn(store);
    doAnswer(invocation -> {
      UpdateStoreQueryParams params = invocation.getArgument(2);
      params.getWriteQuotaEnabled().ifPresent(store::setWriteQuotaEnabled);
      return null;
    }).when(mockAdmin).updateStore(eq(clusterName), eq(storeName), any());
    StoreUpdateHandler handler = mock(StoreUpdateHandler.class);
    AdminOperationWrapper wrapper = createUpdateStoreWrapper(1L, false);
    UpdateStore message = (UpdateStore) wrapper.getAdminOperation().payloadUnion;
    message.writeQuotaEnabled = enabled;
    message.replicateAllConfigs = replicateAll;
    message.updatedConfigsList = replicateAll
        ? Collections.emptyList()
        : Collections.singletonList(specified ? WRITE_QUOTA_ENABLED : READ_QUOTA_IN_CU);

    runWriteQuotaTask(wrapper, parent, handler);

    ArgumentCaptor<UpdateStoreQueryParams> paramsCaptor = ArgumentCaptor.forClass(UpdateStoreQueryParams.class);
    verify(mockAdmin).updateStore(eq(clusterName), eq(storeName), paramsCaptor.capture());
    assertEquals(
        paramsCaptor.getValue().getWriteQuotaEnabled(),
        replicateAll || specified ? Optional.of(enabled) : Optional.empty());
    assertEquals(store.isWriteQuotaEnabled(), replicateAll || specified ? enabled : true);
    if (!parent) {
      verify(handler, never()).handleStoreUpdate(anyString(), any(), any());
      return;
    }
    ArgumentCaptor<Store> storeCaptor = ArgumentCaptor.forClass(Store.class);
    Set<String> expectedConfigs = replicateAll
        ? Collections.emptySet()
        : Collections.singleton(specified ? WRITE_QUOTA_ENABLED : READ_QUOTA_IN_CU);
    verify(handler).handleStoreUpdate(eq(clusterName), storeCaptor.capture(), eq(expectedConfigs));
    assertEquals(storeCaptor.getValue().isWriteQuotaEnabled(), replicateAll || specified ? enabled : true);
    assertThrows(UnsupportedOperationException.class, () -> storeCaptor.getValue().setWriteQuotaEnabled(false));
  }

  private void runWriteQuotaTask(AdminOperationWrapper wrapper, boolean parent, StoreUpdateHandler handler) {
    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(wrapper);
    runAdminQueue(queue, parent, handler);
  }

  private void runAdminQueue(Queue<AdminOperationWrapper> queue, boolean parent, StoreUpdateHandler handler) {
    new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        parent,
        mockStats,
        regionName,
        inflightThreadsByStore,
        handler,
        () -> true,
        false).call();
  }

  @DataProvider(name = "metaStoreUpdatePresence")
  public Object[][] metaStoreUpdatePresence() {
    return new Object[][] { { true, false, true }, { false, false, true }, { false, false, false },
        { false, true, false }, { false, true, true }, { true, true, false } };
  }

  @Test(dataProvider = "metaStoreUpdatePresence")
  public void testOnlyExplicitChangedFieldCanRecoverMetaStore(boolean disable, boolean replicateAll, boolean selected) {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    AdminOperationWrapper wrapper = createUpdateStoreWrapper(1L, false);
    UpdateStore message = (UpdateStore) wrapper.getAdminOperation().payloadUnion;
    message.disableMetaStore = disable;
    message.replicateAllConfigs = replicateAll;
    message.updatedConfigsList = Collections.singletonList(selected ? DISABLE_META_STORE : READ_QUOTA_IN_CU);

    runWriteQuotaTask(wrapper, false, StoreUpdateHandler.NO_OP);

    ArgumentCaptor<UpdateStoreQueryParams> params = ArgumentCaptor.forClass(UpdateStoreQueryParams.class);
    boolean recovery = !disable && !replicateAll && selected;
    if (recovery) {
      verify(mockAdmin).applyMetaStoreRecoveryFromAdminMessage(eq(clusterName), eq(storeName), params.capture());
      verify(mockAdmin, never()).updateStore(anyString(), anyString(), any());
    } else {
      verify(mockAdmin).updateStore(eq(clusterName), eq(storeName), params.capture());
      verify(mockAdmin, never()).applyMetaStoreRecoveryFromAdminMessage(anyString(), anyString(), any());
    }
    assertEquals(
        params.getValue().disableMetaStore(),
        recovery ? Optional.of(false) : disable && (selected || replicateAll) ? Optional.of(true) : Optional.empty());
  }

  @Test
  public void testDisabledMetadataWorkIsCheckpointedAndReplayDoesNotBlockNextOperation() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName);
    doThrow(new MetaSystemStoreDisabledException(metaName)).when(mockAdmin)
        .addVersionAndStartIngestion(
            anyString(), anyString(), anyString(), anyInt(), anyInt(), any(), any(), anyLong(), anyLong(), anyInt(),
            any(Boolean.class), anyString(), anyInt(), anyInt(), anyInt());
    doThrow(new MetaSystemStoreDisabledException(metaName)).when(mockAdmin)
        .validateAndMaybeRetrySystemStoreAutoCreation(clusterName, storeName, VeniceSystemStoreType.META_STORE);
    AdminOperationWrapper creation = createAddVersionWrapper(1L, Collections.emptyList(), false, null);
    ((AddVersion) creation.getAdminOperation().payloadUnion).storeName = metaName;
    AdminOperationWrapper validation = createMockAdminOperationWrapper(2L);
    validation.getAdminOperation().operationType = AdminMessageType.META_SYSTEM_STORE_AUTO_CREATION_VALIDATION.getValue();
    MetaSystemStoreAutoCreationValidation payload = new MetaSystemStoreAutoCreationValidation();
    payload.clusterName = clusterName;
    payload.storeName = storeName;
    validation.getAdminOperation().payloadUnion = payload;
    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(creation);
    queue.add(validation);
    queue.add(createUpdateStoreWrapper(3L, false));
    runAdminQueue(queue, false, StoreUpdateHandler.NO_OP);
    assertTrue(queue.isEmpty());
    assertEquals(lastSucceededExecutionIdMap.get(storeName), Long.valueOf(3));
    verify(mockExecutionIdAccessor).updateLastSucceededExecutionIdMap(clusterName, storeName, 1L);
    verify(mockExecutionIdAccessor).updateLastSucceededExecutionIdMap(clusterName, storeName, 2L);
    verify(mockStats, never()).recordFailedAdminConsumption();

    // Restart from the persisted regular-store checkpoint, then replay an old recovery and creation.
    lastSucceededExecutionIdMap = new ConcurrentHashMap<>(lastSucceededExecutionIdMap);
    AdminOperationWrapper oldRecovery = createUpdateStoreWrapper(2L, false);
    UpdateStore update = (UpdateStore) oldRecovery.getAdminOperation().payloadUnion;
    update.replicateAllConfigs = false;
    update.updatedConfigsList = Collections.singletonList(DISABLE_META_STORE);
    queue.add(oldRecovery);
    queue.add(creation);
    queue.add(createUpdateStoreWrapper(4L, false));
    runAdminQueue(queue, false, StoreUpdateHandler.NO_OP);
    assertTrue(queue.isEmpty());
    assertEquals(lastSucceededExecutionIdMap.get(storeName), Long.valueOf(4));
    verify(mockAdmin, never()).applyMetaStoreRecoveryFromAdminMessage(anyString(), anyString(), any());
    verify(mockAdmin, org.mockito.Mockito.times(2)).updateStore(eq(clusterName), eq(storeName), any());
  }

  @Test
  public void testGenuineMetadataCreationFailureRetainsQueueAndCheckpoint() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    doThrow(new VeniceException("topic creation failed")).when(mockAdmin)
        .addVersionAndStartIngestion(
            anyString(), anyString(), anyString(), anyInt(), anyInt(), any(), any(), anyLong(), anyLong(), anyInt(),
            any(Boolean.class), anyString(), anyInt(), anyInt(), anyInt());
    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createAddVersionWrapper(1L, Collections.emptyList(), false, null));
    queue.add(createUpdateStoreWrapper(2L, false));

    expectThrows(VeniceException.class, () -> runAdminQueue(queue, false, StoreUpdateHandler.NO_OP));

    assertEquals(queue.size(), 2);
    assertNull(lastSucceededExecutionIdMap.get(storeName));
    verify(mockExecutionIdAccessor, never()).updateLastSucceededExecutionIdMap(anyString(), anyString(), anyLong());
    verify(mockAdmin, never()).updateStore(anyString(), anyString(), any());
    verify(mockStats).recordFailedAdminConsumption();
  }

  private Logger mockLogger;
  private VeniceHelixAdmin mockAdmin;
  private ExecutionIdAccessor mockExecutionIdAccessor;
  private AdminConsumptionStats mockStats;
  private ConcurrentHashMap<String, Long> lastSucceededExecutionIdMap;
  private ConcurrentHashMap<String, AtomicInteger> inflightThreadsByStore;
  private String clusterName;
  private String storeName;
  private String regionName;
  private long lastPersistedExecutionId;
  private boolean isParentController;

  @BeforeMethod
  public void setUp() {
    mockLogger = mock(Logger.class);
    mockAdmin = mock(VeniceHelixAdmin.class);
    mockExecutionIdAccessor = mock(ExecutionIdAccessor.class);
    mockStats = mock(AdminConsumptionStats.class);
    lastSucceededExecutionIdMap = new ConcurrentHashMap<>();
    inflightThreadsByStore = new ConcurrentHashMap<>();
    clusterName = "test-cluster";
    storeName = "test-store";
    regionName = "test-region";
    lastPersistedExecutionId = 0L;
    isParentController = false;
  }

  /**
   * Test when there is a new store operation and no violation occurs in inflight counter.
   */
  @Test
  public void testNoViolationInflightCounter() {
    // Setup: Create a task with an empty queue (will exit immediately)
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    // Add a message to the queue so the task has something to process
    Queue<AdminOperationWrapper> internalTopic = new ConcurrentLinkedQueue<>();
    internalTopic.add(createMockAdminOperationWrapper(1L));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        internalTopic,
        mockAdmin,
        mockExecutionIdAccessor,
        isParentController,
        mockStats,
        regionName,
        inflightThreadsByStore);

    // Execute
    task.call();

    // Verify: The inflight counter should have been incremented and then decremented back to 0
    assertNull(inflightThreadsByStore.get(storeName), "Counter should be removed when it reaches 0");

    assertTrue(internalTopic.isEmpty(), "The internal topic queue should be empty after processing.");
  }

  @Test
  public void testEmptyQueueReleasesOwnershipWithoutRunningStartupChecks() {
    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        new ConcurrentLinkedQueue<>(),
        mockAdmin,
        mockExecutionIdAccessor,
        isParentController,
        mockStats,
        regionName,
        inflightThreadsByStore,
        StoreUpdateHandler.NO_OP,
        () -> false,
        true);

    task.call();

    assertTrue(inflightThreadsByStore.isEmpty());
    verify(mockExecutionIdAccessor, never()).getLastSucceededExecutionIdMap(clusterName);
  }

  /**
   * Test when there is a new store operation and no violation occurs in inflight counter. The task fails with an exception.
   */
  @Test
  public void testNoViolationInflightCounterWithCancellationException() throws Exception {
    // Add a message to the queue so the task has something to process
    Queue<AdminOperationWrapper> internalTopic = new ConcurrentLinkedQueue<>();
    internalTopic.add(createMockAdminOperationWrapper(1L));

    CountDownLatch threadStartedLatch = new CountDownLatch(1);
    AtomicReference<Exception> threadException = new AtomicReference<>();
    CountDownLatch completionLatch = new CountDownLatch(1);

    // Setup: Mock admin to throw exception when processing
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenAnswer(invocation -> {
      threadStartedLatch.countDown();
      throw new CancellationException("Task was cancelled");
    });

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        internalTopic,
        mockAdmin,
        mockExecutionIdAccessor,
        isParentController,
        mockStats,
        regionName,
        inflightThreadsByStore);

    // Execute
    Thread thread = new Thread(() -> {
      try {
        task.call();
      } catch (Exception e) {
        threadException.set(e);
      } finally {
        completionLatch.countDown();
      }
    }, "thread-with-exception");

    thread.start();
    boolean threadReady = threadStartedLatch.await(5, TimeUnit.SECONDS);
    assertTrue(threadReady, "The thread should have started");

    // Wait for thread to complete
    boolean completed = completionLatch.await(5, TimeUnit.SECONDS);
    assertTrue(completed, "The thread should complete within timeout");

    assertNotNull(threadException.get(), "Thread should have thrown an exception");
    assertTrue(
        threadException.get() instanceof CancellationException,
        "Thread should have thrown CancellationException");

    // Verify: The inflight counter should have been incremented and then decremented back to 0
    assertNull(inflightThreadsByStore.get(storeName), "Counter should be removed when there is exception");

    assertEquals(internalTopic.size(), 1, "The internal topic queue should have operation after exception.");
  }

  @Test(timeOut = 30_000)
  public void testCancelledWorkerMustDrainBeforeRecoveryCanConsume() throws Exception {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    CountDownLatch olderWorkEntered = new CountDownLatch(1);
    CountDownLatch releaseOlderWork = new CountDownLatch(1);
    CountDownLatch ownerFinished = new CountDownLatch(1);
    doAnswer(invocation -> {
      olderWorkEntered.countDown();
      boolean interrupted = false;
      while (true) {
        try {
          assertTrue(releaseOlderWork.await(10, TimeUnit.SECONDS));
          break;
        } catch (InterruptedException e) {
          // Model an operation which outlives invokeAll's cancellation, such as a blocking external operation.
          interrupted = true;
        }
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
      return null;
    }).when(mockAdmin).addVersionAndStartIngestion(
        anyString(), anyString(), anyString(), anyInt(), anyInt(), any(), any(), anyLong(), anyLong(), anyInt(),
        any(Boolean.class), anyString(), anyInt(), anyInt(), anyInt());
    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    AdminOperationWrapper creation = createAddVersionWrapper(1L, Collections.emptyList(), false, null);
    ((AddVersion) creation.getAdminOperation().payloadUnion).storeName =
        VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName);
    queue.add(creation);
    AdminOperationWrapper recovery = createUpdateStoreWrapper(2L, false);
    UpdateStore message = (UpdateStore) recovery.getAdminOperation().payloadUnion;
    message.replicateAllConfigs = false;
    message.updatedConfigsList = Collections.singletonList(DISABLE_META_STORE);
    queue.add(recovery);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<?> cancelled = worker.submit(() -> {
        try {
          runAdminQueue(queue, false, StoreUpdateHandler.NO_OP);
        } finally {
          ownerFinished.countDown();
        }
      });
      assertTrue(olderWorkEntered.await(10, TimeUnit.SECONDS));
      assertTrue(cancelled.cancel(true));

      expectThrows(VeniceRetriableException.class, () -> runAdminQueue(queue, false, StoreUpdateHandler.NO_OP));

      assertEquals(inflightThreadsByStore.get(storeName).get(), 1);
      assertNull(lastSucceededExecutionIdMap.get(storeName));
      assertEquals(queue.size(), 2);
      verify(mockAdmin, never()).applyMetaStoreRecoveryFromAdminMessage(anyString(), anyString(), any());
      releaseOlderWork.countDown();
      assertTrue(ownerFinished.await(10, TimeUnit.SECONDS));
      assertTrue(queue.isEmpty());
      assertNull(inflightThreadsByStore.get(storeName));
      assertEquals(lastSucceededExecutionIdMap.get(storeName), Long.valueOf(2));
      verify(mockAdmin).applyMetaStoreRecoveryFromAdminMessage(eq(clusterName), eq(storeName), any());
      queue.add(createUpdateStoreWrapper(3L, false));
      runAdminQueue(queue, false, StoreUpdateHandler.NO_OP);
      assertEquals(lastSucceededExecutionIdMap.get(storeName), Long.valueOf(3));
    } finally {
      releaseOlderWork.countDown();
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test(timeOut = 30_000)
  public void testReplacementQueueRefreshesCheckpointAfterOlderWorkerFinishesOppositeControl() throws Exception {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    ConcurrentHashMap<String, Long> durable = new ConcurrentHashMap<>();
    durable.put(storeName, 9L);
    lastSucceededExecutionIdMap.put(storeName, 9L);
    doReturn(durable).when(mockExecutionIdAccessor).getLastSucceededExecutionIdMap(clusterName);
    doAnswer(invocation -> {
      durable.put(storeName, invocation.getArgument(2));
      return null;
    }).when(mockExecutionIdAccessor).updateLastSucceededExecutionIdMap(eq(clusterName), eq(storeName), anyLong());
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean disabled = new AtomicBoolean(true);
    doAnswer(invocation -> {
      disabled.set(false);
      entered.countDown();
      assertTrue(release.await(10, TimeUnit.SECONDS));
      return null;
    }).when(mockAdmin).applyMetaStoreRecoveryFromAdminMessage(eq(clusterName), eq(storeName), any());
    doAnswer(invocation -> {
      UpdateStoreQueryParams params = invocation.getArgument(2);
      if (params.disableMetaStore().orElse(false)) {
        disabled.set(true);
      }
      return null;
    }).when(mockAdmin).updateStore(eq(clusterName), eq(storeName), any());
    AdminOperationWrapper recovery = createUpdateStoreWrapper(10L, false);
    UpdateStore recoverPayload = (UpdateStore) recovery.getAdminOperation().payloadUnion;
    recoverPayload.replicateAllConfigs = false;
    recoverPayload.updatedConfigsList = Collections.singletonList(DISABLE_META_STORE);
    AdminOperationWrapper disable = createUpdateStoreWrapper(11L, false);
    UpdateStore disablePayload = (UpdateStore) disable.getAdminOperation().payloadUnion;
    disablePayload.disableMetaStore = true;
    disablePayload.replicateAllConfigs = false;
    disablePayload.updatedConfigsList = Collections.singletonList(DISABLE_META_STORE);
    Queue<AdminOperationWrapper> abandoned = new ConcurrentLinkedQueue<>(Arrays.asList(recovery, disable));
    Queue<AdminOperationWrapper> replacementQueue =
        new ConcurrentLinkedQueue<>(Arrays.asList(recovery, createUpdateStoreWrapper(12L, false)));
    ConcurrentHashMap<String, Long> staleSnapshot = new ConcurrentHashMap<>(durable);
    AdminExecutionTask replacement = new AdminExecutionTask(
        mockLogger, clusterName, storeName, staleSnapshot, 9L, replacementQueue, mockAdmin, mockExecutionIdAccessor,
        false, mockStats, regionName, inflightThreadsByStore, StoreUpdateHandler.NO_OP, () -> true, true);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<?> older = worker.submit(() -> runAdminQueue(abandoned, false, StoreUpdateHandler.NO_OP));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      expectThrows(VeniceRetriableException.class, replacement::call);
      release.countDown();
      older.get(10, TimeUnit.SECONDS);
      assertEquals(durable.get(storeName), Long.valueOf(11));

      replacement.call();

      assertTrue(disabled.get(), "the old recovery must not clear the newer persisted disable");
      assertTrue(replacementQueue.isEmpty());
      assertEquals(durable.get(storeName), Long.valueOf(12));
      verify(mockAdmin, org.mockito.Mockito.times(1)).applyMetaStoreRecoveryFromAdminMessage(eq(clusterName), eq(storeName), any());
      verify(mockExecutionIdAccessor).getLastSucceededExecutionIdMap(clusterName);
      verify(mockExecutionIdAccessor, org.mockito.Mockito.times(1)).updateLastSucceededExecutionIdMap(clusterName, storeName, 10L);
    } finally {
      release.countDown();
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  /**
   * Helper method to create a mock AdminOperationWrapper.
   */
  private AdminOperationWrapper createMockAdminOperationWrapper(long executionId) {
    AdminOperation adminOperation = new AdminOperation();
    adminOperation.operationType = AdminMessageType.STORE_CREATION.getValue();
    adminOperation.executionId = executionId;

    StoreCreation storeCreation = new StoreCreation();
    storeCreation.clusterName = clusterName;
    storeCreation.storeName = storeName;
    storeCreation.owner = "test-owner";
    storeCreation.keySchema = new com.linkedin.venice.controller.kafka.protocol.admin.SchemaMeta();
    storeCreation.keySchema.schemaType = SchemaType.AVRO_1_4.getValue();
    storeCreation.keySchema.definition = "\"string\"";
    storeCreation.valueSchema = new com.linkedin.venice.controller.kafka.protocol.admin.SchemaMeta();
    storeCreation.valueSchema.schemaType = SchemaType.AVRO_1_4.getValue();
    storeCreation.valueSchema.definition = "\"string\"";

    adminOperation.payloadUnion = storeCreation;

    PubSubPosition position = InMemoryPubSubPosition.of(1L);
    AdminOperationWrapper wrapper = new AdminOperationWrapper(
        adminOperation,
        position,
        executionId,
        System.currentTimeMillis(),
        System.currentTimeMillis(),
        System.currentTimeMillis());

    return wrapper;
  }

  @Test
  public void testResolvePausedRegions_NotPausedReturnsEmpty() {
    com.linkedin.venice.controller.kafka.protocol.admin.UpdateStore message =
        new com.linkedin.venice.controller.kafka.protocol.admin.UpdateStore();
    message.ingestionPauseMode = com.linkedin.venice.meta.IngestionPauseMode.NOT_PAUSED.getValue();
    message.ingestionPausedRegions = java.util.Arrays.asList("should-be-ignored");
    // Even if the message carries a stale list, NOT_PAUSED normalizes to empty so stale regions
    // never leak past a resume.
    assertTrue(AdminExecutionTask.resolvePausedRegions(message).isEmpty());
  }

  @Test
  public void testResolvePausedRegions_NullRegionsReturnsEmpty() {
    com.linkedin.venice.controller.kafka.protocol.admin.UpdateStore message =
        new com.linkedin.venice.controller.kafka.protocol.admin.UpdateStore();
    message.ingestionPauseMode = com.linkedin.venice.meta.IngestionPauseMode.ALL_VERSIONS.getValue();
    message.ingestionPausedRegions = null;
    // Defensive: older admin messages may not populate the field; must not NPE.
    assertTrue(AdminExecutionTask.resolvePausedRegions(message).isEmpty());
  }

  @Test
  public void testResolvePausedRegions_PausedWithRegionsConvertsCharSequenceToString() {
    com.linkedin.venice.controller.kafka.protocol.admin.UpdateStore message =
        new com.linkedin.venice.controller.kafka.protocol.admin.UpdateStore();
    message.ingestionPauseMode = com.linkedin.venice.meta.IngestionPauseMode.ALL_VERSIONS.getValue();
    message.ingestionPausedRegions = java.util.Arrays.asList("dc-0", "dc-1");
    java.util.List<String> resolved = AdminExecutionTask.resolvePausedRegions(message);
    assertEquals(resolved, java.util.Arrays.asList("dc-0", "dc-1"));
  }

  // --- Degraded mode skipConsumption tests ---
  // These exercise the actual AdminExecutionTask.handleAddVersion code path with mock
  // AddVersion messages and verify whether addVersionAndStartIngestion is called or skipped
  // based on the degradedDatacenters field embedded in the AddVersion admin message.

  @Test
  public void testDegradedDcSkipsAddVersionEvenWithDeferredSwap() {
    // Region is excluded from targetedRegions AND listed in message.degradedDatacenters
    // AND versionSwapDeferred=true. The degraded DC should skip consumption.
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createAddVersionWrapper(1L, Arrays.asList("other-region"), true, Arrays.asList(regionName)));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        isParentController,
        mockStats,
        regionName,
        inflightThreadsByStore);
    task.call();

    // addVersionAndStartIngestion should NOT have been called — degraded DC skips
    // 14-param overload on VeniceHelixAdmin (not the 12-param Admin interface method)
    verify(mockAdmin, never()).addVersionAndStartIngestion(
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
        any(Boolean.class),
        anyString(),
        anyInt(),
        anyInt(),
        anyInt());
  }

  @Test
  public void testNonDegradedDcWithDeferredSwapProcessesAddVersion() {
    // Region is excluded from targetedRegions AND versionSwapDeferred=true BUT NOT in
    // message.degradedDatacenters. Existing behavior: non-degraded region with deferred swap
    // should process the version (this is how targeted region push with deferred swap works).
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createAddVersionWrapper(1L, Arrays.asList("other-region"), true, null));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        isParentController,
        mockStats,
        regionName,
        inflightThreadsByStore);
    task.call();

    // addVersionAndStartIngestion SHOULD have been called — non-degraded DC with deferred swap
    // 14-param overload on VeniceHelixAdmin (not the 12-param Admin interface method)
    verify(mockAdmin).addVersionAndStartIngestion(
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
        any(Boolean.class),
        anyString(),
        anyInt(),
        anyInt(),
        anyInt());
  }

  @Test
  public void testTargetedRegionAlwaysProcessesAddVersion() {
    // Region IS in targetedRegions — should always process regardless of degraded state.
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createAddVersionWrapper(1L, Arrays.asList(regionName), true, null));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        isParentController,
        mockStats,
        regionName,
        inflightThreadsByStore);
    task.call();

    // addVersionAndStartIngestion SHOULD have been called — targeted region always processes
    // 14-param overload on VeniceHelixAdmin (not the 12-param Admin interface method)
    verify(mockAdmin).addVersionAndStartIngestion(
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
        any(Boolean.class),
        anyString(),
        anyInt(),
        anyInt(),
        anyInt());
  }

  /**
   * Verifies that the {@code targetRegionPromoted} field set on an {@code UpdateStore} admin message
   * is propagated into the {@code UpdateStoreQueryParams} passed to {@code admin.updateStore}.
   * This covers the single-line addition in {@code AdminExecutionTask.handleSetStore}:
   * {@code .setTargetRegionPromoted(message.targetRegionPromoted)}.
   */
  @Test
  public void testHandleSetStore_TargetRegionPromoted_PropagatedToParams() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createUpdateStoreWrapper(1L, true));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        /* isParentController= */ false,
        mockStats,
        regionName,
        inflightThreadsByStore);

    task.call();

    ArgumentCaptor<UpdateStoreQueryParams> captor = ArgumentCaptor.forClass(UpdateStoreQueryParams.class);
    verify(mockAdmin, atLeastOnce()).updateStore(eq(clusterName), eq(storeName), captor.capture());
    assertTrue(
        captor.getAllValues().stream().anyMatch(p -> p.getTargetRegionPromoted().orElse(false)),
        "updateStore must be called with targetRegionPromoted=true when message.targetRegionPromoted=true");
  }

  @Test
  public void testHandleSetStore_TargetRegionPromoted_FalseByDefault() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createUpdateStoreWrapper(1L, false));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        /* isParentController= */ false,
        mockStats,
        regionName,
        inflightThreadsByStore);

    task.call();

    ArgumentCaptor<UpdateStoreQueryParams> captor = ArgumentCaptor.forClass(UpdateStoreQueryParams.class);
    verify(mockAdmin, atLeastOnce()).updateStore(eq(clusterName), eq(storeName), captor.capture());
    assertTrue(
        captor.getAllValues().stream().noneMatch(p -> p.getTargetRegionPromoted().orElse(false)),
        "updateStore must not be called with targetRegionPromoted=true when message.targetRegionPromoted=false");
  }

  @Test(dataProvider = "ttlRepushEnabledValues")
  public void testHandleSetStoreTTLRepushEnabledPropagatedToParams(boolean ttlRepushEnabled) {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);

    AdminOperationWrapper wrapper = createUpdateStoreWrapper(1L, false);
    UpdateStore updateStore = (UpdateStore) wrapper.getAdminOperation().payloadUnion;
    updateStore.ttlRepushEnabled = ttlRepushEnabled;
    updateStore.replicateAllConfigs = false;
    updateStore.updatedConfigsList.add(TTL_REPUSH_ENABLED);
    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(wrapper);

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        false,
        mockStats,
        regionName,
        inflightThreadsByStore);

    task.call();

    ArgumentCaptor<UpdateStoreQueryParams> captor = ArgumentCaptor.forClass(UpdateStoreQueryParams.class);
    verify(mockAdmin, atLeastOnce()).updateStore(eq(clusterName), eq(storeName), captor.capture());
    assertTrue(
        captor.getAllValues().stream().anyMatch(p -> p.isTTLRepushEnabled().equals(Optional.of(ttlRepushEnabled))));
  }

  @DataProvider(name = "ttlRepushEnabledValues")
  public Object[][] ttlRepushEnabledValues() {
    return new Object[][] { { true }, { false } };
  }

  @Test
  public void testHandleSetStoreOmitsTTLRepushEnabledForUnrelatedPartialUpdate() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);

    AdminOperationWrapper wrapper = createUpdateStoreWrapper(1L, false);
    UpdateStore updateStore = (UpdateStore) wrapper.getAdminOperation().payloadUnion;
    updateStore.ttlRepushEnabled = true;
    updateStore.replicateAllConfigs = false;
    updateStore.updatedConfigsList.add(GLOBAL_RT_DIV_ENABLED);
    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(wrapper);

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        false,
        mockStats,
        regionName,
        inflightThreadsByStore);

    task.call();

    ArgumentCaptor<UpdateStoreQueryParams> captor = ArgumentCaptor.forClass(UpdateStoreQueryParams.class);
    verify(mockAdmin, atLeastOnce()).updateStore(eq(clusterName), eq(storeName), captor.capture());
    assertEquals(captor.getValue().isTTLRepushEnabled(), Optional.empty());
  }

  @Test
  public void testHandleSetStore_ThroughputQuota_PropagatedToParams() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createUpdateStoreWrapper(1L, false, 123456L, 789L));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        /* isParentController= */ false,
        mockStats,
        regionName,
        inflightThreadsByStore);

    task.call();

    ArgumentCaptor<UpdateStoreQueryParams> captor = ArgumentCaptor.forClass(UpdateStoreQueryParams.class);
    verify(mockAdmin, atLeastOnce()).updateStore(eq(clusterName), eq(storeName), captor.capture());
    assertTrue(
        captor.getAllValues()
            .stream()
            .anyMatch(
                p -> p.getThroughputQuotaInBytes().equals(Optional.of(123456L))
                    && p.getThroughputQuotaInRecords().equals(Optional.of(789L))),
        "updateStore must be called with throughput quota values propagated from the UpdateStore message");
  }

  @Test
  public void testParentStoreUpdateHandlerReceivesFinalStoreBeforeCheckpoint() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    Store mutableStore = mock(Store.class);
    Store finalStoreSnapshot = mock(Store.class);
    when(mockAdmin.getStore(clusterName, storeName)).thenReturn(mutableStore);
    when(mutableStore.cloneStore()).thenReturn(finalStoreSnapshot);
    when(finalStoreSnapshot.getName()).thenReturn(storeName);
    when(finalStoreSnapshot.getOwner()).thenReturn("final-owner");
    StoreUpdateHandler storeUpdateHandler = mock(StoreUpdateHandler.class);
    doAnswer(invocation -> {
      assertNull(lastSucceededExecutionIdMap.get(storeName));
      return null;
    }).when(storeUpdateHandler).handleStoreUpdate(eq(clusterName), any(Store.class), any());

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createExplicitConfigListUpdateStoreWrapper(1L));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        true,
        mockStats,
        regionName,
        inflightThreadsByStore,
        storeUpdateHandler,
        () -> true,
        false);

    task.call();

    ArgumentCaptor<Store> storeCaptor = ArgumentCaptor.forClass(Store.class);
    ArgumentCaptor<Set<String>> updatedConfigsCaptor = ArgumentCaptor.forClass(Set.class);
    InOrder inOrder = inOrder(mockAdmin, mutableStore, storeUpdateHandler, mockExecutionIdAccessor);
    inOrder.verify(mockAdmin).updateStore(eq(clusterName), eq(storeName), any(UpdateStoreQueryParams.class));
    inOrder.verify(mockAdmin).getStore(clusterName, storeName);
    inOrder.verify(mutableStore).cloneStore();
    inOrder.verify(storeUpdateHandler)
        .handleStoreUpdate(eq(clusterName), storeCaptor.capture(), updatedConfigsCaptor.capture());
    inOrder.verify(mockExecutionIdAccessor).updateLastSucceededExecutionIdMap(clusterName, storeName, 1L);

    Store callbackStore = storeCaptor.getValue();
    assertEquals(callbackStore.getName(), storeName);
    assertEquals(callbackStore.getOwner(), "final-owner");
    assertThrows(UnsupportedOperationException.class, () -> callbackStore.setOwner("new-owner"));
    Set<String> updatedConfigs = updatedConfigsCaptor.getValue();
    assertEquals(updatedConfigs, Collections.singleton(READ_QUOTA_IN_CU));
    assertThrows(UnsupportedOperationException.class, () -> updatedConfigs.add("another-config"));
    assertEquals(lastSucceededExecutionIdMap.get(storeName), Long.valueOf(1L));
  }

  @Test
  public void testParentStoreUpdateHandlerReceivesEmptyConfigSetForReplicateAllUpdate() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    Store mutableStore = mock(Store.class);
    Store finalStoreSnapshot = mock(Store.class);
    when(mockAdmin.getStore(clusterName, storeName)).thenReturn(mutableStore);
    when(mutableStore.cloneStore()).thenReturn(finalStoreSnapshot);
    when(finalStoreSnapshot.getName()).thenReturn(storeName);
    StoreUpdateHandler storeUpdateHandler = mock(StoreUpdateHandler.class);

    AdminOperationWrapper wrapper = createUpdateStoreWrapper(1L, false);
    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(wrapper);

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        true,
        mockStats,
        regionName,
        inflightThreadsByStore,
        storeUpdateHandler,
        () -> true,
        false);

    task.call();

    ArgumentCaptor<Set<String>> updatedConfigsCaptor = ArgumentCaptor.forClass(Set.class);
    verify(storeUpdateHandler).handleStoreUpdate(eq(clusterName), any(Store.class), updatedConfigsCaptor.capture());
    // An empty set is the documented signal for "replicate-all"; the final store snapshot is the source of truth.
    Set<String> updatedConfigs = updatedConfigsCaptor.getValue();
    assertTrue(updatedConfigs.isEmpty());
    assertThrows(UnsupportedOperationException.class, () -> updatedConfigs.add("another-config"));
    assertEquals(lastSucceededExecutionIdMap.get(storeName), Long.valueOf(1L));
  }

  @Test
  public void testParentStoreUpdateWithDefaultNoOpHandlerDoesNotFetchStore() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createUpdateStoreWrapper(1L, false));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        true,
        mockStats,
        regionName,
        inflightThreadsByStore);

    task.call();

    verify(mockAdmin, never()).getStore(anyString(), anyString());
    verify(mockExecutionIdAccessor).updateLastSucceededExecutionIdMap(clusterName, storeName, 1L);
    assertEquals(lastSucceededExecutionIdMap.get(storeName), Long.valueOf(1L));
    assertTrue(queue.isEmpty());
  }

  @Test
  public void testChildControllerDoesNotInvokeStoreUpdateHandlerOrFetchStore() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    StoreUpdateHandler storeUpdateHandler = mock(StoreUpdateHandler.class);

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createUpdateStoreWrapper(1L, false));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        false,
        mockStats,
        regionName,
        inflightThreadsByStore,
        storeUpdateHandler,
        () -> true,
        false);

    task.call();

    verify(storeUpdateHandler, never()).handleStoreUpdate(anyString(), any(Store.class), any());
    verify(mockAdmin, never()).getStore(anyString(), anyString());
    verify(mockExecutionIdAccessor).updateLastSucceededExecutionIdMap(clusterName, storeName, 1L);
  }

  @Test
  public void testStoreUpdateHandlerFailureLeavesExecutionIdUnadvanced() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    Store mutableStore = mock(Store.class);
    Store finalStoreSnapshot = mock(Store.class);
    when(mockAdmin.getStore(clusterName, storeName)).thenReturn(mutableStore);
    when(mutableStore.cloneStore()).thenReturn(finalStoreSnapshot);
    StoreUpdateHandler storeUpdateHandler = mock(StoreUpdateHandler.class);
    AtomicInteger handlerInvocationCount = new AtomicInteger();
    List<Set<String>> receivedUpdatedConfigs = new java.util.concurrent.CopyOnWriteArrayList<>();
    doAnswer(invocation -> {
      receivedUpdatedConfigs.add(invocation.getArgument(2));
      if (handlerInvocationCount.incrementAndGet() == 1) {
        throw new VeniceUnsupportedOperationException("store update callback");
      }
      return null;
    }).when(storeUpdateHandler).handleStoreUpdate(eq(clusterName), any(Store.class), any());

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createExplicitConfigListUpdateStoreWrapper(1L));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        true,
        mockStats,
        regionName,
        inflightThreadsByStore,
        storeUpdateHandler,
        () -> true,
        false);

    StoreUpdateCallbackException thrown = expectThrows(StoreUpdateCallbackException.class, task::call);
    assertTrue(thrown.getCause() instanceof VeniceUnsupportedOperationException);
    // The wrapper must be retriable so the admin consumer counts callback retries as retriable (INFO) rather than
    // classifying every intentional retry as a non-retriable ERROR failure.
    verify(mockStats).recordFailedRetriableAdminConsumption();
    verify(mockStats, never()).recordFailedAdminConsumption();

    verify(mockExecutionIdAccessor, never()).updateLastSucceededExecutionIdMap(anyString(), anyString(), anyLong());
    assertNull(lastSucceededExecutionIdMap.get(storeName));
    assertEquals(queue.size(), 1);

    task.call();

    assertEquals(handlerInvocationCount.get(), 2);
    assertEquals(
        receivedUpdatedConfigs,
        Arrays.asList(Collections.singleton(READ_QUOTA_IN_CU), Collections.singleton(READ_QUOTA_IN_CU)));
    assertThrows(UnsupportedOperationException.class, () -> receivedUpdatedConfigs.get(0).add("another-config"));
    verify(mockExecutionIdAccessor).updateLastSucceededExecutionIdMap(clusterName, storeName, 1L);
    assertEquals(lastSucceededExecutionIdMap.get(storeName), Long.valueOf(1L));
  }

  @Test
  public void testStoreUpdateHandlerVeniceNoStoreExceptionIsWrapped() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    Store mutableStore = mock(Store.class);
    Store finalStoreSnapshot = mock(Store.class);
    when(mockAdmin.getStore(clusterName, storeName)).thenReturn(mutableStore);
    when(mutableStore.cloneStore()).thenReturn(finalStoreSnapshot);
    StoreUpdateHandler storeUpdateHandler = mock(StoreUpdateHandler.class);
    doThrow(new VeniceNoStoreException(storeName)).when(storeUpdateHandler)
        .handleStoreUpdate(eq(clusterName), any(Store.class), any());

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createUpdateStoreWrapper(1L, false));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        true,
        mockStats,
        regionName,
        inflightThreadsByStore,
        storeUpdateHandler,
        () -> true,
        false);

    // A handler throwing VeniceNoStoreException must be wrapped so the admin consumer cannot mistake it for the
    // UPDATE_STORE target being absent and auto-skip a durable update that actually succeeded.
    StoreUpdateCallbackException thrown = expectThrows(StoreUpdateCallbackException.class, task::call);
    assertTrue(thrown.getCause() instanceof VeniceNoStoreException);
    verify(mockExecutionIdAccessor, never()).updateLastSucceededExecutionIdMap(anyString(), anyString(), anyLong());
    assertNull(lastSucceededExecutionIdMap.get(storeName));
  }

  @Test
  public void testStoreUpdateHandlerFailsWhenFinalStoreMissing() {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);
    when(mockAdmin.getStore(clusterName, storeName)).thenReturn(null);
    StoreUpdateHandler storeUpdateHandler = mock(StoreUpdateHandler.class);

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(createUpdateStoreWrapper(1L, false));

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        true,
        mockStats,
        regionName,
        inflightThreadsByStore,
        storeUpdateHandler,
        () -> true,
        false);

    // A missing final store must fail retriably rather than NPE, must not advance the execution id, and must be
    // classified as a retriable admin consumption failure so it is retried consistently with callback failures.
    assertThrows(VeniceRetriableException.class, task::call);
    verify(storeUpdateHandler, never()).handleStoreUpdate(anyString(), any(Store.class), any());
    verify(mockExecutionIdAccessor, never()).updateLastSucceededExecutionIdMap(anyString(), anyString(), anyLong());
    verify(mockStats).recordFailedRetriableAdminConsumption();
    verify(mockStats, never()).recordFailedAdminConsumption();
    assertNull(lastSucceededExecutionIdMap.get(storeName));
  }

  @Test(dataProvider = "pubSubEncryptionKeyUrnCases")
  public void testHandleSetStorePubSubEncryptionKeyUrn(
      boolean encryptionEnabled,
      String pubSubEncryptionKeyUrn,
      Optional<String> expectedPubSubEncryptionKeyUrn) {
    when(mockAdmin.isLeaderControllerFor(clusterName)).thenReturn(true);

    AdminOperationWrapper wrapper = createUpdateStoreWrapper(1L, false);
    UpdateStore updateStore = (UpdateStore) wrapper.getAdminOperation().payloadUnion;
    updateStore.encryptionEnabled = encryptionEnabled;
    updateStore.pubSubEncryptionKeyUrn = pubSubEncryptionKeyUrn;

    Queue<AdminOperationWrapper> queue = new ConcurrentLinkedQueue<>();
    queue.add(wrapper);

    AdminExecutionTask task = new AdminExecutionTask(
        mockLogger,
        clusterName,
        storeName,
        lastSucceededExecutionIdMap,
        lastPersistedExecutionId,
        queue,
        mockAdmin,
        mockExecutionIdAccessor,
        /* isParentController= */ false,
        mockStats,
        regionName,
        inflightThreadsByStore);

    task.call();

    ArgumentCaptor<UpdateStoreQueryParams> captor = ArgumentCaptor.forClass(UpdateStoreQueryParams.class);
    verify(mockAdmin, atLeastOnce()).updateStore(eq(clusterName), eq(storeName), captor.capture());
    assertEquals(captor.getValue().getPubSubEncryptionKeyUrn(), expectedPubSubEncryptionKeyUrn);
  }

  @DataProvider(name = "pubSubEncryptionKeyUrnCases")
  public Object[][] pubSubEncryptionKeyUrnCases() {
    String pubSubEncryptionKeyUrn = "keyUrn:abc";
    return new Object[][] { { true, pubSubEncryptionKeyUrn, Optional.of(pubSubEncryptionKeyUrn) },
        { false, pubSubEncryptionKeyUrn, Optional.empty() }, { true, "   ", Optional.empty() } };
  }

  private AdminOperationWrapper createUpdateStoreWrapper(long executionId, boolean targetRegionPromoted) {
    return createUpdateStoreWrapper(executionId, targetRegionPromoted, -1L, -1L);
  }

  /**
   * Builds an UPDATE_STORE fixture in the production "explicit config list" shape: replicate-all disabled with a
   * non-empty {@code updatedConfigsList}. {@code StoreConfigUpdater} clears the list whenever replicate-all is
   * enabled, so the two shapes are mutually exclusive; config-key assertions must use this one.
   */
  private AdminOperationWrapper createExplicitConfigListUpdateStoreWrapper(long executionId) {
    return createUpdateStoreWrapper(executionId, false, -1L, -1L, false);
  }

  private AdminOperationWrapper createUpdateStoreWrapper(
      long executionId,
      boolean targetRegionPromoted,
      long throughputQuotaInBytes,
      long throughputQuotaInRecords) {
    return createUpdateStoreWrapper(
        executionId,
        targetRegionPromoted,
        throughputQuotaInBytes,
        throughputQuotaInRecords,
        true);
  }

  private AdminOperationWrapper createUpdateStoreWrapper(
      long executionId,
      boolean targetRegionPromoted,
      long throughputQuotaInBytes,
      long throughputQuotaInRecords,
      boolean replicateAllConfigs) {
    AdminOperation adminOperation = new AdminOperation();
    adminOperation.operationType = AdminMessageType.UPDATE_STORE.getValue();
    adminOperation.executionId = executionId;

    UpdateStore updateStore = new UpdateStore();
    updateStore.clusterName = clusterName;
    updateStore.storeName = storeName;
    updateStore.owner = "test-owner";
    updateStore.partitionNum = 1;
    updateStore.currentVersion = -1;
    updateStore.enableReads = true;
    updateStore.enableWrites = true;
    updateStore.storageQuotaInByte = 21474836480L;
    updateStore.readQuotaInCU = 1800L;
    updateStore.accessControlled = false;
    updateStore.compressionStrategy = 0;
    updateStore.chunkingEnabled = false;
    updateStore.rmdChunkingEnabled = false;
    updateStore.batchGetLimit = -1;
    updateStore.numVersionsToPreserve = 0;
    updateStore.incrementalPushEnabled = false;
    updateStore.separateRealTimeTopicEnabled = false;
    updateStore.isMigrating = false;
    updateStore.writeComputationEnabled = false;
    updateStore.replicationMetadataVersionID = -1;
    updateStore.readComputationEnabled = false;
    updateStore.bootstrapToOnlineTimeoutInHours = 24;
    updateStore.backupStrategy = 0;
    updateStore.clientDecompressionEnabled = true;
    updateStore.schemaAutoRegisterFromPushJobEnabled = false;
    updateStore.hybridStoreOverheadBypass = false;
    updateStore.hybridStoreDiskQuotaEnabled = false;
    updateStore.nativeReplicationEnabled = false;
    updateStore.latestSuperSetValueSchemaId = -1;
    updateStore.replicationFactor = 3;
    updateStore.migrationDuplicateStore = false;
    updateStore.backupVersionRetentionMs = -1L;
    updateStore.activeActiveReplicationEnabled = false;
    updateStore.blobTransferEnabled = false;
    updateStore.nearlineProducerCompressionEnabled = true;
    updateStore.nearlineProducerCountPerWriter = 1;
    updateStore.targetSwapRegionWaitTime = 60;
    updateStore.isDaVinciHeartBeatReported = false;
    updateStore.globalRtDivEnabled = false;
    updateStore.ttlRepushEnabled = false;
    updateStore.enumSchemaEvolutionAllowed = false;
    updateStore.flinkVeniceViewsEnabled = false;
    updateStore.unusedSchemaDeletionEnabled = false;
    updateStore.updatedConfigsList = new java.util.ArrayList<>();
    // Production UPDATE_STORE messages carry an explicit updatedConfigsList only when replicate-all is disabled;
    // StoreConfigUpdater replaces the list with an empty one whenever replicateAllConfigs is true. Keep the fixture
    // in that realistic shape so config-key assertions reflect what a handler actually receives.
    updateStore.replicateAllConfigs = replicateAllConfigs;
    if (!replicateAllConfigs) {
      updateStore.updatedConfigsList.add(READ_QUOTA_IN_CU);
      if (throughputQuotaInBytes >= 0) {
        updateStore.updatedConfigsList.add(THROUGHPUT_QUOTA_IN_BYTES);
      }
      if (throughputQuotaInRecords >= 0) {
        updateStore.updatedConfigsList.add(THROUGHPUT_QUOTA_IN_RECORDS);
      }
    }
    updateStore.storeLifecycleHooks = new java.util.ArrayList<>();
    updateStore.keyUrnCompressionEnabled = false;
    updateStore.keyUrnFields = new java.util.ArrayList<>();
    updateStore.throughputQuotaInBytes = throughputQuotaInBytes;
    updateStore.throughputQuotaInRecords = throughputQuotaInRecords;
    updateStore.previousCurrentVersion = -1;
    updateStore.transientRecordCacheEnabled = false;
    updateStore.mergedValueRmdColumnFamilyEnabled = false;
    updateStore.ingestionPauseMode = 0;
    updateStore.ingestionPausedRegions = new java.util.ArrayList<>();
    updateStore.targetRegionPromoted = targetRegionPromoted;
    updateStore.storageMode = 0;
    updateStore.externalStorageReadMode = 0;

    adminOperation.payloadUnion = updateStore;

    PubSubPosition position = InMemoryPubSubPosition.of(1L);
    return new AdminOperationWrapper(
        adminOperation,
        position,
        executionId,
        System.currentTimeMillis(),
        System.currentTimeMillis(),
        System.currentTimeMillis());
  }

  private AdminOperationWrapper createAddVersionWrapper(
      long executionId,
      java.util.List<String> targetedRegions,
      boolean versionSwapDeferred,
      java.util.List<String> degradedDatacenters) {
    AdminOperation adminOperation = new AdminOperation();
    adminOperation.operationType = AdminMessageType.ADD_VERSION.getValue();
    adminOperation.executionId = executionId;

    AddVersion addVersion = new AddVersion();
    addVersion.clusterName = clusterName;
    addVersion.storeName = storeName;
    addVersion.pushJobId = "test-push-job";
    addVersion.versionNum = 1;
    addVersion.numberOfPartitions = 1;
    addVersion.pushType = Version.PushType.BATCH.getValue();
    addVersion.pushStreamSourceAddress = null;
    addVersion.rewindTimeInSecondsOverride = -1;
    addVersion.timestampMetadataVersionId = -1;
    addVersion.versionSwapDeferred = versionSwapDeferred;
    addVersion.targetedRegions = new java.util.ArrayList<>(targetedRegions);
    addVersion.repushSourceVersion = -1;
    addVersion.currentRTVersionNumber = 0;
    addVersion.repushTtlSeconds = -1;
    addVersion.degradedDatacenters =
        degradedDatacenters != null ? new java.util.ArrayList<>(degradedDatacenters) : null;

    adminOperation.payloadUnion = addVersion;

    PubSubPosition position = InMemoryPubSubPosition.of(1L);
    return new AdminOperationWrapper(
        adminOperation,
        position,
        executionId,
        System.currentTimeMillis(),
        System.currentTimeMillis(),
        System.currentTimeMillis());
  }
}
