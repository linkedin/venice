package com.linkedin.venice.controller;

import static com.linkedin.venice.ConfigKeys.CONTROLLER_AUTO_MATERIALIZE_DAVINCI_PUSH_STATUS_SYSTEM_STORE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_AUTO_MATERIALIZE_META_SYSTEM_STORE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.DISABLE_META_STORE;
import static com.linkedin.venice.system.store.MetaStoreWriter.KEY_STRING_CLUSTER_NAME;
import static com.linkedin.venice.system.store.MetaStoreWriter.KEY_STRING_STORE_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.linkedin.venice.AdminTool;
import com.linkedin.venice.client.store.AvroSpecificStoreClient;
import com.linkedin.venice.client.store.ClientConfig;
import com.linkedin.venice.client.store.ClientFactory;
import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.controller.kafka.AdminTopicUtils;
import com.linkedin.venice.controller.kafka.protocol.admin.AdminOperation;
import com.linkedin.venice.controller.kafka.protocol.admin.MetaSystemStoreAutoCreationValidation;
import com.linkedin.venice.controller.kafka.protocol.admin.UpdateStore;
import com.linkedin.venice.controller.kafka.protocol.enums.AdminMessageType;
import com.linkedin.venice.controller.kafka.protocol.serializer.AdminOperationSerializer;
import com.linkedin.venice.controller.systemstore.MetadataRetirementTestSupport;
import com.linkedin.venice.controller.systemstore.SystemStoreRepairTask;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.ControllerResponse;
import com.linkedin.venice.controllerapi.MultiStoreResponse;
import com.linkedin.venice.controllerapi.NewStoreResponse;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.exceptions.ErrorType;
import com.linkedin.venice.exceptions.MetaSystemStoreDisabledException;
import com.linkedin.venice.integration.utils.ServiceFactory;
import com.linkedin.venice.integration.utils.VeniceControllerWrapper;
import com.linkedin.venice.integration.utils.VeniceMultiClusterWrapper;
import com.linkedin.venice.integration.utils.VeniceMultiRegionClusterCreateOptions;
import com.linkedin.venice.integration.utils.VeniceTwoLayerMultiRegionMultiClusterWrapper;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionStatus;
import com.linkedin.venice.system.store.MetaStoreDataType;
import com.linkedin.venice.systemstore.schemas.StoreMetaKey;
import com.linkedin.venice.systemstore.schemas.StoreMetaValue;
import com.linkedin.venice.utils.AvroRecordUtils;
import com.linkedin.venice.utils.SslUtils;
import com.linkedin.venice.utils.TestUtils;
import com.linkedin.venice.utils.TestWriteUtils;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.writer.VeniceWriter;
import com.linkedin.venice.writer.VeniceWriterOptions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.commons.cli.AlreadySelectedException;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class AdminToolE2ETest {
  private static final int TEST_TIMEOUT = 300_000; // empty push on push status store takes a long time to finish

  private static final int NUMBER_OF_CHILD_DATACENTERS = 2; // DO NOT CHANGE
  private static final int NUMBER_OF_CLUSTERS = 1;

  private String[] clusterNames;
  private List<VeniceMultiClusterWrapper> childDatacenters;

  private VeniceTwoLayerMultiRegionMultiClusterWrapper multiRegionMultiClusterWrapper;

  @BeforeClass
  public void setUp() {
    // Disable auto materialization here as we need to test the back-fill command.
    setUp(false);
  }

  void setUp(boolean autoMaterializeMetaStore) {
    Properties parentControllerProperties = new Properties();
    parentControllerProperties
        .setProperty(CONTROLLER_AUTO_MATERIALIZE_META_SYSTEM_STORE, Boolean.toString(autoMaterializeMetaStore));
    parentControllerProperties.setProperty(CONTROLLER_AUTO_MATERIALIZE_DAVINCI_PUSH_STATUS_SYSTEM_STORE, "false");

    VeniceMultiRegionClusterCreateOptions.Builder optionsBuilder =
        new VeniceMultiRegionClusterCreateOptions.Builder().numberOfRegions(NUMBER_OF_CHILD_DATACENTERS)
            .numberOfClusters(NUMBER_OF_CLUSTERS)
            .numberOfParentControllers(2)
            .numberOfChildControllers(2)
            .numberOfServers(2)
            .numberOfRouters(2)
            .replicationFactor(1)
            .forkServer(false)
            .parentControllerProperties(parentControllerProperties);
    multiRegionMultiClusterWrapper =
        ServiceFactory.getVeniceTwoLayerMultiRegionMultiClusterWrapper(optionsBuilder.build());
    childDatacenters = multiRegionMultiClusterWrapper.getChildRegions();
    clusterNames = multiRegionMultiClusterWrapper.getClusterNames();
  }

  @AfterClass(alwaysRun = true)
  public void cleanUp() {
    multiRegionMultiClusterWrapper.close();
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testMetaSystemStoreBackfill() throws Exception {
    runMetaSystemStoreScenario(false);
  }

  void runMetaSystemStoreScenario(boolean durableRecovery) throws Exception {
    String clusterName = clusterNames[0];
    String testStoreName = Utils.getUniqueString("test-store");

    String parentControllerUrls = multiRegionMultiClusterWrapper.getControllerConnectString();
    ControllerClient parentControllerClient =
        ControllerClient.constructClusterControllerClient(clusterName, parentControllerUrls);
    ControllerClient dc0Client = ControllerClient
        .constructClusterControllerClient(clusterName, childDatacenters.get(0).getControllerConnectString());
    ControllerClient dc1Client = ControllerClient
        .constructClusterControllerClient(clusterName, childDatacenters.get(1).getControllerConnectString());

    // store shouldn't exist
    TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, false, true, () -> {
      StoreResponse storeResponse = parentControllerClient.getStore(testStoreName);
      assertTrue(storeResponse.isError());
    });

    // Create a test store
    NewStoreResponse newStoreResponse = parentControllerClient
        .retryableRequest(5, c -> c.createNewStore(testStoreName, "test", "\"string\"", "\"string\""));
    assertFalse(newStoreResponse.isError(), "Test store creation failed - " + newStoreResponse.getError());
    String controlStoreName = Utils.getUniqueString("enabled-metadata-control");
    if (durableRecovery) {
      TestUtils
          .assertCommand(parentControllerClient.createNewStore(controlStoreName, "test", "\"string\"", "\"string\""));
    }

    if (!durableRecovery) {
      verifyMetaSystemStoreStatus(parentControllerClient, "parentController", testStoreName, false);
      verifyMetaSystemStoreStatus(dc0Client, "dc0ControllerClient", testStoreName, false);
      verifyMetaSystemStoreStatus(dc1Client, "dc1ControllerClient", testStoreName, false);
      AdminTool.main(
          new String[] { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName,
              "--backfill-system-stores", "--system-store-type", "meta_store" });
    }

    verifyMetaSystemStoreStatus(parentControllerClient, "parentController", testStoreName, true);
    verifyMetaSystemStoreStatus(dc0Client, "dc0ControllerClient", testStoreName, true);
    verifyMetaSystemStoreStatus(dc1Client, "dc1ControllerClient", testStoreName, true);

    verifyListStoreContainsMetaSystemStore(parentControllerClient, "parentController", testStoreName);
    verifyListStoreContainsMetaSystemStore(dc0Client, "dc0ControllerClient", testStoreName);
    verifyListStoreContainsMetaSystemStore(dc1Client, "dc1ControllerClient", testStoreName);
    if (durableRecovery) {
      AdminTool.main(
          new String[] { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName,
              "--backfill-system-stores", "--system-store-type", "davinci_push_status_store" });
      TestUtils.waitForNonDeterministicPushCompletion(
          Version.composeKafkaTopic(VeniceSystemStoreType.META_STORE.getSystemStoreName(testStoreName), 1),
          parentControllerClient,
          60,
          TimeUnit.SECONDS);
    }

    /* Test - disable meta store */

    // try some random update store operation, and it shouldn't disable meta store
    String[] adminToolArgs = { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName,
        "--store", testStoreName, "--update-store", "--bootstrap-to-online-timeout", "1", };
    AdminTool.main(adminToolArgs);

    verifyMetaSystemStoreStatus(parentControllerClient, "parentController", testStoreName, true);
    verifyMetaSystemStoreStatus(dc0Client, "dc0ControllerClient", testStoreName, true);
    verifyMetaSystemStoreStatus(dc1Client, "dc1ControllerClient", testStoreName, true);

    // replicate all configs shouldn't disable davinci push status store
    adminToolArgs = new String[] { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName,
        "--store", testStoreName, "--update-store", "--replicate-all-configs", "true" };
    AdminTool.main(adminToolArgs);

    verifyMetaSystemStoreStatus(parentControllerClient, "parentController", testStoreName, true);
    verifyMetaSystemStoreStatus(dc0Client, "dc0ControllerClient", testStoreName, true);
    verifyMetaSystemStoreStatus(dc1Client, "dc1ControllerClient", testStoreName, true);

    Optional<Version> replaySeed = Optional.empty();
    if (durableRecovery) {
      provePendingChildDisableFencesParentSourceAllocation(
          clusterName,
          testStoreName,
          parentControllerClient,
          dc0Client);
      replaySeed =
          Optional.of(proveParentMaterializationAndDisableOrderings(clusterName, testStoreName, dc0Client, dc1Client));
    }
    adminToolArgs = new String[] { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName,
        "--store", testStoreName, "--update-store", "--disable-meta-store", };
    AdminTool.main(adminToolArgs);

    verifyMetaSystemStoreStatus(parentControllerClient, "parentController", testStoreName, false);
    verifyMetaSystemStoreStatus(dc0Client, "dc0ControllerClient", testStoreName, false);
    verifyMetaSystemStoreStatus(dc1Client, "dc1ControllerClient", testStoreName, false);
    if (replaySeed.isPresent()) {
      exerciseDurableMetadataRetirement(
          clusterName,
          testStoreName,
          controlStoreName,
          parentControllerClient,
          dc0Client,
          dc1Client,
          replaySeed.get());
    }
  }

  private Version proveParentMaterializationAndDisableOrderings(
      String cluster,
      String store,
      ControllerClient firstClient,
      ControllerClient secondClient) throws Exception {
    VeniceParentHelixAdmin parent = spy(parentAdmin(cluster));
    VeniceHelixAdmin internal = spy(parent.getVeniceHelixAdmin());
    doReturn(internal).when(parent).getVeniceHelixAdmin();
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(store);
    Store staleSelection = parent.getStore(cluster, metaName).cloneStore();
    String sourceRegion = childDatacenters.get(0).getRegionName();
    String pushId = "materialization-wins-" + store;
    CountDownLatch creatingTopic = new CountDownLatch(1);
    CountDownLatch finishMaterialization = new CountDownLatch(1);
    CountDownLatch disableEnteredLock = new CountDownLatch(1);
    CountDownLatch staleSelected = new CountDownLatch(1);
    CountDownLatch runStaleSelection = new CountDownLatch(1);
    AtomicBoolean disablePublished = new AtomicBoolean();
    AtomicBoolean topicWrittenAfterDisable = new AtomicBoolean();
    doAnswer(invocation -> {
      Version version = invocation.getArgument(0);
      boolean selectedPush = version.getStoreName().equals(metaName) && version.getPushJobId().equals(pushId);
      if (selectedPush) {
        creatingTopic.countDown();
        assertTrue(finishMaterialization.await(120, TimeUnit.SECONDS));
      }

      Object result = invocation.callRealMethod();
      if (selectedPush && disablePublished.get()) {
        topicWrittenAfterDisable.set(true);
      }
      return result;
    }).when(internal).createBatchTopics(any(), any(), any(), anyInt(), any(), anyBoolean());
    doAnswer(invocation -> {
      AdminOperation operation = invocation.getArgument(2);
      if (operation.payloadUnion instanceof UpdateStore && ((UpdateStore) operation.payloadUnion).disableMetaStore) {
        disablePublished.set(true);
      }
      return invocation.callRealMethod();
    }).when(parent).sendAdminMessageAndWaitForConsumed(anyString(), anyString(), any());
    doAnswer(invocation -> {
      if (store.equals(invocation.getArgument(1))) {
        disableEnteredLock.countDown();
      }
      return invocation.callRealMethod();
    }).when(parent).acquireAdminMessageLock(anyString(), anyString());
    ExecutorService workers = Executors.newFixedThreadPool(3);
    try {
      Future<?> stale = workers.submit(() -> {
        staleSelected.countDown();
        assertTrue(runStaleSelection.await(120, TimeUnit.SECONDS));
        expectThrows(
            MetaSystemStoreDisabledException.class,
            () -> parent.addVersionAndTopicOnly(
                cluster,
                staleSelection.getName(),
                "stale-selected-push",
                staleSelection.getLargestUsedVersionNumber() + 1,
                1,
                1,
                Version.PushType.BATCH,
                false,
                false,
                null,
                Optional.of(sourceRegion),
                -1,
                -1,
                Optional.empty(),
                false,
                sourceRegion,
                -1,
                Version.DEFAULT_RT_VERSION_NUMBER,
                -1,
                false));
        return null;
      });
      assertTrue(staleSelected.await(30, TimeUnit.SECONDS));
      Future<Version> materialize = workers.submit(() -> {
        parent.acquireAdminMessageLock(cluster, metaName);
        try {
          Version version = parent.addVersionAndTopicOnly(
              cluster,
              metaName,
              pushId,
              staleSelection.getLargestUsedVersionNumber() + 1,
              parent.calculateNumberOfPartitions(cluster, metaName),
              parent.getReplicationFactor(cluster, metaName),
              Version.PushType.BATCH,
              false,
              false,
              null,
              Optional.of(sourceRegion),
              -1,
              -1,
              Optional.empty(),
              false,
              sourceRegion,
              -1,
              Version.DEFAULT_RT_VERSION_NUMBER,
              -1,
              false);
          parent.writeEndOfPush(cluster, metaName, version.getNumber(), true);
          return version;
        } finally {
          parent.releaseAdminMessageLock(cluster, metaName);
        }
      });
      assertTrue(creatingTopic.await(60, TimeUnit.SECONDS));
      Future<?> disable =
          workers.submit(() -> parent.updateStore(cluster, store, new UpdateStoreQueryParams().setDisableMetaStore()));
      assertTrue(disableEnteredLock.await(30, TimeUnit.SECONDS));
      finishMaterialization.countDown();
      Version allocated = materialize.get(120, TimeUnit.SECONDS);
      disable.get(120, TimeUnit.SECONDS);
      assertTrue(disablePublished.get());
      assertFalse(
          topicWrittenAfterDisable.get(),
          "the normalized parent lock must finish materialization before publishing disable");
      verifyMarker(firstClient, store, true);
      verifyMarker(secondClient, store, true);
      VeniceHelixAdmin source = childDatacenters.get(0).getLeaderController(cluster).getVeniceHelixAdmin();
      assertTrue(
          source.getTopicManager()
              .containsTopic(source.getPubSubTopicRepository().getTopic(allocated.kafkaTopicName())));
      cleanupMetadata(parent.getVeniceHelixAdmin(), cluster, store);
      for (VeniceMultiClusterWrapper child: childDatacenters) {
        cleanupMetadata(child.getLeaderController(cluster).getVeniceHelixAdmin(), cluster, store);
      }
      runStaleSelection.countDown();
      stale.get(30, TimeUnit.SECONDS);
      assertMetadataAbsent(cluster, store);
      assertEquals(parent.getStore(cluster, metaName).getLargestUsedVersionNumber(), allocated.getNumber());
      return allocated;
    } finally {
      finishMaterialization.countDown();
      runStaleSelection.countDown();
      workers.shutdownNow();
      assertTrue(workers.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  private void provePendingChildDisableFencesParentSourceAllocation(
      String cluster,
      String store,
      ControllerClient parentClient,
      ControllerClient childClient) throws Exception {
    VeniceMultiClusterWrapper child = childDatacenters.get(0);
    String region = child.getRegionName();
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(store);
    VeniceParentHelixAdmin parent = spy(parentAdmin(cluster));
    VeniceHelixAdmin internal = spy(parent.getVeniceHelixAdmin());
    doReturn(internal).when(parent).getVeniceHelixAdmin();
    ControllerClient observedChild = spy(childClient);
    java.util.Map<String, ControllerClient> clients = new java.util.HashMap<>(internal.getControllerClientMap(cluster));
    clients.put(region, observedChild);
    doReturn(clients).when(internal).getControllerClientMap(cluster);
    CountDownLatch checkedPending = new CountDownLatch(1);
    doAnswer(invocation -> {
      checkedPending.countDown();
      return invocation.callRealMethod();
    }).when(observedChild).getAdminTopicMetadataWithTimeout(any(), anyInt());
    for (VeniceControllerWrapper controller: child.getControllers().values()) {
      controller.getAdminConsumerServiceByCluster(cluster).stop();
    }
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      TestUtils.assertCommand(
          parentClient.updateStore(store, new UpdateStoreQueryParams().setDisableMetaStore().setRegionsFilter(region)));
      long disableId = parentClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId();
      assertFalse(childClient.getStore(store).getStore().isStoreMetaSystemStoreExplicitlyDisabled());
      int requestedVersion = parent.getStore(cluster, metaName).getLargestUsedVersionNumber() + 1;
      Future<?> materialize = worker.submit(
          () -> expectThrows(
              MetaSystemStoreDisabledException.class,
              () -> parent.addVersionAndTopicOnly(
                  cluster,
                  metaName,
                  "after-pending-disable",
                  requestedVersion,
                  1,
                  1,
                  Version.PushType.BATCH,
                  false,
                  false,
                  null,
                  Optional.of(region),
                  -1,
                  -1,
                  Optional.empty(),
                  false,
                  region,
                  -1,
                  Version.DEFAULT_RT_VERSION_NUMBER,
                  -1,
                  false)));
      assertTrue(checkedPending.await(30, TimeUnit.SECONDS));
      VeniceHelixAdmin local = child.getLeaderController(cluster).getVeniceHelixAdmin();
      assertFalse(
          local.getTopicManager()
              .containsTopic(
                  local.getPubSubTopicRepository().getTopic(Version.composeKafkaTopic(metaName, requestedVersion))));
      for (VeniceControllerWrapper controller: child.getControllers().values()) {
        controller.getAdminConsumerServiceByCluster(cluster).start();
      }
      materialize.get(60, TimeUnit.SECONDS);
      TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, () -> {
        verifyMarker(childClient, store, true);
        assertTrue(childClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId() >= disableId);
      });
      assertEquals(parent.getStore(cluster, metaName).getLargestUsedVersionNumber(), requestedVersion - 1);
      cleanupMetadata(local, cluster, store);
      updateMetaFlag(parentClient, cluster, store, "--enable-meta-store", region);
      verifyMarker(childClient, store, false);
    } finally {
      for (VeniceControllerWrapper controller: child.getControllers().values()) {
        if (!controller.getAdminConsumerServiceByCluster(cluster).isRunning()) {
          controller.getAdminConsumerServiceByCluster(cluster).start();
        }
      }
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  private void exerciseDurableMetadataRetirement(
      String cluster,
      String store,
      String control,
      ControllerClient parentClient,
      ControllerClient firstClient,
      ControllerClient secondClient,
      Version replaySeed) throws Exception {
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(store);
    String firstRegion = childDatacenters.get(0).getRegionName();
    VeniceParentHelixAdmin parent = parentAdmin(cluster);
    String parentRegion = parent.getVeniceHelixAdmin().getMultiClusterConfigs().getRegionName();
    verifyMarker(parentClient, store, true);
    verifyMarker(firstClient, store, true);
    verifyMarker(secondClient, store, true);
    long oldDisable = parentClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId();
    Version oldVersion = replaySeed.cloneVersion();
    int largestBeforeCleanup = parent.getStore(cluster, metaName).getLargestUsedVersionNumber();
    TestUtils.assertCommand(parentClient.updateStore(store, new UpdateStoreQueryParams().setReplicateAllConfigs(true)));
    cleanupMetadata(parent.getVeniceHelixAdmin(), cluster, store);
    for (VeniceMultiClusterWrapper child: childDatacenters) {
      cleanupMetadata(child.getLeaderController(cluster).getVeniceHelixAdmin(), cluster, store);
    }

    // Leave real metadata work in Kafka while this child's controllers are down. Restart from persisted intent,
    // consume both creation and validation as terminal skips, and require the next regular update to checkpoint.
    VeniceMultiClusterWrapper first = childDatacenters.get(0);
    for (VeniceControllerWrapper controller: first.getControllers().values()) {
      controller.stopForTest();
    }
    parent.sendAddVersionAdminMessage(
        cluster,
        metaName,
        oldVersion.getPushJobId(),
        oldVersion,
        oldVersion.getPartitionCount(),
        Version.PushType.BATCH,
        null,
        -1,
        Version.DEFAULT_RT_VERSION_NUMBER);
    AdminOperation validation = new AdminOperation();
    validation.operationType = AdminMessageType.META_SYSTEM_STORE_AUTO_CREATION_VALIDATION.getValue();
    MetaSystemStoreAutoCreationValidation payload = new MetaSystemStoreAutoCreationValidation();
    payload.clusterName = cluster;
    payload.storeName = store;
    validation.payloadUnion = payload;
    parent.sendAdminMessageAndWaitForConsumed(cluster, store, validation);
    TestUtils
        .assertCommand(parentClient.updateStore(store, new UpdateStoreQueryParams().setOwner("after-terminal-skip")));
    long afterSkip = parentClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId();
    for (VeniceControllerWrapper controller: first.getControllers().values()) {
      controller.restartForTest();
    }
    TestUtils.waitForNonDeterministicAssertion(60, TimeUnit.SECONDS, () -> {
      assertTrue(firstClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId() >= afterSkip);
      assertEquals(firstClient.getStore(store).getStore().getOwner(), "after-terminal-skip");
      verifyMarker(firstClient, store, true);
    });

    VeniceControllerWrapper oldParent = parentController(cluster);
    VeniceControllerWrapper stoppedChild = null;
    oldParent.stopForTest();
    try {
      parent = parentAdmin(cluster); // actual leadership failover reloads persisted regular-store intent
      // Keep membership fixed while counting completed rounds; rejoining the old parent may elect it again.
      verifyMarker(parentClient, store, true);
      MetadataRetirementTestSupport.runRepairRounds(parent, cluster, 3, () -> {
        assertMetadataAbsent(cluster, store);
        assertFalse(parentClient.getStore(control).getStore().isStoreMetaSystemStoreExplicitlyDisabled());
        assertTrue(secondClient.getStore(control).getStore().isStoreMetaSystemStoreEnabled());
        assertTrue(
            secondClient.getStore(VeniceSystemStoreType.DAVINCI_PUSH_STATUS_STORE.getSystemStoreName(store))
                .getStore()
                .getCurrentVersion() > 0);
      });

      String selected = parentRegion + "," + firstRegion;
      VeniceHelixAdmin firstAdmin = first.getLeaderController(cluster).getVeniceHelixAdmin();
      int firstHistory = firstAdmin.getStore(cluster, metaName).getLargestUsedVersionNumber();
      Version queuedVersion = replaySeed.cloneVersion();
      queuedVersion.setNumber(Math.max(largestBeforeCleanup, firstHistory) + 1);
      for (VeniceControllerWrapper controller: first.getControllers().values()) {
        controller.getAdminConsumerServiceByCluster(cluster).stop();
      }
      long enableId;
      try {
        // A fresh version number makes this a real mutation if consumed after the enable by mistake.
        parent.sendAddVersionAdminMessage(
            cluster,
            metaName,
            "queued-before-enable",
            queuedVersion,
            queuedVersion.getPartitionCount(),
            Version.PushType.BATCH,
            firstRegion,
            -1,
            Version.DEFAULT_RT_VERSION_NUMBER);
        long queuedId = parentClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId();
        updateMetaFlag(parentClient, cluster, store, "--enable-meta-store", selected);
        enableId = parentClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId();
        assertTrue(enableId > queuedId);
        assertTrue(firstClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId() < queuedId);
        verifyMarker(parentClient, store, false);
        assertMetadataAbsent(firstAdmin, cluster, store);
      } finally {
        for (VeniceControllerWrapper controller: first.getControllers().values()) {
          controller.getAdminConsumerServiceByCluster(cluster).start();
        }
      }
      verifyMarker(firstClient, store, false);
      TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, () -> {
        assertTrue(firstClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId() >= enableId);
        assertEquals(firstAdmin.getStore(cluster, metaName).getLargestUsedVersionNumber(), firstHistory);
        MetadataRetirementTestSupport.assertMetadataNotMaterialized(firstAdmin, cluster, store);
      });
      MetadataRetirementTestSupport.assertMetadataNotMaterialized(parent.getVeniceHelixAdmin(), cluster, store);
      VeniceMultiClusterWrapper second = childDatacenters.get(1);
      VeniceHelixAdmin secondAdmin = second.getLeaderController(cluster).getVeniceHelixAdmin();
      MetadataRetirementTestSupport.runRepairRounds(parent, cluster, 1, () -> {
        assertMetadataAbsent(secondAdmin, cluster, store);
      });
      int recovered = assertRepairedMetadataOnline(firstClient, store, largestBeforeCleanup);
      assertReadableMetadata(first, cluster, store, "after-terminal-skip");

      updateMetaFlag(parentClient, cluster, store, "--enable-meta-store", selected);
      assertEquals(firstClient.getStore(metaName).getStore().getCurrentVersion(), recovered);
      assertEquals(parentClient.getStore(metaName).getStore().getLargestUsedVersionNumber(), recovered);

      updateMetaFlag(parentClient, cluster, store, "--enable-meta-store", null);
      verifyMarker(secondClient, store, false);
      MetadataRetirementTestSupport.assertMetadataNotMaterialized(secondAdmin, cluster, store);
      MetadataRetirementTestSupport.runRepairRounds(parent, cluster, 1, () -> {
        verifyMarker(firstClient, store, false);
        verifyMarker(secondClient, store, false);
      });
      int globalVersion = assertRepairedMetadataOnline(secondClient, store, recovered);
      assertReadableMetadata(second, cluster, store, "after-terminal-skip");
      replayControl(parentAdmin(cluster), cluster, store, oldDisable, true);
      TestUtils
          .assertCommand(parentClient.updateStore(store, new UpdateStoreQueryParams().setOwner("after-old-disable")));
      verifyMarker(firstClient, store, false);
      verifyMarker(secondClient, store, false);

      // Child-only and parent-only disable are local intent, not parent roll-ups of the other regions.
      updateMetaFlag(parentClient, cluster, store, "--disable-meta-store", firstRegion);
      verifyMarker(firstClient, store, true);
      verifyMarker(parentClient, store, false);
      verifyMarker(secondClient, store, false);
      updateMetaFlag(parentClient, cluster, store, "--disable-meta-store", parentRegion);
      verifyMarker(parentClient, store, true);
      assertEquals(secondClient.getStore(metaName).getStore().getCurrentVersion(), globalVersion);
      assertEquals(
          parentClient.queryJobStatus(Version.composeKafkaTopic(metaName, globalVersion)).getStatus(),
          com.linkedin.venice.pushmonitor.ExecutionStatus.COMPLETED.toString());
      updateMetaFlag(parentClient, cluster, store, "--enable-meta-store", parentRegion);
      verifyMarker(parentClient, store, false);
      verifyMarker(firstClient, store, true);
      updateMetaFlag(parentClient, cluster, store, "--enable-meta-store", firstRegion);
      verifyMarker(firstClient, store, false);
      assertEquals(secondClient.getStore(metaName).getStore().getCurrentVersion(), globalVersion);

      long oldRecovery = parentClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId();
      updateMetaFlag(parentClient, cluster, store, "--disable-meta-store", null);
      verifyMarker(firstClient, store, true);
      verifyMarker(secondClient, store, true);
      cleanupMetadata(parentAdmin(cluster).getVeniceHelixAdmin(), cluster, store);
      for (VeniceMultiClusterWrapper child: childDatacenters) {
        cleanupMetadata(child.getLeaderController(cluster).getVeniceHelixAdmin(), cluster, store);
      }
      stoppedChild = first.getLeaderController(cluster);
      stoppedChild.stopForTest();
      first.getLeaderController(cluster); // actual failover before replaying an older opposite control
      // This embedded wrapper configures only one bootstrap URL per child region. Restore the stopped member
      // after proving failover so the following healthy repair rounds retain a live discovery endpoint.
      stoppedChild.restartForTest();
      replayControl(parentAdmin(cluster), cluster, store, oldRecovery, false);
      TestUtils
          .assertCommand(parentClient.updateStore(store, new UpdateStoreQueryParams().setOwner("after-old-recovery")));
      long finalCheckpoint = parentClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId();
      TestUtils.waitForNonDeterministicAssertion(60, TimeUnit.SECONDS, () -> {
        assertTrue(firstClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId() >= finalCheckpoint);
        assertTrue(secondClient.getAdminTopicMetadata(Optional.of(store)).getExecutionId() >= finalCheckpoint);
      });
      MetadataRetirementTestSupport
          .runRepairRounds(parentAdmin(cluster), cluster, 3, () -> assertMetadataAbsent(cluster, store));
    } finally {
      if (stoppedChild != null && !stoppedChild.isRunning()) {
        stoppedChild.restartForTest();
      }
      if (!oldParent.isRunning()) {
        oldParent.restartForTest();
      }
    }
  }

  private void updateMetaFlag(ControllerClient client, String cluster, String store, String flag, String regions)
      throws Exception {
    List<String> args = new ArrayList<>(
        Arrays.asList(
            "--url",
            client.getLeaderControllerUrl(),
            "--cluster",
            cluster,
            "--store",
            store,
            "--update-store",
            flag));
    if (regions != null) {
      args.addAll(Arrays.asList("--regions-filter", regions));
    }
    AdminTool.main(args.toArray(new String[0]));
  }

  private void verifyMarker(ControllerClient client, String store, boolean disabled) {
    TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, () -> {
      StoreResponse response = client.getStore(store);
      assertFalse(response.isError(), response.getError());
      assertEquals(response.getStore().isStoreMetaSystemStoreExplicitlyDisabled(), disabled);
      if (disabled) {
        assertFalse(response.getStore().isStoreMetaSystemStoreEnabled());
        assertFalse(response.getStore().isStoreMetadataSystemStoreEnabled());
      }
    });
  }

  private VeniceControllerWrapper parentController(String cluster) {
    return multiRegionMultiClusterWrapper.getLeaderParentControllerWithRetries(cluster);
  }

  private VeniceParentHelixAdmin parentAdmin(String cluster) {
    return (VeniceParentHelixAdmin) parentController(cluster).getVeniceAdmin();
  }

  private void cleanupMetadata(VeniceHelixAdmin admin, String cluster, String store) {
    MetadataRetirementTestSupport.cleanupMetadata(admin, cluster, store);
  }

  private void assertMetadataAbsent(String cluster, String store) {
    assertMetadataAbsent(parentAdmin(cluster).getVeniceHelixAdmin(), cluster, store);
    for (VeniceMultiClusterWrapper child: childDatacenters) {
      assertMetadataAbsent(child.getLeaderController(cluster).getVeniceHelixAdmin(), cluster, store);
    }
  }

  private void assertMetadataAbsent(VeniceHelixAdmin admin, String cluster, String store) {
    MetadataRetirementTestSupport.assertMetadataAbsent(admin, cluster, store);
  }

  private int assertRepairedMetadataOnline(ControllerClient client, String store, int previousVersion) {
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(store);
    StoreResponse response = client.getStore(metaName);
    assertFalse(response.isError(), response.getError());
    StoreInfo metadata = response.getStore();
    int version = metadata.getCurrentVersion();
    assertTrue(version > previousVersion, "Repair must advance the metadata version");
    Version current = metadata.getVersions().stream().filter(v -> v.getNumber() == version).findFirst().get();
    assertEquals(current.getStatus(), VersionStatus.ONLINE);
    assertTrue(current.getPushJobId().startsWith(SystemStoreRepairTask.SYSTEM_STORE_REPAIR_JOB_PREFIX));
    assertFalse(client.getKafkaTopicConfigs(Version.composeKafkaTopic(metaName, version)).isError());
    assertFalse(client.getKafkaTopicConfigs(Utils.getRealTimeTopicName(metadata)).isError());
    return version;
  }

  private void assertReadableMetadata(VeniceMultiClusterWrapper child, String cluster, String store, String owner) {
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(store);
    StoreMetaKey key = MetaStoreDataType.STORE_PROPERTIES
        .getStoreMetaKey(Map.of(KEY_STRING_CLUSTER_NAME, cluster, KEY_STRING_STORE_NAME, store));
    try (AvroSpecificStoreClient<StoreMetaKey, StoreMetaValue> client = ClientFactory.getAndStartSpecificAvroClient(
        ClientConfig.defaultSpecificClientConfig(metaName, StoreMetaValue.class)
            .setVeniceURL(child.getClusters().get(cluster).getRandomRouterURL())
            .setSslFactory(SslUtils.getVeniceLocalSslFactory()))) {
      TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, true, true, () -> {
        StoreMetaValue value = client.get(key).get(5, TimeUnit.SECONDS);
        assertNotNull(value);
        assertNotNull(value.storeProperties);
        assertEquals(value.storeProperties.owner.toString(), owner);
        assertTrue(value.storeProperties.storeMetaSystemStoreEnabled);
        assertFalse(value.storeProperties.storeMetaSystemStoreExplicitlyDisabled);
      });
    }
  }

  private void replayControl(
      VeniceParentHelixAdmin parent,
      String cluster,
      String store,
      long executionId,
      boolean disable) throws Exception {
    UpdateStore payload = AvroRecordUtils.prefillAvroRecordWithDefaultValue(new UpdateStore());
    payload.clusterName = cluster;
    payload.storeName = store;
    payload.owner = "stale-control";
    payload.disableMetaStore = disable;
    payload.replicateAllConfigs = false;
    payload.updatedConfigsList = Collections.singletonList(DISABLE_META_STORE);
    AdminOperation operation = new AdminOperation();
    operation.operationType = AdminMessageType.UPDATE_STORE.getValue();
    operation.executionId = executionId;
    operation.payloadUnion = payload;
    int schema = AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION;
    try (VeniceWriter<byte[], byte[], byte[]> writer = parent.getVeniceWriterFactory()
        .createVeniceWriter(
            new VeniceWriterOptions.Builder(AdminTopicUtils.getTopicNameFromClusterName(cluster)).setPartitionCount(1)
                .build())) {
      writer.put(new byte[0], new AdminOperationSerializer().serialize(operation, schema), schema).get();
      writer.flush();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testPushStatusStoreBackfill() throws Exception {
    String clusterName = clusterNames[0];
    String testStoreName = Utils.getUniqueString("test-store");

    String parentControllerUrls = multiRegionMultiClusterWrapper.getControllerConnectString();
    ControllerClient parentControllerClient =
        ControllerClient.constructClusterControllerClient(clusterName, parentControllerUrls);
    ControllerClient dc0Client = ControllerClient
        .constructClusterControllerClient(clusterName, childDatacenters.get(0).getControllerConnectString());
    ControllerClient dc1Client = ControllerClient
        .constructClusterControllerClient(clusterName, childDatacenters.get(1).getControllerConnectString());

    // store shouldn't exist
    TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, false, true, () -> {
      StoreResponse storeResponse = parentControllerClient.getStore(testStoreName);
      assertTrue(storeResponse.isError());
    });

    // Create a test store
    NewStoreResponse newStoreResponse = parentControllerClient
        .retryableRequest(5, c -> c.createNewStore(testStoreName, "test", "\"string\"", "\"string\""));
    assertFalse(newStoreResponse.isError(), "Test store creation failed - " + newStoreResponse.getError());

    verifyPushStatusStoreStatus(parentControllerClient, "parentController", testStoreName, false);
    verifyPushStatusStoreStatus(dc0Client, "dc0ControllerClient", testStoreName, false);
    verifyPushStatusStoreStatus(dc1Client, "dc1ControllerClient", testStoreName, false);

    String[] adminToolArgs = { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName,
        "--store", testStoreName, "--backfill-system-stores", "--system-store-type", "davinci_push_status_store" };
    AdminTool.main(adminToolArgs);

    verifyPushStatusStoreStatus(parentControllerClient, "parentController", testStoreName, true);
    verifyPushStatusStoreStatus(dc0Client, "dc0ControllerClient", testStoreName, true);
    verifyPushStatusStoreStatus(dc1Client, "dc1ControllerClient", testStoreName, true);

    verifyListStoreContainsPushStatusStore(parentControllerClient, "parentController", testStoreName);
    verifyListStoreContainsPushStatusStore(dc0Client, "dc0ControllerClient", testStoreName);
    verifyListStoreContainsPushStatusStore(dc1Client, "dc1ControllerClient", testStoreName);

    /* Test - disable push status store */

    // try some random update store operation, and it shouldn't disable davinci push status store
    adminToolArgs = new String[] { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName,
        "--store", testStoreName, "--update-store", "--bootstrap-to-online-timeout", "1", };
    AdminTool.main(adminToolArgs);

    verifyPushStatusStoreStatus(parentControllerClient, "parentController", testStoreName, true);
    verifyPushStatusStoreStatus(dc0Client, "dc0ControllerClient", testStoreName, true);
    verifyPushStatusStoreStatus(dc1Client, "dc1ControllerClient", testStoreName, true);

    // replicate all configs shouldn't disable davinci push status store
    adminToolArgs = new String[] { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName,
        "--store", testStoreName, "--update-store", "--replicate-all-configs", "true" };
    AdminTool.main(adminToolArgs);

    verifyPushStatusStoreStatus(parentControllerClient, "parentController", testStoreName, true);
    verifyPushStatusStoreStatus(dc0Client, "dc0ControllerClient", testStoreName, true);
    verifyPushStatusStoreStatus(dc1Client, "dc1ControllerClient", testStoreName, true);

    adminToolArgs = new String[] { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName,
        "--store", testStoreName, "--update-store", "--disable-davinci-push-status-store", };
    AdminTool.main(adminToolArgs);

    verifyPushStatusStoreStatus(parentControllerClient, "parentController", testStoreName, false);
    verifyPushStatusStoreStatus(dc0Client, "dc0ControllerClient", testStoreName, false);
    verifyPushStatusStoreStatus(dc1Client, "dc1ControllerClient", testStoreName, false);
  }

  private void verifyMetaSystemStoreStatus(
      ControllerClient controllerClient,
      String clientName,
      String testStoreName,
      boolean isEnabled) {
    TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, false, true, () -> {
      StoreResponse storeResponse = controllerClient.getStore(testStoreName);
      assertFalse(storeResponse.isError());
      assertEquals(
          storeResponse.getStore().isStoreMetaSystemStoreEnabled(),
          isEnabled,
          "Meta store is not " + (isEnabled ? "enabled" : "disabled") + ". Controller: " + clientName);
    });
  }

  private void verifyPushStatusStoreStatus(
      ControllerClient controllerClient,
      String clientName,
      String testStoreName,
      boolean isEnabled) {
    TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, false, true, () -> {
      StoreResponse storeResponse = controllerClient.getStore(testStoreName);
      assertFalse(storeResponse.isError());
      assertEquals(
          storeResponse.getStore().isDaVinciPushStatusStoreEnabled(),
          isEnabled,
          "Push status store is not " + (isEnabled ? "enabled" : "disabled") + ". Controller: " + clientName);
    });
  }

  private void verifyListStoreContainsMetaSystemStore(
      ControllerClient controllerClient,
      String clientName,
      String testStoreName) {
    String metaStoreName = VeniceSystemStoreType.META_STORE.getSystemStoreName(testStoreName);
    MultiStoreResponse multiStoreResponse = controllerClient.queryStoreList();
    assertFalse(multiStoreResponse.isError());
    Set<String> allStores = new HashSet<>(Arrays.asList(multiStoreResponse.getStores()));
    assertTrue(
        allStores.contains(metaStoreName),
        metaStoreName + " is not present in list store response with " + clientName);
  }

  private void verifyListStoreContainsPushStatusStore(
      ControllerClient controllerClient,
      String clientName,
      String testStoreName) {
    String pushStatusStoreName = VeniceSystemStoreType.DAVINCI_PUSH_STATUS_STORE.getSystemStoreName(testStoreName);
    MultiStoreResponse multiStoreResponse = controllerClient.queryStoreList();
    assertFalse(multiStoreResponse.isError());
    Set<String> allStores = new HashSet<>(Arrays.asList(multiStoreResponse.getStores()));
    assertTrue(
        allStores.contains(pushStatusStoreName),
        pushStatusStoreName + " is not present in list store response with " + clientName);
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testUpdateStoreMigrationStatus() throws Exception {
    String storeName = Utils.getUniqueString("testUpdateStoreMigrationStatus");
    List<VeniceControllerWrapper> parentControllers = multiRegionMultiClusterWrapper.getParentControllers();
    String clusterName = clusterNames[0];
    String parentControllerURLs =
        parentControllers.stream().map(VeniceControllerWrapper::getControllerUrl).collect(Collectors.joining(","));

    try (ControllerClient parentControllerClient = new ControllerClient(clusterName, parentControllerURLs)) {
      TestUtils.assertCommand(
          parentControllerClient
              .retryableRequest(5, c -> c.createNewStore(storeName, "test", "\"string\"", "\"string\"")));

      // Ensure store migration status is false
      validateStoreMigrationStatus(parentControllerClient, storeName, false, "parentController");
      validateStoreMigrationStatusAcrossChildRegions(storeName, clusterName, false);

      // Update store migration status to true
      String[] adminToolArgs = new String[] { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster",
          clusterName, "--store", storeName, "--update-store", "--enable-store-migration", "true" };
      AdminTool.main(adminToolArgs);
      validateStoreMigrationStatus(parentControllerClient, storeName, true, "parentController");
      validateStoreMigrationStatusAcrossChildRegions(storeName, clusterName, true);

      // Set back status to false and validate
      adminToolArgs = new String[] { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName,
          "--store", storeName, "--update-store", "--enable-store-migration", "false" };
      AdminTool.main(adminToolArgs);
      validateStoreMigrationStatus(parentControllerClient, storeName, false, "parentController");
      validateStoreMigrationStatusAcrossChildRegions(storeName, clusterName, false);
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testCleanExecutionIds() throws Exception {
    String storeName1 = Utils.getUniqueString("testCleanExecutionIds-1");
    String storeName2 = Utils.getUniqueString("testCleanExecutionIds-2");
    List<VeniceControllerWrapper> parentControllers = multiRegionMultiClusterWrapper.getParentControllers();
    String clusterName = clusterNames[0];
    String parentControllerURLs =
        parentControllers.stream().map(VeniceControllerWrapper::getControllerUrl).collect(Collectors.joining(","));
    ControllerClient parentControllerClient = new ControllerClient(clusterName, parentControllerURLs);
    ControllerClient childControllerClient = ControllerClient
        .constructClusterControllerClient(clusterName, childDatacenters.get(0).getControllerConnectString());

    createStore(parentControllerClient, childControllerClient, storeName1);
    createStore(parentControllerClient, childControllerClient, storeName2);

    String[] adminToolArgs = new String[] { "--url", childControllerClient.getLeaderControllerUrl(), "--cluster",
        clusterName, "--clean-execution-ids" };

    AdminTool.main(adminToolArgs);

    UpdateStoreQueryParams updateStoreParams = new UpdateStoreQueryParams();
    updateStoreParams.setEnableReads(false).setEnableWrites(false);
    TestWriteUtils.updateStore(storeName1, parentControllerClient, updateStoreParams);
    parentControllerClient.deleteStore(storeName1);
    ControllerResponse deleteStoreResponse = parentControllerClient.retryableRequest(5, c -> c.deleteStore(storeName1));
    Assert.assertFalse(
        deleteStoreResponse.isError(),
        "The DeleteStoreResponse returned an error: " + deleteStoreResponse.getError());

    TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, () -> {
      StoreResponse getStoreResponse = childControllerClient.getStore(storeName1);
      assertEquals(getStoreResponse.getErrorType(), ErrorType.STORE_NOT_FOUND);
    });

    AdminTool.main(adminToolArgs);
  }

  @Test(timeOut = TEST_TIMEOUT, dataProvider = "skipAdminMessageOptions")
  public void testSkipAdminMessage(String[] extraArgs, boolean expectFailure) throws Exception {
    String storeName1 = Utils.getUniqueString("testSkipAdminMessage");
    List<VeniceControllerWrapper> parentControllers = multiRegionMultiClusterWrapper.getParentControllers();
    String clusterName = clusterNames[0];
    String parentControllerURLs =
        parentControllers.stream().map(VeniceControllerWrapper::getControllerUrl).collect(Collectors.joining(","));
    ControllerClient parentControllerClient = new ControllerClient(clusterName, parentControllerURLs);
    ControllerClient childControllerClient = ControllerClient
        .constructClusterControllerClient(clusterName, childDatacenters.get(0).getControllerConnectString());

    createStore(parentControllerClient, childControllerClient, storeName1);

    // Build full args: base + data-driven extras
    List<String> args = new ArrayList<>();
    args.add("--url");
    args.add(childControllerClient.getLeaderControllerUrl());
    args.add("--cluster");
    args.add(clusterName);
    args.add("--skip-admin-message");
    args.addAll(Arrays.asList(extraArgs));
    String[] adminToolArgs = args.toArray(new String[0]);

    if (expectFailure) {
      try {
        AdminTool.main(adminToolArgs);
        fail("Expected failure for args: " + java.util.Arrays.toString(adminToolArgs));
      } catch (RuntimeException e) {
        // expected
      }
    } else {
      AdminTool.main(adminToolArgs);
    }
  }

  @Test(timeOut = TEST_TIMEOUT, dataProvider = "dumpAdminMessageOptions")
  public void testDumpAdminMessage(String[] extraArgs, Class<? extends Exception> expectedException) throws Exception {
    String clusterName = clusterNames[0];
    List<VeniceControllerWrapper> parentControllers = multiRegionMultiClusterWrapper.getParentControllers();
    String parentControllerURLs =
        parentControllers.stream().map(VeniceControllerWrapper::getControllerUrl).collect(Collectors.joining(","));

    try (ControllerClient parentControllerClient = new ControllerClient(clusterName, parentControllerURLs)) {
      List<String> args = new ArrayList<>();
      args.add("--url");
      args.add(parentControllerClient.getLeaderControllerUrl());
      args.add("--cluster");
      args.add(clusterName);
      args.add("--kafka-bootstrap-servers");
      args.add(multiRegionMultiClusterWrapper.getControllerConnectString());
      args.add("--message_count");
      args.add("10");
      args.add("--dump-admin-messages");
      args.addAll(Arrays.asList(extraArgs));
      String[] adminToolArgs = args.toArray(new String[0]);

      if (expectedException != null) {
        Exception thrownException = expectThrows(expectedException, () -> AdminTool.main(adminToolArgs));
        assertEquals(
            thrownException.getClass(),
            expectedException,
            "Expected " + expectedException.getSimpleName() + " but got " + thrownException.getClass().getSimpleName()
                + " for args: " + Arrays.toString(adminToolArgs) + ". Exception: " + thrownException.getMessage());
      } else {
        try {
          AdminTool.main(adminToolArgs);
        } catch (Exception e) {
          fail("Unexpected failure for args: " + Arrays.toString(adminToolArgs) + ". Exception: " + e.getMessage(), e);
        }
      }
    }
  }

  private void createStore(
      ControllerClient parentControllerClient,
      ControllerClient childControllerClient,
      String storeName) {
    TestUtils.assertCommand(
        parentControllerClient
            .retryableRequest(5, c -> c.createNewStore(storeName, "test", "\"string\"", "\"string\"")));

    TestUtils.assertCommand(
        parentControllerClient
            .retryableRequest(5, c -> c.emptyPush(storeName, Utils.getUniqueString("empty-push-1"), 1L)));

    TestUtils.waitForNonDeterministicCompletion(
        100,
        TimeUnit.SECONDS,
        () -> childControllerClient.getStore(storeName).getStore().getCurrentVersion() > 0);

  }

  private void validateStoreMigrationStatusAcrossChildRegions(
      String storeName,
      String clusterName,
      boolean expectedStatus) {
    for (VeniceMultiClusterWrapper childRegion: childDatacenters) {
      try (ControllerClient childControllerClient =
          new ControllerClient(clusterName, childRegion.getControllerConnectString())) {
        validateStoreMigrationStatus(childControllerClient, storeName, expectedStatus, childRegion.getRegionName());
      }
    }
  }

  private void validateStoreMigrationStatus(
      ControllerClient controllerClient,
      String storeName,
      boolean expectedStatus,
      String region) {
    TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, () -> {
      StoreResponse storeResponse = controllerClient.getStore(storeName);
      StoreInfo storeInfo = Objects.requireNonNull(storeResponse.getStore(), "Store not found in " + region);
      if (expectedStatus) {
        assertTrue(storeInfo.isMigrating(), "Store::isMigrating should be true in " + region);
      } else {
        assertFalse(storeInfo.isMigrating(), "Store::isMigrating should be false in " + region);
      }
    });
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testUpdateStoreWithEtlActiveFabrics() throws Exception {
    String clusterName = clusterNames[0];
    String testStoreName = Utils.getUniqueString("test-store-etl-fabrics");

    String parentControllerUrls = multiRegionMultiClusterWrapper.getControllerConnectString();
    ControllerClient parentControllerClient =
        ControllerClient.constructClusterControllerClient(clusterName, parentControllerUrls);

    // Create a test store
    NewStoreResponse newStoreResponse = parentControllerClient
        .retryableRequest(5, c -> c.createNewStore(testStoreName, "test", "\"string\"", "\"string\""));
    assertFalse(newStoreResponse.isError(), "Test store creation failed - " + newStoreResponse.getError());

    // Invoke update-store via the CLI with --etl-active-fabrics — exercises the full path:
    // CLI parse → ControllerClient → POST /update_store → parent admin → admin Kafka topic →
    // every child controller → ZK persistence → meta system store.
    String[] adminToolArgs =
        { "--url", parentControllerClient.getLeaderControllerUrl(), "--cluster", clusterName, "--store", testStoreName,
            "--update-store", "--etled-proxy-user-account", "test-user", "--regular-version-etl-enabled", "true",
            "--venice-etl-strategy", "EXTERNAL_WITH_VENICE_TRIGGER", "--etl-active-fabrics", "dc-0,dc-1" };
    AdminTool.main(adminToolArgs);

    // Verify the field was persisted on the parent and propagates to both child datacenters.
    List<ControllerClient> clients = new ArrayList<>();
    clients.add(parentControllerClient);
    for (int i = 0; i < childDatacenters.size(); i++) {
      clients.add(
          ControllerClient
              .constructClusterControllerClient(clusterName, childDatacenters.get(i).getControllerConnectString()));
    }
    for (ControllerClient client: clients) {
      TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, () -> {
        StoreResponse storeResponse = client.getStore(testStoreName);
        assertFalse(storeResponse.isError(), "getStore failed: " + storeResponse.getError());
        List<String> fabrics = storeResponse.getStore().getEtlStoreConfig().getEtlActiveFabrics();
        assertEquals(fabrics, Arrays.asList("dc-0", "dc-1"));
      });
    }
  }

  @DataProvider(name = "skipAdminMessageOptions")
  public Object[][] skipAdminOptions() {
    return new Object[][] {
        // 1) execution-id only -> should pass
        { new String[] { "--execution-id", "10" }, false },
        // 2) position only -> should pass
        { new String[] { "--position", "0:0twI" }, false },
        // 3) neither provided -> should fail
        { new String[] {}, true },
        // 4) both provided -> should fail
        { new String[] { "--position", "0:0twI", "--execution-id", "10" }, true } };
  }

  @DataProvider(name = "dumpAdminMessageOptions")
  public Object[][] dumpAdminOptions() {
    return new Object[][] { { new String[] { "--starting_offset", "3" }, null },
        { new String[] { "--starting_position", "0:0twI" }, null },
        { new String[] { "--starting_offset", "earliest" }, null },
        { new String[] { "--starting_offset", "LATEST" }, null },
        // No starting offset/position -> defaults to EARLIEST, should succeed
        { new String[] {}, null }, { new String[] { "--starting_offset", "10", "--starting_position", "0:0o1e" },
            AlreadySelectedException.class } };
  }
}
