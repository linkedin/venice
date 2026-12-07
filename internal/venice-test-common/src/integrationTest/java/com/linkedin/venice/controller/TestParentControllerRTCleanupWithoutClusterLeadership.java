package com.linkedin.venice.controller;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.ControllerResponse;
import com.linkedin.venice.controllerapi.NewStoreResponse;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.controllerapi.VersionCreationResponse;
import com.linkedin.venice.helix.HelixReadOnlyStoreConfigRepository;
import com.linkedin.venice.integration.utils.ServiceFactory;
import com.linkedin.venice.integration.utils.VeniceControllerWrapper;
import com.linkedin.venice.integration.utils.VeniceMultiRegionClusterCreateOptions;
import com.linkedin.venice.integration.utils.VeniceTwoLayerMultiRegionMultiClusterWrapper;
import com.linkedin.venice.meta.StoreConfig;
import com.linkedin.venice.pubsub.PubSubTopicRepository;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.utils.TestUtils;
import com.linkedin.venice.utils.Utils;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;


/**
 * The parent {@link com.linkedin.venice.controller.kafka.TopicCleanupService} runs on the leader of the controller
 * cluster, which is not necessarily the Helix leader of every Venice cluster. This test moves the store cluster's
 * leadership away from the controller-cluster leader and verifies that the parent RT is still deleted after store
 * deletion, and that the StoreConfig deletion tombstone outlives the RT.
 */
public class TestParentControllerRTCleanupWithoutClusterLeadership {
  private static final int TEST_TIMEOUT = 300_000; // ms

  private final PubSubTopicRepository pubSubTopicRepository = new PubSubTopicRepository();
  private VeniceTwoLayerMultiRegionMultiClusterWrapper multiRegionMultiClusterWrapper;
  private String clusterName;

  @BeforeClass
  public void setUp() {
    VeniceMultiRegionClusterCreateOptions.Builder optionsBuilder =
        new VeniceMultiRegionClusterCreateOptions.Builder().numberOfRegions(1)
            .numberOfClusters(1)
            .numberOfParentControllers(2)
            .numberOfChildControllers(1)
            .numberOfServers(1)
            .numberOfRouters(1)
            .replicationFactor(1)
            .forkServer(false);
    multiRegionMultiClusterWrapper =
        ServiceFactory.getVeniceTwoLayerMultiRegionMultiClusterWrapper(optionsBuilder.build());
    clusterName = multiRegionMultiClusterWrapper.getClusterNames()[0];
  }

  @AfterClass(alwaysRun = true)
  public void cleanUp() {
    Utils.closeQuietlyWithErrorLogged(multiRegionMultiClusterWrapper);
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testRTDeletedByCleanupLeaderThatDoesNotLeadStoreCluster() {
    VeniceControllerWrapper cleanupLeader = moveClusterLeadershipAwayFromControllerClusterLeader();
    TopicManager parentTopicManager = cleanupLeader.getVeniceAdmin().getTopicManager();
    HelixReadOnlyStoreConfigRepository storeConfigRepo = cleanupLeader.getVeniceAdmin().getStoreConfigRepo();
    String storeName = Utils.getUniqueString("testRTCleanupWithoutClusterLeadership");

    try (
        ControllerClient parentControllerClient =
            new ControllerClient(clusterName, multiRegionMultiClusterWrapper.getControllerConnectString());
        ControllerClient childControllerClient = new ControllerClient(
            clusterName,
            multiRegionMultiClusterWrapper.getChildRegions().get(0).getControllerConnectString())) {
      NewStoreResponse newStoreResponse =
          parentControllerClient.retryableRequest(5, c -> c.createNewStore(storeName, "", "\"string\"", "\"string\""));
      assertFalse(newStoreResponse.isError(), "Store creation failed: " + newStoreResponse.getError());
      ControllerResponse updateResponse = parentControllerClient.updateStore(
          storeName,
          new UpdateStoreQueryParams().setHybridOffsetLagThreshold(1).setHybridRewindSeconds(60));
      assertFalse(updateResponse.isError(), "Hybrid store update failed: " + updateResponse.getError());
      VersionCreationResponse pushResponse =
          parentControllerClient.emptyPush(storeName, Utils.getUniqueString("empty-push"), 1L);
      assertFalse(pushResponse.isError(), "Empty push failed: " + pushResponse.getError());
      TestUtils.waitForNonDeterministicAssertion(60, TimeUnit.SECONDS, false, true, () -> {
        StoreResponse storeResponse = childControllerClient.getStore(storeName);
        assertFalse(storeResponse.isError(), storeResponse.getError());
        assertEquals(storeResponse.getStore().getCurrentVersion(), pushResponse.getVersion());
      });

      PubSubTopic rt = pubSubTopicRepository
          .getTopic(Utils.getRealTimeTopicName(parentControllerClient.getStore(storeName).getStore()));
      // Parent controllers no longer create RTs, so simulate a legacy parent RT that the parent cleanup must delete.
      parentTopicManager.createTopic(rt, 1, 1, true);
      TestUtils.waitForNonDeterministicAssertion(
          60,
          TimeUnit.SECONDS,
          false,
          true,
          () -> assertTrue(parentTopicManager.containsTopic(rt), "Parent RT should exist before store deletion"));

      CompletableFuture<ControllerResponse> deletion =
          CompletableFuture.supplyAsync(() -> parentControllerClient.disableAndDeleteStore(storeName));
      // Read StoreConfig before the RT: StoreConfig is removed only after the RT is gone, so an absent StoreConfig
      // followed by a present RT means the cleanup tombstone was dropped while the RT lingered.
      AtomicBoolean configRemovedBeforeRT = new AtomicBoolean(false);
      TestUtils.waitForNonDeterministicAssertion(TEST_TIMEOUT / 2, TimeUnit.MILLISECONDS, false, true, () -> {
        Optional<StoreConfig> storeConfig = storeConfigRepo.getStoreConfig(storeName);
        boolean rtExists = parentTopicManager.containsTopic(rt);
        if (rtExists && !storeConfig.isPresent()) {
          configRemovedBeforeRT.set(true);
        }
        assertTrue(deletion.isDone(), "Store deletion should finish");
        assertFalse(rtExists, "Parent RT should be deleted by the controller-cluster leader");
        assertFalse(storeConfig.isPresent(), "StoreConfig should be removed after the RT is deleted");
      });

      ControllerResponse deletionResponse = deletion.join();
      assertFalse(deletionResponse.isError(), "Store deletion failed: " + deletionResponse.getError());
      assertFalse(configRemovedBeforeRT.get(), "StoreConfig was removed while the RT existed");
      assertTrue(cleanupLeader.isLeaderControllerOfControllerCluster());
      assertFalse(cleanupLeader.isLeaderController(clusterName));
    }
  }

  /**
   * Stops the store cluster on the controller-cluster leader if needed, so that Helix places the store cluster's
   * leadership on the other parent controller while topic cleanup stays on the controller-cluster leader.
   */
  private VeniceControllerWrapper moveClusterLeadershipAwayFromControllerClusterLeader() {
    List<VeniceControllerWrapper> parentControllers = multiRegionMultiClusterWrapper.getParentControllers();
    VeniceControllerWrapper[] cleanupLeader = new VeniceControllerWrapper[1];
    TestUtils.waitForNonDeterministicAssertion(60, TimeUnit.SECONDS, () -> {
      cleanupLeader[0] = parentControllers.stream()
          .filter(VeniceControllerWrapper::isLeaderControllerOfControllerCluster)
          .findFirst()
          .orElse(null);
      assertNotNull(cleanupLeader[0], "Controller cluster should have a leader");
    });
    if (cleanupLeader[0].isLeaderController(clusterName)) {
      cleanupLeader[0].getVeniceAdmin().stop(clusterName);
    }
    TestUtils.waitForNonDeterministicAssertion(60, TimeUnit.SECONDS, () -> {
      assertTrue(cleanupLeader[0].isLeaderControllerOfControllerCluster());
      assertFalse(cleanupLeader[0].isLeaderController(clusterName));
      assertTrue(
          parentControllers.stream().anyMatch(c -> c != cleanupLeader[0] && c.isLeaderController(clusterName)),
          "Another parent controller should lead " + clusterName);
    });
    return cleanupLeader[0];
  }
}
