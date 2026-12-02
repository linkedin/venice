package com.linkedin.venice.controller.kafka;

import static com.linkedin.venice.ConfigKeys.CONTROLLER_AUTO_MATERIALIZE_DAVINCI_PUSH_STATUS_SYSTEM_STORE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_AUTO_MATERIALIZE_META_SYSTEM_STORE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PER_VERSION_ZNODE_ENABLED;
import static com.linkedin.venice.ConfigKeys.TOPIC_CLEANUP_SLEEP_INTERVAL_BETWEEN_TOPIC_LIST_FETCH_MS;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.venice.controller.HelixVeniceClusterResources;
import com.linkedin.venice.controller.VeniceHelixAdmin;
import com.linkedin.venice.controller.stats.TopicCleanupServiceStats;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.MultiStoreInfoResponse;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.exceptions.ErrorType;
import com.linkedin.venice.integration.utils.ServiceFactory;
import com.linkedin.venice.integration.utils.VeniceClusterCreateOptions;
import com.linkedin.venice.integration.utils.VeniceClusterWrapper;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.StoreConfig;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionImpl;
import com.linkedin.venice.pubsub.PubSubTopicRepository;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.utils.DataProviderUtils;
import com.linkedin.venice.utils.TestUtils;
import com.linkedin.venice.utils.Utils;
import io.tehuti.metrics.MetricsRepository;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.Test;


public class TopicCleanupServiceIntegrationTest {
  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class, timeOut = 180_000)
  public void testOrphanRealTimeTopicIsMarkedBeforeCleanupDeletion(boolean splitVersionMetadata) {
    Properties controllerProperties = new Properties();
    controllerProperties.setProperty(CONTROLLER_AUTO_MATERIALIZE_META_SYSTEM_STORE, "false");
    controllerProperties.setProperty(CONTROLLER_AUTO_MATERIALIZE_DAVINCI_PUSH_STATUS_SYSTEM_STORE, "false");
    controllerProperties.setProperty(CONTROLLER_PER_VERSION_ZNODE_ENABLED, Boolean.toString(splitVersionMetadata));
    // Drive cleanup synchronously below rather than racing the controller's background cleanup thread.
    controllerProperties.setProperty(
        TOPIC_CLEANUP_SLEEP_INTERVAL_BETWEEN_TOPIC_LIST_FETCH_MS,
        Long.toString(TimeUnit.DAYS.toMillis(1)));
    VeniceClusterCreateOptions options = new VeniceClusterCreateOptions.Builder().numberOfControllers(1)
        .numberOfServers(0)
        .numberOfRouters(0)
        .replicationFactor(1)
        .extraProperties(controllerProperties)
        .build();

    try (VeniceClusterWrapper cluster = ServiceFactory.getVeniceCluster(options)) {
      VeniceHelixAdmin childAdmin = cluster.getLeaderVeniceController().getVeniceHelixAdmin();
      String clusterName = cluster.getClusterName();
      String storeName = Utils.getUniqueString("orphan-rt-retention");
      childAdmin.createStore(clusterName, storeName, "test-owner", "\"string\"", "\"string\"");
      childAdmin.updateStore(
          clusterName,
          storeName,
          new UpdateStoreQueryParams().setHybridRewindSeconds(1)
              .setHybridOffsetLagThreshold(0)
              .setRealTimeTopicName(Utils.composeRealTimeTopic(storeName)));
      HelixVeniceClusterResources resources = childAdmin.getHelixVeniceClusterResources(clusterName);
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertTrue(childAdmin.getStoreConfigRepo().getStoreConfig(storeName).isPresent()));

      PubSubTopicRepository topics = cluster.getPubSubTopicRepository();
      PubSubTopic realTimeTopic = topics.getTopic(Utils.composeRealTimeTopic(storeName));
      TopicManager topicManager = childAdmin.getTopicManager();
      topicManager.createTopic(realTimeTopic, 1, 1, false);
      long ordinaryRetentionMs = topicManager.getTopicRetention(realTimeTopic);
      assertFalse(childAdmin.isTopicTruncatedBasedOnRetention(realTimeTopic.getName(), ordinaryRetentionMs));

      TopicCleanupService cleanup = new TopicCleanupService(
          childAdmin,
          childAdmin.getMultiClusterConfigs(),
          topics,
          new TopicCleanupServiceStats(new MetricsRepository()),
          cluster.getPubSubBrokerWrapper().getPubSubClientsFactory());
      OrphanTopicMarkerService marker =
          new OrphanTopicMarkerService(childAdmin, childAdmin.getMultiClusterConfigs(), cleanup);
      // A graveyard record must not override live metadata or StoreConfig protection.
      Store deletedStore = resources.getStoreMetadataRepository().getStore(storeName).cloneStore();
      childAdmin.getStoreGraveyard().putStoreIntoGraveyard(clusterName, deletedStore);
      resources.getStoreConfigAccessor().deleteConfig(storeName);
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertFalse(childAdmin.getStoreConfigRepo().getStoreConfig(storeName).isPresent()));
      marker.markOrphanRealTimeTopics(topicManager);
      assertEquals(
          topicManager.getTopicRetention(realTimeTopic),
          ordinaryRetentionMs,
          "Store metadata alone must protect a normal-retention RT");

      resources.getStoreConfigAccessor().createConfig(storeName, clusterName);
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertTrue(childAdmin.getStoreConfigRepo().getStoreConfig(storeName).isPresent()));
      // Bypass normal deletion so the RT retains its ordinary retention throughout the metadata transitions.
      resources.getStoreMetadataRepository().deleteStore(storeName);
      marker.markOrphanRealTimeTopics(topicManager);
      assertEquals(
          topicManager.getTopicRetention(realTimeTopic),
          ordinaryRetentionMs,
          "StoreConfig alone must protect a normal-retention RT");

      resources.getStoreConfigAccessor().deleteConfig(storeName);
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertFalse(childAdmin.getStoreConfigRepo().getStoreConfig(storeName).isPresent()));

      String customOwner = "Stores";
      childAdmin.createStore(clusterName, customOwner, "test-owner", "\"string\"", "\"string\"");
      childAdmin.updateStore(
          clusterName,
          customOwner,
          new UpdateStoreQueryParams().setHybridRewindSeconds(1)
              .setHybridOffsetLagThreshold(0)
              .setRealTimeTopicName(realTimeTopic.getName()));
      Store customStore = resources.getStoreMetadataRepository().getStore(customOwner);
      Version hybridVersion = new VersionImpl(customOwner, 1, "custom-rt-push");
      hybridVersion.setHybridStoreConfig(customStore.getHybridStoreConfig().clone());
      customStore.addVersion(hybridVersion);
      customStore.setHybridStoreConfig(null);
      resources.getStoreMetadataRepository().updateStore(customStore);
      assertEquals(
          childAdmin.getZkClient().exists("/" + clusterName + "/Stores/" + customOwner + "/versions/1"),
          splitVersionMetadata);
      try (ControllerClient client =
          new ControllerClient(clusterName, cluster.getLeaderVeniceController().getControllerUrl())) {
        assertEquals(client.discoverClusterWithTimeout(storeName, 5_000).getErrorType(), ErrorType.STORE_NOT_FOUND);
        MultiStoreInfoResponse inventory = client.getClusterStoresWithTimeout(clusterName, 5_000);
        assertFalse(inventory.isError(), inventory.getError());
        assertTrue(
            inventory.getStoreInfoList()
                .stream()
                .anyMatch(
                    info -> info.getName().equals(customOwner) && info.getVersions()
                        .stream()
                        .anyMatch(
                            version -> version.getHybridStoreConfig() != null && realTimeTopic.getName()
                                .equals(version.getHybridStoreConfig().getRealTimeTopicName()))));
      }
      marker.markOrphanRealTimeTopics(topicManager);
      assertEquals(
          topicManager.getTopicRetention(realTimeTopic),
          ordinaryRetentionMs,
          "A remaining hybrid version must protect its custom RT even after the store becomes batch-only");
      StoreConfig customOwnerConfig = childAdmin.getZkClient().readData("/storeConfigs/" + customOwner, true);
      assertEquals(
          customOwnerConfig.getCluster(),
          clusterName,
          "Metadata scans must not corrupt StoreConfig serializers");
      resources.getStoreMetadataRepository().deleteStore(customOwner);
      resources.getStoreConfigAccessor().deleteConfig(customOwner);

      marker.markOrphanRealTimeTopics(topicManager);
      assertTrue(
          topicManager.containsTopic(realTimeTopic),
          "Orphan detection must mark retention without deleting the RT");
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertEquals(
              topicManager.getTopicRetention(realTimeTopic),
              childAdmin.getMultiClusterConfigs().getDeprecatedRealTimeTopicRetentionMs()));

      resources.getStoreConfigAccessor().createConfig(storeName, clusterName);
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertTrue(childAdmin.getStoreConfigRepo().getStoreConfig(storeName).isPresent()));
      cleanup.cleanupVeniceTopics(topicManager);
      assertTrue(topicManager.containsTopic(realTimeTopic), "Restored StoreConfig must protect a marked RT");
      resources.getStoreMetadataRepository().addStore(deletedStore);
      cleanup.cleanupVeniceTopics(topicManager);
      assertTrue(topicManager.containsTopic(realTimeTopic), "Restored hybrid metadata must protect a marked RT");
      resources.getStoreMetadataRepository().deleteStore(storeName);
      resources.getStoreConfigAccessor().deleteConfig(storeName);
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertFalse(childAdmin.getStoreConfigRepo().getStoreConfig(storeName).isPresent()));
      childAdmin.getStoreGraveyard().removeStoreFromGraveyard(clusterName, storeName);
      cleanup.cleanupVeniceTopics(topicManager);
      assertFalse(
          topicManager.containsTopic(realTimeTopic),
          "A later scan must delete a marked orphan RT even if the graveyard was removed");
    }
  }
}
