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
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.integration.utils.ServiceFactory;
import com.linkedin.venice.integration.utils.VeniceClusterCreateOptions;
import com.linkedin.venice.integration.utils.VeniceClusterWrapper;
import com.linkedin.venice.meta.Store;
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
      // A graveyard record must not override live metadata or StoreConfig protection.
      childAdmin.getStoreGraveyard()
          .putStoreIntoGraveyard(clusterName, resources.getStoreMetadataRepository().getStore(storeName));
      resources.getStoreConfigAccessor().deleteConfig(storeName);
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertFalse(childAdmin.getStoreConfigRepo().getStoreConfig(storeName).isPresent()));
      cleanup.cleanupVeniceTopics(topicManager);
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
      cleanup.cleanupVeniceTopics(topicManager);
      assertEquals(
          topicManager.getTopicRetention(realTimeTopic),
          ordinaryRetentionMs,
          "StoreConfig alone must protect a normal-retention RT");

      resources.getStoreConfigAccessor().deleteConfig(storeName);
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertFalse(childAdmin.getStoreConfigRepo().getStoreConfig(storeName).isPresent()));

      String customOwner = Utils.getUniqueString("custom-rt-owner");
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
      cleanup.cleanupVeniceTopics(topicManager);
      assertEquals(
          topicManager.getTopicRetention(realTimeTopic),
          ordinaryRetentionMs,
          "A remaining hybrid version must protect its custom RT even after the store becomes batch-only");
      resources.getStoreMetadataRepository().deleteStore(customOwner);
      resources.getStoreConfigAccessor().deleteConfig(customOwner);

      cleanup.cleanupVeniceTopics(topicManager);
      assertTrue(
          topicManager.containsTopic(realTimeTopic),
          "Orphan detection must mark retention without deleting the RT");
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertEquals(
              topicManager.getTopicRetention(realTimeTopic),
              childAdmin.getMultiClusterConfigs().getDeprecatedRealTimeTopicRetentionMs()));
      cleanup.cleanupVeniceTopics(topicManager);
      assertFalse(topicManager.containsTopic(realTimeTopic), "A later cleanup scan must delete the marked orphan RT");
    }
  }
}
