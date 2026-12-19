package com.linkedin.venice.controller.kafka;

import static com.linkedin.venice.ConfigKeys.CONTROLLER_AUTO_MATERIALIZE_DAVINCI_PUSH_STATUS_SYSTEM_STORE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_AUTO_MATERIALIZE_META_SYSTEM_STORE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ORPHAN_TOPIC_MARKER_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ORPHAN_TOPIC_MARKER_INTERVAL_MS;
import static com.linkedin.venice.ConfigKeys.TOPIC_CLEANUP_SLEEP_INTERVAL_BETWEEN_TOPIC_LIST_FETCH_MS;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.venice.controller.VeniceHelixAdmin;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.integration.utils.ServiceFactory;
import com.linkedin.venice.integration.utils.VeniceClusterCreateOptions;
import com.linkedin.venice.integration.utils.VeniceClusterWrapper;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.pubsub.PubSubTopicRepository;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.utils.TestUtils;
import com.linkedin.venice.utils.Utils;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.Test;


public class OrphanRealTimeTopicCleanupIntegrationTest {
  /**
   * Runs the controller's own background services end to end. The two RT topics differ only in graveyard ownership,
   * which only {@link OrphanTopicMarkerService} checks, so the owned one is deleted and the unowned one survives
   * unmarked.
   */
  @Test(timeOut = 180_000)
  public void testTopicCleanupDeletesOrphanRealTimeTopicMarkedByMarker() {
    Properties controllerProperties = new Properties();
    controllerProperties.setProperty(CONTROLLER_AUTO_MATERIALIZE_META_SYSTEM_STORE, "false");
    controllerProperties.setProperty(CONTROLLER_AUTO_MATERIALIZE_DAVINCI_PUSH_STATUS_SYSTEM_STORE, "false");
    controllerProperties.setProperty(CONTROLLER_ORPHAN_TOPIC_MARKER_ENABLED, "true");
    controllerProperties.setProperty(CONTROLLER_ORPHAN_TOPIC_MARKER_INTERVAL_MS, "1000");
    controllerProperties.setProperty(TOPIC_CLEANUP_SLEEP_INTERVAL_BETWEEN_TOPIC_LIST_FETCH_MS, "1000");
    VeniceClusterCreateOptions options = new VeniceClusterCreateOptions.Builder().numberOfControllers(1)
        .numberOfServers(0)
        .numberOfRouters(0)
        .replicationFactor(1)
        .extraProperties(controllerProperties)
        .build();

    try (VeniceClusterWrapper cluster = ServiceFactory.getVeniceCluster(options)) {
      VeniceHelixAdmin admin = cluster.getLeaderVeniceController().getVeniceHelixAdmin();
      String clusterName = cluster.getClusterName();
      String storeName = Utils.getUniqueString("orphan-rt");
      admin.createStore(clusterName, storeName, "test-owner", "\"string\"", "\"string\"");
      admin.updateStore(
          clusterName,
          storeName,
          new UpdateStoreQueryParams().setEnableReads(false).setEnableWrites(false));
      admin.deleteStore(clusterName, storeName, false, Store.IGNORE_VERSION, false);
      assertNotNull(admin.getStoreGraveyard().getStoreFromGraveyard(clusterName, storeName, null));
      TestUtils.waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertFalse(admin.getStoreConfigRepo().getStoreConfig(storeName).isPresent()));

      PubSubTopicRepository topics = cluster.getPubSubTopicRepository();
      TopicManager topicManager = admin.getTopicManager();
      PubSubTopic unownedTopic = topics.getTopic(Utils.composeRealTimeTopic(Utils.getUniqueString("no-graveyard")));
      topicManager.createTopic(unownedTopic, 1, 1, false);
      long ordinaryRetentionMs = topicManager.getTopicRetention(unownedTopic);
      assertFalse(admin.isTopicTruncatedBasedOnRetention(unownedTopic.getName(), ordinaryRetentionMs));

      // The state a partial store deletion leaves behind: the store is gone but its RT keeps ordinary retention.
      PubSubTopic orphanTopic = topics.getTopic(Utils.composeRealTimeTopic(storeName));
      topicManager.createTopic(orphanTopic, 1, 1, false);
      TestUtils.waitForNonDeterministicAssertion(
          90,
          TimeUnit.SECONDS,
          () -> assertFalse(topicManager.containsTopic(orphanTopic), "Marked orphan RT must be deleted"));
      assertTrue(topicManager.containsTopic(unownedTopic), "An RT without graveyard ownership must not be deleted");
      assertEquals(
          topicManager.getTopicRetention(unownedTopic),
          ordinaryRetentionMs,
          "An RT without graveyard ownership must not be marked");
    }
  }
}
