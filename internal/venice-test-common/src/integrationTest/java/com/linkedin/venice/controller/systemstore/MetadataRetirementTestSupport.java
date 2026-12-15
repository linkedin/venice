package com.linkedin.venice.controller.systemstore;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.controller.VeniceHelixAdmin;
import com.linkedin.venice.controller.VeniceParentHelixAdmin;
import com.linkedin.venice.controller.stats.SystemStoreHealthCheckStats;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.utils.TestUtils;
import io.tehuti.metrics.MetricsRepository;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;


/** Runs completed real repair rounds without waiting hours for newly created integration-test stores to age. */
public final class MetadataRetirementTestSupport {
  private MetadataRetirementTestSupport() {
  }

  /** Separate, embedded-test-only operator cleanup, after disable is verified in this region. */
  public static void cleanupMetadata(VeniceHelixAdmin admin, String cluster, String store) {
    assertTrue(admin.getStore(cluster, store).isStoreMetaSystemStoreExplicitlyDisabled());
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(store);
    int retainedHistory = admin.getStore(cluster, metaName).getLargestUsedVersionNumber();
    if (!admin.isParent()) {
      admin.getMetaStoreWriter().removeMetaStoreWriter(metaName);
    }
    admin.deleteAllVersionsInStore(cluster, metaName);
    for (PubSubTopic topic: admin.getTopicManager().listTopics()) {
      if (topic.getName().startsWith(metaName + "_")) {
        admin.getTopicManager().ensureTopicIsDeletedAndBlockWithRetry(topic);
      }
    }
    TestUtils.waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, () -> {
      assertMetadataAbsent(admin, cluster, store);
      assertEquals(admin.getStore(cluster, metaName).getLargestUsedVersionNumber(), retainedHistory);
    });
  }

  public static void assertMetadataAbsent(VeniceHelixAdmin admin, String cluster, String store) {
    assertTrue(admin.getStore(cluster, store).isStoreMetaSystemStoreExplicitlyDisabled());
    assertMetadataNotMaterialized(admin, cluster, store);
  }

  public static void assertMetadataNotMaterialized(VeniceHelixAdmin admin, String cluster, String store) {
    assertFalse(admin.getStore(cluster, store).isStoreMetaSystemStoreEnabled());
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(store);
    Store metadata = admin.getStore(cluster, metaName);
    assertTrue(metadata == null || metadata.getVersions().isEmpty());
    assertTrue(
        admin.getTopicManager().listTopics().stream().noneMatch(topic -> topic.getName().startsWith(metaName + "_")));
    assertTrue(
        admin.getHelixVeniceClusterResources(cluster)
            .getHelixManager()
            .getClusterManagmentTool()
            .getResourcesInCluster(cluster)
            .stream()
            .noneMatch(resource -> resource.startsWith(metaName + "_")));
  }

  public static void runRepairRounds(
      VeniceParentHelixAdmin parent,
      String cluster,
      int rounds,
      Runnable verifyResources) {
    AtomicBoolean running = new AtomicBoolean(true);
    AtomicInteger completed = new AtomicInteger();
    MetricsRepository metrics = new MetricsRepository();
    try {
      SystemStoreHealthCheckStats stats = new SystemStoreHealthCheckStats(metrics, cluster);
      HeartbeatBasedSystemStoreHealthChecker checker = new HeartbeatBasedSystemStoreHealthChecker(parent, 5, running) {
        @Override
        int getHeartbeatCheckIntervalInSeconds() {
          return 1;
        }
      };
      SystemStoreRepairTask task =
          new SystemStoreRepairTask(parent, Collections.singletonMap(cluster, stats), 7, -1, running, checker) {
            @Override
            boolean isStoreNewlyCreated(long timestamp) {
              return false;
            }

            @Override
            int getRepairJobCheckIntervalInSeconds() {
              return 1;
            }

            @Override
            int getRepairJobCheckTimeoutInSeconds() {
              return 60;
            }

            @Override
            void repairBadSystemStore(String clusterName, Set<String> unhealthy) {
              super.repairBadSystemStore(clusterName, unhealthy);
              completed.incrementAndGet();
            }
          };
      for (int round = 1; round <= rounds; round++) {
        assertTrue(parent.isLeaderControllerFor(cluster));
        task.run();
        assertEquals(completed.get(), round, "the round must finish repair, not return through run's error handler");
        assertEquals(stats.getBadMetaSystemStoreCounter().get(), 0L);
        assertEquals(stats.getNotRepairableSystemStoreCounter().get(), 0L);
        assertEquals(stats.getSystemStoreHealthCheckErrorCounter().get(), 0L);
        verifyResources.run();
      }
    } finally {
      metrics.close();
    }
  }
}
