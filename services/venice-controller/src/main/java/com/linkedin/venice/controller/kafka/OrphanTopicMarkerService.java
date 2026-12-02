package com.linkedin.venice.controller.kafka;

import com.linkedin.venice.controller.Admin;
import com.linkedin.venice.controller.VeniceControllerMultiClusterConfig;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.service.AbstractVeniceService;
import com.linkedin.venice.utils.DaemonThreadFactory;
import com.linkedin.venice.utils.ExceptionUtils;
import com.linkedin.venice.utils.LogContext;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * Marks orphan real-time topics with the deprecated real-time topic retention so that {@link TopicCleanupService}
 * deletes them once they pass its deletion checks. A real-time topic is an orphan when no StoreConfig exists for its
 * store and {@link Admin#isRTTopicDeletionPermittedByAllControllers} confirms that no region still owns or references it.
 *
 * This service only lowers retention; it never deletes topics. It runs on the leader controller of the controller
 * cluster and scans the same PubSub clusters as {@link TopicCleanupService}. Disabling it stops new marks, while topics
 * that are already marked remain eligible for deletion.
 */
public class OrphanTopicMarkerService extends AbstractVeniceService {
  private static final Logger LOGGER = LogManager.getLogger(OrphanTopicMarkerService.class);

  private final Admin admin;
  private final VeniceControllerMultiClusterConfig multiClusterConfigs;
  private final TopicCleanupService topicCleanupService;
  private final ScheduledExecutorService executor;
  private final Map<String, LinkedHashSet<PubSubTopic>> orphanTopicsToCheck = new HashMap<>();

  public OrphanTopicMarkerService(
      Admin admin,
      VeniceControllerMultiClusterConfig multiClusterConfigs,
      TopicCleanupService topicCleanupService) {
    this.admin = admin;
    this.multiClusterConfigs = multiClusterConfigs;
    this.topicCleanupService = topicCleanupService;
    this.executor = Executors.newSingleThreadScheduledExecutor(
        new DaemonThreadFactory("OrphanTopicMarkerService", multiClusterConfigs.getLogContext()));
  }

  @Override
  public boolean startInner() {
    long intervalMs = multiClusterConfigs.getOrphanTopicMarkerIntervalMs();
    executor.scheduleWithFixedDelay(this::runOnce, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    return true;
  }

  @Override
  public void stopInner() throws InterruptedException {
    executor.shutdownNow();
    executor.awaitTermination(30, TimeUnit.SECONDS);
  }

  private void runOnce() {
    LogContext.setLogContext(multiClusterConfigs.getLogContext());
    try {
      markOrphanRealTimeTopics();
    } catch (RuntimeException e) {
      if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
        LOGGER.info("Orphan real-time topic marking was interrupted");
        return;
      }
      LOGGER.error("Failed to mark orphan real-time topics", e);
    }
  }

  void markOrphanRealTimeTopics() {
    if (!admin.isLeaderControllerOfControllerCluster()) {
      return;
    }
    for (TopicManager topicManager: topicCleanupService.getTopicManagersForCleanup()) {
      try {
        markOrphanRealTimeTopics(topicManager);
      } catch (RuntimeException e) {
        if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
          throw e;
        }
        LOGGER.error(
            "Failed to mark orphan real-time topics in pubsub cluster {}",
            topicManager.getPubSubClusterAddress(),
            e);
      }
    }
  }

  void markOrphanRealTimeTopics(TopicManager topicManager) {
    String pubSubClusterAddress = topicManager.getPubSubClusterAddress();
    Set<PubSubTopic> candidates = topicManager.getAllTopicRetentions()
        .entrySet()
        .stream()
        .filter(
            entry -> entry.getKey().isRealTime() && !admin.isAdminTopic(entry.getKey().getName())
                && !admin.isTopicTruncatedBasedOnRetention(entry.getKey().getName(), entry.getValue()))
        .map(Map.Entry::getKey)
        .filter(topic -> !admin.getStoreConfigRepo().getStoreConfig(topic.getStoreName()).isPresent())
        .collect(Collectors.toSet());
    Set<PubSubTopic> selected = TopicCleanupService.selectOrphanTopicsToCheck(
        orphanTopicsToCheck.computeIfAbsent(pubSubClusterAddress, ignored -> new LinkedHashSet<>()),
        candidates,
        multiClusterConfigs.getTopicCleanupMaxOrphanRTTopicsPerCycle());
    long deprecatedRetentionMs = multiClusterConfigs.getDeprecatedRealTimeTopicRetentionMs();
    for (PubSubTopic topic: selected) {
      try {
        if (admin.isRTTopicDeletionPermittedByAllControllers(Optional.empty(), topic.getName())) {
          topicManager.updateTopicRetention(topic, deprecatedRetentionMs);
          LOGGER.info(
              "Marked orphan real-time topic: {} in pubsub cluster: {} with retention: {} ms after all-controller safety checks",
              topic.getName(),
              pubSubClusterAddress,
              deprecatedRetentionMs);
        }
      } catch (RuntimeException e) {
        if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
          throw e;
        }
        LOGGER.error(
            "Failed to check or mark orphan real-time topic {} in pubsub cluster {}",
            topic.getName(),
            pubSubClusterAddress,
            e);
      }
    }
  }
}
