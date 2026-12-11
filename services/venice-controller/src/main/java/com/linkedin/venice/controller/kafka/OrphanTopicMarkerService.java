package com.linkedin.venice.controller.kafka;

import com.linkedin.venice.controller.Admin;
import com.linkedin.venice.controller.VeniceControllerMultiClusterConfig;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.service.AbstractVeniceService;
import com.linkedin.venice.utils.DaemonThreadFactory;
import com.linkedin.venice.utils.ExceptionUtils;
import com.linkedin.venice.utils.LogContext;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * Marks orphan real-time topics in this region with the deprecated real-time topic retention so that
 * {@link TopicCleanupService} deletes them on a later pass. A candidate is a real-time topic with normal retention
 * whose store has no StoreConfig; {@link Admin#isOrphanRealTimeTopic(String)} decides whether a candidate is marked.
 *
 * This service only lowers retention; it never deletes topics. It runs in child controllers, acts only on the leader
 * controller of the controller cluster, and scans only this region's PubSub cluster. Disabling it stops new marks,
 * while topics that are already marked remain eligible for deletion.
 */
public class OrphanTopicMarkerService extends AbstractVeniceService {
  private static final Logger LOGGER = LogManager.getLogger(OrphanTopicMarkerService.class);

  private final Admin admin;
  private final VeniceControllerMultiClusterConfig multiClusterConfigs;
  private final ScheduledExecutorService executor;
  private final LinkedHashSet<PubSubTopic> orphanTopicsToCheck = new LinkedHashSet<>();

  public OrphanTopicMarkerService(Admin admin, VeniceControllerMultiClusterConfig multiClusterConfigs) {
    this.admin = admin;
    this.multiClusterConfigs = multiClusterConfigs;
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
    TopicManager topicManager = admin.getTopicManager();
    String pubSubClusterAddress = topicManager.getPubSubClusterAddress();
    Set<PubSubTopic> candidates = new HashSet<>();
    for (Map.Entry<PubSubTopic, Long> entry: topicManager.getAllTopicRetentions().entrySet()) {
      PubSubTopic topic = entry.getKey();
      try {
        if (topic.isRealTime() && !admin.isTopicTruncatedBasedOnRetention(topic.getName(), entry.getValue())
            && !admin.getStoreConfigRepo().getStoreConfig(topic.getStoreName()).isPresent()) {
          candidates.add(topic);
        }
      } catch (RuntimeException e) {
        logTopicFailure(topic, pubSubClusterAddress, e);
      }
    }
    long deprecatedRetentionMs = multiClusterConfigs.getDeprecatedRealTimeTopicRetentionMs();
    Set<PubSubTopic> selected = selectOrphanTopicsToCheck(
        orphanTopicsToCheck,
        candidates,
        multiClusterConfigs.getTopicCleanupMaxOrphanRTTopicsPerCycle());
    for (PubSubTopic topic: selected) {
      try {
        if (admin.isOrphanRealTimeTopic(topic.getName())) {
          topicManager.updateTopicRetention(topic, deprecatedRetentionMs);
          LOGGER.info(
              "Marked orphan real-time topic: {} in pubsub cluster: {} with retention: {} ms",
              topic.getName(),
              pubSubClusterAddress,
              deprecatedRetentionMs);
        }
      } catch (RuntimeException e) {
        logTopicFailure(topic, pubSubClusterAddress, e);
      }
    }
  }

  private static void logTopicFailure(PubSubTopic topic, String pubSubClusterAddress, RuntimeException e) {
    if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
      throw e;
    }
    LOGGER.error(
        "Failed to check or mark orphan real-time topic {} in pubsub cluster {}",
        topic.getName(),
        pubSubClusterAddress,
        e);
  }

  /**
   * Selects up to {@code limit} candidates and moves them behind the unselected ones in {@code pending}, so every
   * candidate is eventually checked even when more than {@code limit} exist.
   */
  static Set<PubSubTopic> selectOrphanTopicsToCheck(
      LinkedHashSet<PubSubTopic> pending,
      Set<PubSubTopic> candidates,
      int limit) {
    pending.retainAll(candidates);
    pending.addAll(candidates);
    Set<PubSubTopic> selected = new LinkedHashSet<>();
    Iterator<PubSubTopic> iterator = pending.iterator();
    while (selected.size() < limit && iterator.hasNext()) {
      selected.add(iterator.next());
      iterator.remove();
    }
    pending.addAll(selected);
    return selected;
  }
}
