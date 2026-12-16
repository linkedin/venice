package com.linkedin.venice.controller.kafka;

import com.linkedin.venice.controller.Admin;
import com.linkedin.venice.controller.VeniceControllerMultiClusterConfig;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.service.AbstractVeniceService;
import com.linkedin.venice.utils.DaemonThreadFactory;
import com.linkedin.venice.utils.ExceptionUtils;
import com.linkedin.venice.utils.LogContext;
import com.linkedin.venice.utils.RedundantExceptionFilter;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * Marks orphan real-time topics with the deprecated real-time topic retention so that
 * {@link TopicCleanupService} deletes them on a later pass. A candidate is a real-time topic with normal retention
 * whose store has no StoreConfig; {@link Admin#isOrphanRealTimeTopic(String)} decides whether a candidate is marked.
 *
 * This service only lowers retention; it never deletes topics. It starts a scan after observing controller-cluster
 * leadership on two consecutive polls. A child controller or a parent without configured fabrics scans its default
 * cluster. A parent with configured fabrics scans only those with available topic managers and skips the pass if
 * none are available. Child and parent controllers are enabled separately. Disabling it stops new marks, while
 * topics that are already marked remain eligible for deletion.
 */
public class OrphanTopicMarkerService extends AbstractVeniceService {
  private static final Logger LOGGER = LogManager.getLogger(OrphanTopicMarkerService.class);
  private static final RedundantExceptionFilter REDUNDANT_LOGGING_FILTER =
      RedundantExceptionFilter.getRedundantExceptionFilter();

  private final Admin admin;
  private final VeniceControllerMultiClusterConfig multiClusterConfigs;
  private final ScheduledExecutorService executor;
  private final Map<String, LinkedHashSet<PubSubTopic>> orphanTopicsToCheck = new HashMap<>();
  private boolean wasLeaderOnPreviousPoll;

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
      if (!REDUNDANT_LOGGING_FILTER
          .isRedundantException("orphan-rt-marker:poll:" + multiClusterConfigs.getControllerClusterName(), e)) {
        LOGGER.error("Failed to mark orphan real-time topics", e);
      }
    }
  }

  void markOrphanRealTimeTopics() {
    if (!admin.isLeaderControllerOfControllerCluster()) {
      wasLeaderOnPreviousPoll = false;
      return;
    }
    if (!wasLeaderOnPreviousPoll) {
      wasLeaderOnPreviousPoll = true;
      return;
    }
    List<TopicManager> topicManagers =
        TopicCleanupService.getTopicManagersToScan(admin, multiClusterConfigs, this::getParentTopicManager);
    for (TopicManager topicManager: topicManagers) {
      try {
        markOrphanRealTimeTopics(topicManager);
      } catch (RuntimeException e) {
        if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
          throw e;
        }
        String pubSubClusterAddress = topicManager.getPubSubClusterAddress();
        if (!REDUNDANT_LOGGING_FILTER.isRedundantException("orphan-rt-marker:scan:" + pubSubClusterAddress, e)) {
          LOGGER.error("Failed to mark orphan real-time topics in pubsub cluster {}", pubSubClusterAddress, e);
        }
      }
    }
  }

  private Optional<TopicManager> getParentTopicManager(String kafkaBootstrapServers) {
    try {
      return Optional.of(admin.getTopicManager(kafkaBootstrapServers));
    } catch (RuntimeException e) {
      if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
        throw e;
      }
      LOGGER.error("Cannot initialize topic manager for parent broker {}", kafkaBootstrapServers, e);
      return Optional.empty();
    }
  }

  private void markOrphanRealTimeTopics(TopicManager topicManager) {
    String pubSubClusterAddress = topicManager.getPubSubClusterAddress();
    Set<PubSubTopic> candidates = new HashSet<>();
    for (Map.Entry<PubSubTopic, Long> entry: topicManager.getAllTopicRetentions().entrySet()) {
      PubSubTopic topic = entry.getKey();
      try {
        if (Version.isRealTimeTopic(topic.getName())
            && !admin.isTopicTruncatedBasedOnRetention(topic.getName(), entry.getValue())
            && !admin.getStoreConfigRepo().getStoreConfig(topic.getStoreName()).isPresent()) {
          candidates.add(topic);
        }
      } catch (RuntimeException e) {
        logTopicFailure("classify", topic, pubSubClusterAddress, e);
      }
    }
    long deprecatedRetentionMs = multiClusterConfigs.getDeprecatedRealTimeTopicRetentionMs();
    Set<PubSubTopic> selected = selectOrphanTopicsToCheck(
        orphanTopicsToCheck.computeIfAbsent(pubSubClusterAddress, k -> new LinkedHashSet<>()),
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
        logTopicFailure("check or mark", topic, pubSubClusterAddress, e);
      }
    }
  }

  private static void logTopicFailure(
      String operation,
      PubSubTopic topic,
      String pubSubClusterAddress,
      RuntimeException e) {
    if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
      throw e;
    }
    if (!REDUNDANT_LOGGING_FILTER
        .isRedundantException("orphan-rt-marker:" + operation + ":" + pubSubClusterAddress, e)) {
      LOGGER.error(
          "Failed to {} orphan real-time topic {} in pubsub cluster {}",
          operation,
          topic.getName(),
          pubSubClusterAddress,
          e);
    }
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
