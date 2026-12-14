package com.linkedin.venice.controller.kafka;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.controller.Admin;
import com.linkedin.venice.controller.VeniceControllerMultiClusterConfig;
import com.linkedin.venice.controller.stats.TopicCleanupServiceStats;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceNoStoreException;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.pubsub.PubSubAdminAdapterContext;
import com.linkedin.venice.pubsub.PubSubAdminAdapterFactory;
import com.linkedin.venice.pubsub.PubSubClientsFactory;
import com.linkedin.venice.pubsub.PubSubTopicRepository;
import com.linkedin.venice.pubsub.api.PubSubAdminAdapter;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.service.AbstractVeniceService;
import com.linkedin.venice.utils.ExceptionUtils;
import com.linkedin.venice.utils.LogContext;
import com.linkedin.venice.utils.Time;
import com.linkedin.venice.utils.VeniceProperties;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * The topic cleanup in Venice adopts the following strategy:
 * 1. When Controller needs to clean up topics for retired versions or uncompleted store pushes or store deletion, it only
 * truncates the topics (lower topic retention) instead of deleting them right away.
 * 2. The {@link TopicCleanupService} is working as a single process to clean up all the unused topics.
 * With this way, most of time (no leadership handover), there is only one controller talking to Kafka to delete topic, which is expected
 * from Kafka's perspective to avoid concurrent topic deletion.
 * In theory, it is still possible to have two controllers talking to Kafka to delete topic during leadership handover since
 * the previous leader controller could be still working on the topic cleaning up but the new leader controller starts
 * processing.
 *
 * If required, there might be several ways to alleviate this potential concurrent Kafka topic deletion:
 * 1. Do leader controller check every time when deleting topic;
 * 2. Register a callback to monitor leadership change;
 * 3. Use a global Zookeeper lock;
 *
 * Right now, {@link TopicCleanupService} is fully decoupled from {@link com.linkedin.venice.meta.Store} since there is
 * only one process actively running to cleanup topics and the controller running this process may not be the leader
 * controller of the cluster owning the store that the topic to be deleted belongs to.
 *
 *
 * Here is how {@link TopicCleanupService} works to clean up deprecated topics [topic with low retention policy]:
 * 1. This service is only running in leader controller of controller cluster, which means there should be only one
 * topic cleanup service running among all the Venice clusters (not strictly considering leader handover.);
 * 2. This service is running in a infinite loop, which will execute the following operations:
 *    2.1 For every round, check whether current controller is the leader controller of controller parent.
 *        If yes, continue; Otherwise, sleep for a pre-configured period and check again;
 *    2.2 Collect all the topics and categorize them based on store names;
 *    2.3 For deprecated real-time topic, will remove it once deletion is permitted; a real-time topic without a store
 *        must also have no local store metadata that owns or references it;
 *    2.4 For deprecated version topics, will keep pre-configured minimal unused topics to avoid MM crash and remove others;
 *        version topics wait for the configured scan delay and remain eligible until their absence is confirmed.
 */
public class TopicCleanupService extends AbstractVeniceService {
  private static final Logger LOGGER = LogManager.getLogger(TopicCleanupService.class);
  /**
   * Remaining scans before a version topic may be deleted, keyed by PubSub cluster address and then topic name. A
   * value of 0 means the delay has elapsed; the entry is kept until the topic is no longer listed in that cluster.
   */
  private static final Map<String, Map<String, Integer>> versionTopicDeletionCountdowns = new HashMap<>();

  private final Admin admin;
  private final Thread cleanupThread;
  protected final long sleepIntervalBetweenTopicListFetchMs;
  protected final int delayFactor;
  private final int minNumberOfUnusedKafkaTopicsToPreserve;
  private final AtomicBoolean stop = new AtomicBoolean(false);
  private final AtomicBoolean stopped = new AtomicBoolean(false);
  private final PubSubTopicRepository pubSubTopicRepository;
  private final TopicCleanupServiceStats topicCleanupServiceStats;
  private boolean isLeaderControllerOfControllerCluster = false;
  private long refreshQueueCycle = Time.MS_PER_MINUTE;

  protected final VeniceControllerMultiClusterConfig multiClusterConfigs;
  private PubSubAdminAdapter sourceOfTruthPubSubAdminAdapter;
  private long recentDanglingTopicCleanupTime = -1L;
  private final Map<PubSubTopic, Integer> danglingTopicOccurrenceCounter;
  private final Map<String, LinkedHashSet<PubSubTopic>> orphanTopicsToCheck = new HashMap<>();
  private final int danglingTopicOccurrenceThresholdForCleanup;
  private final long danglingTopicCleanupIntervalMs;
  public final static Comparator<PubSubTopic> topicPriorityComparator =
      Comparator.comparingInt(topic -> (topic.isRealTime() ? -1 : 1));

  public TopicCleanupService(
      Admin admin,
      VeniceControllerMultiClusterConfig multiClusterConfigs,
      PubSubTopicRepository pubSubTopicRepository,
      TopicCleanupServiceStats topicCleanupServiceStats,
      PubSubClientsFactory pubSubClientsFactory) {
    this.admin = admin;
    this.sleepIntervalBetweenTopicListFetchMs =
        multiClusterConfigs.getTopicCleanupSleepIntervalBetweenTopicListFetchMs();
    this.delayFactor = multiClusterConfigs.getTopicCleanupDelayFactor();
    this.minNumberOfUnusedKafkaTopicsToPreserve = multiClusterConfigs.getMinNumberOfUnusedKafkaTopicsToPreserve();
    this.cleanupThread = new Thread(new TopicCleanupTask(), "TopicCleanupTask");
    this.multiClusterConfigs = multiClusterConfigs;
    this.pubSubTopicRepository = pubSubTopicRepository;
    this.topicCleanupServiceStats = topicCleanupServiceStats;

    this.danglingTopicCleanupIntervalMs =
        Time.MS_PER_SECOND * multiClusterConfigs.getDanglingTopicCleanupIntervalSeconds();

    PubSubAdminAdapterFactory<?> sourceOfTruthAdminAdapterFactory =
        multiClusterConfigs.getSourceOfTruthAdminAdapterFactory();
    PubSubAdminAdapterFactory<?> pubSubAdminAdapterFactory = pubSubClientsFactory.getAdminAdapterFactory();
    this.danglingTopicOccurrenceCounter = new HashMap<>();
    this.danglingTopicOccurrenceThresholdForCleanup =
        multiClusterConfigs.getDanglingTopicOccurrenceThresholdForCleanup();
    if (!sourceOfTruthAdminAdapterFactory.getClass().equals(pubSubAdminAdapterFactory.getClass())
        && danglingTopicCleanupIntervalMs > 0) {
      this.sourceOfTruthPubSubAdminAdapter = constructSourceOfTruthPubSubAdminAdapter(sourceOfTruthAdminAdapterFactory);
    } else {
      this.sourceOfTruthPubSubAdminAdapter = null;
    }
  }

  private PubSubAdminAdapter constructSourceOfTruthPubSubAdminAdapter(
      PubSubAdminAdapterFactory<? extends PubSubAdminAdapter> sourceOfTruthAdminAdapterFactory) {
    VeniceProperties veniceProperties = admin.getPubSubSSLProperties(getTopicManager().getPubSubClusterAddress());
    return sourceOfTruthAdminAdapterFactory.create(
        new PubSubAdminAdapterContext.Builder().setAdminClientName("SourceOfTruthAdminClient")
            .setVeniceProperties(veniceProperties)
            .setPubSubPositionTypeRegistry(multiClusterConfigs.getPubSubPositionTypeRegistry())
            .setPubSubTopicRepository(pubSubTopicRepository)
            .build());
  }

  // For test purpose
  void setSourceOfTruthPubSubAdminAdapter(PubSubAdminAdapter pubSubAdminAdapter) {
    this.sourceOfTruthPubSubAdminAdapter = pubSubAdminAdapter;
  }

  @Override
  public boolean startInner() throws Exception {
    cleanupThread.start();
    return true;
  }

  @Override
  public void stopInner() throws Exception {
    // N.B.: The two stop mechanisms below are decomposed for the sake of being able to test them separately.
    stopViaFlag();
    stopViaInterrupt();
  }

  /** Package-private for tests. */
  void stopViaFlag() {
    stop.set(true);
  }

  /** Package-private for tests. */
  void stopViaInterrupt() {
    cleanupThread.interrupt();
  }

  /**
   * Package-private for tests.
   *
   * @return whether the service has fully stopped.
   */
  boolean isStopped() {
    return this.stopped.get();
  }

  final TopicManager getTopicManager() {
    return admin.getTopicManager();
  }

  TopicManager getTopicManager(String kafkaBootstrapServerAddress) {
    return admin.getTopicManager(kafkaBootstrapServerAddress);
  }

  private class TopicCleanupTask implements Runnable {
    @Override
    public void run() {
      LogContext.setLogContext(multiClusterConfigs.getLogContext());
      while (!stop.get()) {
        try {
          Thread.sleep(sleepIntervalBetweenTopicListFetchMs);

          if (stop.get()) {
            break;
          }
          if (admin.isLeaderControllerOfControllerCluster()) {
            if (!isLeaderControllerOfControllerCluster) {
              /**
               * Sleep for some time when current controller firstly becomes leader controller of controller cluster.
               * This is trying to avoid concurrent Kafka topic deletion sent by both previous leader controller
               * (Kafka topic cleanup doesn't finish in a short period) and the new leader controller.
               */
              isLeaderControllerOfControllerCluster = true;
              LOGGER.info("Current controller becomes the leader controller of controller cluster");
              continue;
            }
            cleanupVeniceTopics();
          } else {
            isLeaderControllerOfControllerCluster = false;
          }
        } catch (Exception e) {
          if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
            LOGGER.info("Received InterruptedException in TopicCleanupTask. Will stop.");
            break;
          }
          LOGGER.error("Received exception when cleaning up topics", e);
        }
      }
      LOGGER.info("TopicCleanupTask stopped");
      stopped.set(true);
    }
  }

  Admin getAdmin() {
    return admin;
  }

  /**
   * The following will delete topics based on their priority. Real-time topics are given higher priority than version topics.
   * If version topic deletion takes more than certain time it refreshes the entire topic list and start deleting from RT topics again.
    */
  void cleanupVeniceTopics() {
    for (TopicManager topicManager: getTopicManagersForCleanup()) {
      try {
        cleanupVeniceTopics(topicManager);
      } catch (RuntimeException e) {
        if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
          throw e;
        }
        LOGGER.error("Failed to clean up topics in pubsub cluster {}", topicManager.getPubSubClusterAddress(), e);
        topicCleanupServiceStats.recordTopicDeletionError();
      }
    }
  }

  List<TopicManager> getTopicManagersForCleanup() {
    return getTopicManagersToScan(
        admin,
        multiClusterConfigs,
        this::getTopicManager,
        topicCleanupServiceStats::recordTopicDeletionError);
  }

  /**
   * The topic managers whose Kafka clusters hold this controller's topics. A parent controller truncates topics
   * across every parent fabric (see {@code VeniceHelixAdmin#truncateKafkaTopicInParentFabrics}), so each parent
   * fabric's Kafka cluster must be scanned; otherwise topics in the non-default fabrics would never be processed.
   * Every other deployment scans its single default cluster.
   *
   * @param topicManagerFactory creates the topic manager for a parent fabric's Kafka bootstrap servers
   * @param onInitFailure runs when a parent fabric's topic manager cannot be created; that fabric is skipped
   */
  static List<TopicManager> getTopicManagersToScan(
      Admin admin,
      VeniceControllerMultiClusterConfig multiClusterConfigs,
      Function<String, TopicManager> topicManagerFactory,
      Runnable onInitFailure) {
    Set<String> parentFabrics = multiClusterConfigs.getParentFabrics();
    if (admin.isParent() && !parentFabrics.isEmpty()) {
      Map<String, String> childDataCenterKafkaUrlMap = multiClusterConfigs.getChildDataCenterKafkaUrlMap();
      List<TopicManager> topicManagers = new ArrayList<>(parentFabrics.size());
      for (String parentFabric: parentFabrics) {
        String kafkaBootstrapServers = childDataCenterKafkaUrlMap.get(parentFabric);
        if (kafkaBootstrapServers == null) {
          // A misconfigured fabric without a Kafka URL must not stall the scan for every fabric; skip it and keep
          // scanning the fabrics that are configured correctly.
          LOGGER.warn("No Kafka bootstrap servers configured for parent fabric: {}. Skipping it.", parentFabric);
          continue;
        }
        try {
          topicManagers.add(topicManagerFactory.apply(kafkaBootstrapServers));
        } catch (RuntimeException e) {
          if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
            throw e;
          }
          LOGGER.error("Cannot initialize topic manager for parent fabric {}", parentFabric, e);
          onInitFailure.run();
        }
      }
      if (!topicManagers.isEmpty()) {
        return topicManagers;
      }
    }
    return Collections.singletonList(admin.getTopicManager());
  }

  void cleanupVeniceTopics(TopicManager topicManager) {
    PriorityQueue<PubSubTopic> allTopics = new PriorityQueue<>(topicPriorityComparator);
    Map<PubSubTopic, Long> topicRetentions = populateDeprecatedTopicQueue(allTopics, topicManager);
    topicCleanupServiceStats.recordDeletableTopicsCount(allTopics.size());
    long refreshTime = System.currentTimeMillis();
    // Prevent failing or delayed topics from starving other topics across queue refreshes.
    Set<PubSubTopic> attemptedTopics = new HashSet<>();

    while (!allTopics.isEmpty()) {
      PubSubTopic topic = allTopics.poll();
      if (!attemptedTopics.add(topic)) {
        continue;
      }
      try {
        Optional<String> clusterDiscovered;
        try {
          clusterDiscovered = Optional.of(admin.discoverCluster(topic.getStoreName()));
        } catch (VeniceNoStoreException e) {
          if (!topic.isRealTime()) {
            LOGGER.warn(
                "Store {} not found for non-RT topic {}; deleting the topic. Error: {}",
                topic.getStoreName(),
                topic.getName(),
                e.toString());
            deleteTopic(topic, topicManager);
            continue;
          }
          clusterDiscovered = Optional.empty();
        }
        boolean permitted;
        try {
          permitted = !topic.isRealTime() || (clusterDiscovered.isPresent()
              ? admin.isRTTopicDeletionPermittedByAllControllers(clusterDiscovered, topic.getName())
              : admin.isTopicTruncatedBasedOnRetention(topic.getName(), topicRetentions.get(topic))
                  && admin.isRTTopicDeletionPermittedByAllControllers(clusterDiscovered, topic.getName(), true));
        } catch (VeniceException e) {
          if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
            throw e;
          }
          LOGGER.warn(
              "Skipping deletion of RT {} because the eligibility check failed: {}",
              topic.getName(),
              e.toString());
          continue;
        }
        if (permitted) {
          deleteTopic(topic, topicManager);
        } else {
          LOGGER.warn("Topic deletion for topic: {} is delayed.", topic.getName());
        }
      } catch (RuntimeException e) {
        if (ExceptionUtils.recursiveClassEquals(e, InterruptedException.class)) {
          throw e;
        }
        LOGGER.error(
            "Failed to establish deletion eligibility for topic {} in pubsub cluster {}",
            topic.getName(),
            topicManager.getPubSubClusterAddress(),
            e);
        topicCleanupServiceStats.recordTopicDeletionError();
      }

      // Refresh during long version-topic cleanup passes so newly eligible RT topics get priority.
      if (!topic.isRealTime() && System.currentTimeMillis() - refreshTime > refreshQueueCycle) {
        allTopics.clear();
        topicRetentions = populateDeprecatedTopicQueue(allTopics, topicManager);
        allTopics.removeIf(attemptedTopics::contains);
        if (allTopics.isEmpty()) {
          break;
        }
        refreshTime = System.currentTimeMillis();
      }
    }
  }

  private void deleteTopic(PubSubTopic topic, TopicManager topicManager) {
    try {
      topicManager.ensureTopicIsDeletedAndBlockWithRetry(topic);
      topicCleanupServiceStats.recordTopicDeleted();
    } catch (VeniceException e) {
      LOGGER.warn("Caught exception when trying to delete topic: {} - {}", topic.getName(), e.toString());
      topicCleanupServiceStats.recordTopicDeletionError();
      // No op, will try again in the next cleanup cycle.
    }
  }

  private Map<PubSubTopic, Long> populateDeprecatedTopicQueue(
      PriorityQueue<PubSubTopic> topics,
      TopicManager topicManager) {
    Map<PubSubTopic, Long> topicsWithRetention = new HashMap<>(topicManager.getAllTopicRetentions());
    topicsWithRetention.keySet().removeIf(topic -> admin.isAdminTopic(topic.getName()));
    String pubSubClusterAddress = topicManager.getPubSubClusterAddress();
    // Deleting a store-less RT re-reads every local cluster's store metadata, so only a bounded number are checked
    // per cycle.
    Set<PubSubTopic> orphanCandidates = topicsWithRetention.entrySet()
        .stream()
        .filter(
            entry -> entry.getKey().isRealTime()
                && admin.isTopicTruncatedBasedOnRetention(entry.getKey().getName(), entry.getValue()))
        .map(Map.Entry::getKey)
        .filter(topic -> !admin.getStoreConfigRepo().getStoreConfig(topic.getStoreName()).isPresent())
        .collect(Collectors.toSet());
    Set<PubSubTopic> deferredOrphans = new HashSet<>(orphanCandidates);
    deferredOrphans.removeAll(
        OrphanTopicMarkerService.selectOrphanTopicsToCheck(
            orphanTopicsToCheck.computeIfAbsent(pubSubClusterAddress, ignored -> new LinkedHashSet<>()),
            orphanCandidates,
            multiClusterConfigs.getTopicCleanupMaxOrphanRTTopicsPerCycle()));
    Map<String, Integer> clusterCountdowns = versionTopicDeletionCountdowns.get(pubSubClusterAddress);
    if (clusterCountdowns != null) {
      Set<String> listedTopicNames =
          topicsWithRetention.keySet().stream().map(PubSubTopic::getName).collect(Collectors.toSet());
      clusterCountdowns.keySet().retainAll(listedTopicNames);
    }
    Map<String, Map<PubSubTopic, Long>> allStoreTopics = getAllVeniceStoreTopicsRetentions(topicsWithRetention);
    allStoreTopics.forEach((storeName, topicRetentions) -> {
      int minNumOfUnusedVersionTopicsOverride = minNumberOfUnusedKafkaTopicsToPreserve;
      List<PubSubTopic> realTimeTopics = topicRetentions.keySet()
          .stream()
          .filter(topic -> Version.isRealTimeTopic(topic.getName()))
          .collect(Collectors.toList());

      for (PubSubTopic realTimeTopic: realTimeTopics) {
        if (topicRetentions.containsKey(realTimeTopic)) {
          if (admin.isTopicTruncatedBasedOnRetention(realTimeTopic.getName(), topicRetentions.get(realTimeTopic))) {
            if (!deferredOrphans.contains(realTimeTopic)) {
              topics.offer(realTimeTopic);
            }
            minNumOfUnusedVersionTopicsOverride = 0;
          }
          topicRetentions.remove(realTimeTopic);
        }
      }
      List<PubSubTopic> oldTopicsToDelete = extractVersionTopicsToCleanup(
          admin,
          topicRetentions,
          minNumOfUnusedVersionTopicsOverride,
          delayFactor,
          pubSubClusterAddress);
      if (!oldTopicsToDelete.isEmpty()) {
        topics.addAll(oldTopicsToDelete);
      }
    });

    // Check if there are dangling topics to be deleted.
    if (sourceOfTruthPubSubAdminAdapter != null
        && System.currentTimeMillis() - danglingTopicCleanupIntervalMs > recentDanglingTopicCleanupTime) {
      // Deferred orphans must not bypass the per-cycle bound through the dangling-topic path.
      Map<PubSubTopic, Long> danglingCandidates = new HashMap<>(topicsWithRetention);
      deferredOrphans.forEach(danglingCandidates::remove);
      List<PubSubTopic> pubSubTopics = collectDanglingTopics(danglingCandidates);
      if (!pubSubTopics.isEmpty()) {
        LOGGER.info("Find dangling topics: {} not present among all pubsub systems.", pubSubTopics);
      }
      recentDanglingTopicCleanupTime = System.currentTimeMillis();
      topics.addAll(pubSubTopics);
    }
    return topicsWithRetention;
  }

  /**
   * @return a map object that maps from the store name to the Kafka topic name and its configured Kafka retention time.
   */
  public static Map<String, Map<PubSubTopic, Long>> getAllVeniceStoreTopicsRetentions(
      Map<PubSubTopic, Long> topicsWithRetention) {
    Map<String, Map<PubSubTopic, Long>> allStoreTopics = new HashMap<>();

    for (Map.Entry<PubSubTopic, Long> entry: topicsWithRetention.entrySet()) {
      PubSubTopic topic = entry.getKey();
      long retention = entry.getValue();
      String storeName = topic.getStoreName();
      if (storeName.isEmpty()) {
        // TODO: check whether Venice needs to cleanup topics not belonging to Venice.
        continue;
      }
      allStoreTopics.compute(storeName, (s, topics) -> {
        if (topics == null) {
          topics = new HashMap<>();
        }
        topics.put(topic, retention);
        return topics;
      });
    }
    return allStoreTopics;
  }

  /**
   * Filter Venice version topics so that the returned topics satisfying the following conditions:
   * <ol>
   *  <li> topic is truncated based on retention time. </li>
   *  <li> topic version is in the deletion range. </li>
   *  <li> current controller is the parent controller or Helix resource for this topic is already removed in child controller. </li>
   *  <li> topic is a real time topic;
   *     <p>
   *       or topic is a version topic and passes delay countdown condition. </li>
   * </ol>
   * @return a list that contains topics satisfying all the above conditions.
   */
  public static List<PubSubTopic> extractVersionTopicsToCleanup(
      Admin admin,
      Map<PubSubTopic, Long> topicRetentions,
      int minNumberOfUnusedKafkaTopicsToPreserve,
      int delayFactor) {
    return extractVersionTopicsToCleanup(
        admin,
        topicRetentions,
        minNumberOfUnusedKafkaTopicsToPreserve,
        delayFactor,
        "");
  }

  /**
   * Same as {@link #extractVersionTopicsToCleanup(Admin, Map, int, int)}, but disambiguates the version-topic
   * deletion delay countdown by the Kafka cluster the topic lives in. A parent controller runs cleanup against
   * every parent fabric's Kafka cluster, where the same version topic name exists in each cluster; keying the
   * shared countdown by name alone would decrement it once per fabric per cycle and delete topics earlier than
   * the configured delay intends. Including {@code pubSubClusterAddress} keeps a separate countdown per cluster.
   * An empty {@code pubSubClusterAddress} preserves the original name-only countdown key, so the single-cluster
   * behavior of the {@link #extractVersionTopicsToCleanup(Admin, Map, int, int)} overload is unchanged.
   */
  public static List<PubSubTopic> extractVersionTopicsToCleanup(
      Admin admin,
      Map<PubSubTopic, Long> topicRetentions,
      int minNumberOfUnusedKafkaTopicsToPreserve,
      int delayFactor,
      String pubSubClusterAddress) {
    if (topicRetentions.isEmpty()) {
      return Collections.emptyList();
    }
    Set<PubSubTopic> veniceTopics = topicRetentions.keySet();
    Optional<Integer> optionalMaxVersion = veniceTopics.stream()
        .filter(vt -> Version.isVersionTopic(vt.getName()))
        .map(vt -> Version.parseVersionFromKafkaTopicName(vt.getName()))
        .max(Integer::compare);

    if (!optionalMaxVersion.isPresent()) {
      return Collections.emptyList();
    }

    int maxVersion = optionalMaxVersion.get();

    String storeName = veniceTopics.iterator().next().getStoreName();
    VeniceSystemStoreType systemStoreType = VeniceSystemStoreType.getSystemStoreType(storeName);
    boolean isStoreZkShared = systemStoreType != null && systemStoreType.isStoreZkShared();
    boolean isStoreDeleted = !isStoreZkShared && !admin.getStoreConfigRepo().getStoreConfig(storeName).isPresent();
    // Do not preserve any VT for deleted user stores or zk shared system stores.
    // TODO revisit the behavior if we'd like to support rollback for zk shared system stores.
    final long maxVersionNumberToDelete =
        isStoreDeleted || isStoreZkShared ? maxVersion : maxVersion - minNumberOfUnusedKafkaTopicsToPreserve;

    return veniceTopics.stream()
        /** Consider only truncated topics */
        .filter(t -> admin.isTopicTruncatedBasedOnRetention(t.getName(), topicRetentions.get(t)))
        /** Always preserve the last {@link #minNumberOfUnusedKafkaTopicsToPreserve} topics, whether they are healthy or not */
        .filter(t -> {
          try {
            return Version.parseVersionFromKafkaTopicName(t.getName()) <= maxVersionNumberToDelete;
          } catch (Exception e) {
            LOGGER.error("Could not parse version from kafka topic " + t.getName());
            return false;
          }
        })
        /**
         * Filter out resources, which haven't been fully removed in child fabrics yet. This is only performed in the
         * child fabric because parent fabric don't have storage node helix resources.
         * <p>
         * The reason to filter out still-alive resource is to avoid triggering the non-existing topic issue
         * of Kafka consumer happening in Storage Node.
         */
        .filter(t -> admin.isParent() || !admin.isResourceStillAlive(t.getName()))
        .filter(t -> {
          if (Version.isRealTimeTopic(t.getName()) || delayFactor <= 0) {
            return true;
          }
          // Wait for buffered producer messages after resource removal, then stay eligible until the topic is absent.
          Map<String, Integer> clusterCountdowns =
              versionTopicDeletionCountdowns.computeIfAbsent(pubSubClusterAddress, k -> new HashMap<>());
          return clusterCountdowns
              .merge(t.getName(), delayFactor, (remaining, initial) -> Math.max(0, remaining - 1)) == 0;
        })
        .collect(Collectors.toList());
  }

  /** Package-private for tests. */
  void setRefreshQueueCycle(long refreshQueueCycle) {
    this.refreshQueueCycle = refreshQueueCycle;
  }

  private List<PubSubTopic> collectDanglingTopics(Map<PubSubTopic, Long> pubSubTopicsRetentions) {
    List<PubSubTopic> topicsToCleanup = new ArrayList<>();
    Set<PubSubTopic> kafkaTopics = sourceOfTruthPubSubAdminAdapter.listAllTopics();
    for (Map.Entry<PubSubTopic, Long> entry: pubSubTopicsRetentions.entrySet()) {
      PubSubTopic pubSubTopic = entry.getKey();
      if (!kafkaTopics.contains(pubSubTopic)) {
        try {
          String storeName = pubSubTopic.getStoreName();
          if (admin.isAdminTopic(pubSubTopic.getName())) {
            LOGGER.error("Skip dangling admin topic {}.", pubSubTopic);
            continue;
          }
          String clusterDiscovered = admin.discoverCluster(storeName);
          Store store = admin.getStore(clusterDiscovered, storeName);
          LOGGER.warn("Find topic discrepancy case: {}", pubSubTopic);
          if (!isStillValidPubSubTopic(pubSubTopic, store)) {
            if (checkIfDanglingTopicConsistentlyFound(pubSubTopic)) {
              LOGGER.warn("Will remove consistently found dangling topic {}.", pubSubTopic);
              topicsToCleanup.add(pubSubTopic);
              danglingTopicOccurrenceCounter.remove(pubSubTopic);
            }
          }
        } catch (Exception e) {
          if (e instanceof VeniceNoStoreException) {
            if (checkIfDanglingTopicConsistentlyFound(pubSubTopic)) {
              LOGGER.warn("No store is found for topic: {}", pubSubTopic);
              topicsToCleanup.add(pubSubTopic);
            }
          } else {
            LOGGER.error("Error happened during checking dangling topic: {}", pubSubTopic, e);
          }
        }
      }
    }
    return topicsToCleanup;
  }

  /**
   * Check if the given topic is still valid based on its type and associated store metadata.
   */
  private boolean isStillValidPubSubTopic(PubSubTopic pubSubTopic, Store store) {
    if (pubSubTopic.isVersionTopicOrStreamReprocessingTopic() || pubSubTopic.isViewTopic()) {
      int versionNum = Version.parseVersionFromKafkaTopicName(pubSubTopic.getName());
      return store.containsVersion(versionNum);
    } else if (pubSubTopic.isRealTime()) {
      return Version.containsHybridVersion(store.getVersions());
    }

    return true;
  }

  private boolean checkIfDanglingTopicConsistentlyFound(PubSubTopic pubSubTopic) {
    danglingTopicOccurrenceCounter.compute(pubSubTopic, (key, val) -> (val == null) ? 1 : val + 1);
    if (danglingTopicOccurrenceCounter.get(pubSubTopic) >= danglingTopicOccurrenceThresholdForCleanup) {
      return true;
    }
    return false;
  }

}
