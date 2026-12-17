package com.linkedin.venice.controller.kafka;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;

import com.linkedin.venice.controller.Admin;
import com.linkedin.venice.controller.VeniceControllerMultiClusterConfig;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.helix.HelixReadOnlyStoreConfigRepository;
import com.linkedin.venice.meta.StoreConfig;
import com.linkedin.venice.pubsub.PubSubTopicRepository;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.utils.InMemoryLogAppender;
import com.linkedin.venice.utils.Time;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;


public class TestOrphanTopicMarkerService {
  private static final long DEPRECATED_RETENTION_MS = 1000L;
  private static final long POLL_INTERVAL_MS = 1000L;

  private final PubSubTopicRepository pubSubTopicRepository = new PubSubTopicRepository();
  private Admin admin;
  private HelixReadOnlyStoreConfigRepository storeConfigRepository;
  private VeniceControllerMultiClusterConfig config;
  private TopicManager topicManager;
  private OrphanTopicMarkerService service;
  private AtomicLong nowNanos;

  @BeforeMethod
  public void setUp() {
    admin = mock(Admin.class);
    storeConfigRepository = mock(HelixReadOnlyStoreConfigRepository.class);
    doReturn(storeConfigRepository).when(admin).getStoreConfigRepo();
    doReturn(true).when(admin).isLeaderControllerOfControllerCluster();
    topicManager = mock(TopicManager.class);
    doReturn("local").when(topicManager).getPubSubClusterAddress();
    doReturn(topicManager).when(admin).getTopicManager();
    config = mock(VeniceControllerMultiClusterConfig.class);
    doReturn(10).when(config).getTopicCleanupMaxOrphanRTTopicsPerCycle();
    doReturn(DEPRECATED_RETENTION_MS).when(config).getDeprecatedRealTimeTopicRetentionMs();
    doReturn(POLL_INTERVAL_MS).when(config).getOrphanTopicMarkerIntervalMs();
    nowNanos = new AtomicLong();
    Time time = mock(Time.class);
    doAnswer(ignored -> nowNanos.get()).when(time).getNanoseconds();
    service = new OrphanTopicMarkerService(admin, config, time);
    service.markOrphanRealTimeTopics(); // Observe leadership for the first time, without scanning.
  }

  @Test
  public void testMarksOnlyConfirmedNormalRetentionOrphansOnLeader() {
    List<PubSubTopic> orphans =
        Arrays.asList(topic("orphan_rt"), topic("orphan_rt_sep"), topic("orphan_rt_v1"), topic("orphan_rt_v1_sep"));
    PubSubTopic unconfirmed = topic("unconfirmed_rt");
    PubSubTopic storeBacked = topic("existing_store_rt");
    PubSubTopic alreadyMarked = topic("marked_orphan_rt");
    PubSubTopic versionTopic = topic("orphan_v1");
    Map<PubSubTopic, Long> retentions = new HashMap<>();
    for (PubSubTopic orphan: orphans) {
      retentions.put(orphan, Long.MAX_VALUE);
      doReturn(true).when(admin).isOrphanRealTimeTopic(orphan.getName());
    }
    retentions.put(versionTopic, Long.MAX_VALUE);
    retentions.put(storeBacked, Long.MAX_VALUE);
    retentions.put(unconfirmed, Long.MAX_VALUE);
    retentions.put(alreadyMarked, DEPRECATED_RETENTION_MS);
    doReturn(retentions).when(topicManager).getAllTopicRetentions();
    doReturn(Optional.of(new StoreConfig(storeBacked.getStoreName()))).when(storeConfigRepository)
        .getStoreConfig(storeBacked.getStoreName());
    doReturn(true).when(admin).isTopicTruncatedBasedOnRetention(alreadyMarked.getName(), DEPRECATED_RETENTION_MS);

    doReturn(false).when(admin).isLeaderControllerOfControllerCluster();
    service.markOrphanRealTimeTopics();
    verify(topicManager, never()).getAllTopicRetentions();

    doReturn(true).when(admin).isLeaderControllerOfControllerCluster();
    service.markOrphanRealTimeTopics();
    verify(topicManager, never()).getAllTopicRetentions();

    service.markOrphanRealTimeTopics();
    verify(admin, times(4)).isLeaderControllerOfControllerCluster();

    for (PubSubTopic orphan: orphans) {
      verify(topicManager).updateTopicRetention(orphan, DEPRECATED_RETENTION_MS);
    }
    verify(admin).isOrphanRealTimeTopic(unconfirmed.getName());
    verify(topicManager, never()).updateTopicRetention(eq(unconfirmed), anyLong());
    for (PubSubTopic skipped: Arrays.asList(storeBacked, alreadyMarked, versionTopic)) {
      verify(admin, never()).isOrphanRealTimeTopic(skipped.getName());
      verify(topicManager, never()).updateTopicRetention(eq(skipped), anyLong());
    }
    verify(topicManager, never()).ensureTopicIsDeletedAndBlockWithRetry(any());
  }

  @Test
  public void testFailingTopicDoesNotBlockOtherCandidates() {
    PubSubTopic unclassifiable = topic("unclassifiable_rt");
    PubSubTopic failing = topic("failing_orphan_rt");
    PubSubTopic healthy = topic("healthy_orphan_rt");
    Map<PubSubTopic, Long> retentions = new HashMap<>();
    for (PubSubTopic topic: Arrays.asList(unclassifiable, failing, healthy)) {
      retentions.put(topic, Long.MAX_VALUE);
    }
    doReturn(retentions).when(topicManager).getAllTopicRetentions();
    doThrow(new VeniceException("Metadata unavailable")).when(storeConfigRepository)
        .getStoreConfig(unclassifiable.getStoreName());
    doThrow(new VeniceException("Check failed")).when(admin).isOrphanRealTimeTopic(failing.getName());
    doReturn(true).when(admin).isOrphanRealTimeTopic(healthy.getName());

    service.markOrphanRealTimeTopics();

    verify(topicManager).updateTopicRetention(healthy, DEPRECATED_RETENTION_MS);
    verify(admin, never()).isOrphanRealTimeTopic(unclassifiable.getName());
    verify(topicManager, never()).updateTopicRetention(eq(failing), anyLong());
  }

  @Test
  public void testRepeatedClassificationFailuresLogOnceAcrossTopicsAndPolls() {
    String brokerAddress = "classification-failure-broker";
    doReturn(brokerAddress).when(topicManager).getPubSubClusterAddress();
    doReturn(Map.of(topic("first_orphan_rt"), Long.MAX_VALUE, topic("second_orphan_rt"), Long.MAX_VALUE))
        .when(topicManager)
        .getAllTopicRetentions();
    doThrow(new VeniceException("Metadata unavailable")).when(storeConfigRepository).getStoreConfig(anyString());

    Logger logger = (Logger) LogManager.getLogger(OrphanTopicMarkerService.class);
    InMemoryLogAppender appender = new InMemoryLogAppender.Builder().build();
    appender.start();
    logger.addAppender(appender);
    try {
      service.markOrphanRealTimeTopics();
      service.markOrphanRealTimeTopics();
    } finally {
      logger.removeAppender(appender);
      appender.stop();
    }

    assertEquals(
        appender.getLogs()
            .stream()
            .filter(log -> log.startsWith("Failed to classify orphan real-time topic "))
            .filter(log -> log.endsWith(" in pubsub cluster " + brokerAddress))
            .count(),
        1L);
  }

  @Test
  public void testOrphanChecksRotateWithinPerCycleBudget() {
    PubSubTopic first = topic("first_orphan_rt");
    PubSubTopic second = topic("second_orphan_rt");
    Map<PubSubTopic, Long> retentions = new HashMap<>();
    retentions.put(first, Long.MAX_VALUE);
    retentions.put(second, Long.MAX_VALUE);
    doReturn(retentions).when(topicManager).getAllTopicRetentions();
    doReturn(1).when(config).getTopicCleanupMaxOrphanRTTopicsPerCycle();

    service.markOrphanRealTimeTopics();
    verify(admin).isOrphanRealTimeTopic(anyString());

    service.markOrphanRealTimeTopics();
    verify(admin).isOrphanRealTimeTopic(first.getName());
    verify(admin).isOrphanRealTimeTopic(second.getName());
    verify(topicManager, never()).updateTopicRetention(any(), anyLong());
  }

  @Test
  public void testParentMarksOrphansInEveryParentFabric() {
    TopicManager unavailable = mock(TopicManager.class);
    TopicManager remote = mock(TopicManager.class);
    doReturn("unavailable-kafka").when(unavailable).getPubSubClusterAddress();
    doReturn("remote-kafka").when(remote).getPubSubClusterAddress();
    doReturn(true).when(admin).isParent();
    doReturn(new LinkedHashSet<>(Arrays.asList("unavailable", "remote"))).when(config).getParentFabrics();
    Map<String, String> kafkaUrls = new HashMap<>();
    kafkaUrls.put("unavailable", "unavailable-kafka");
    kafkaUrls.put("remote", "remote-kafka");
    doReturn(kafkaUrls).when(config).getChildDataCenterKafkaUrlMap();
    doReturn(unavailable).when(admin).getTopicManager("unavailable-kafka");
    doReturn(remote).when(admin).getTopicManager("remote-kafka");
    PubSubTopic orphan = topic("orphan_rt");
    doThrow(new VeniceException("Broker unavailable")).when(unavailable).getAllTopicRetentions();
    doReturn(Collections.singletonMap(orphan, Long.MAX_VALUE)).when(remote).getAllTopicRetentions();
    doReturn(true).when(admin).isOrphanRealTimeTopic(orphan.getName());

    service.markOrphanRealTimeTopics();

    verify(remote).updateTopicRetention(orphan, DEPRECATED_RETENTION_MS);
    verify(topicManager, never()).getAllTopicRetentions();
  }

  @Test
  public void testDeadlineDefersUncheckedTopicsToNextPoll() {
    PubSubTopic first = topic("first_orphan_rt");
    PubSubTopic second = topic("second_orphan_rt");
    doReturn(Map.of(first, Long.MAX_VALUE, second, Long.MAX_VALUE)).when(topicManager).getAllTopicRetentions();
    doAnswer(ignored -> {
      nowNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(POLL_INTERVAL_MS));
      return false;
    }).when(admin).isOrphanRealTimeTopic(anyString());

    service.markOrphanRealTimeTopics();
    verify(admin).isOrphanRealTimeTopic(anyString());

    service.markOrphanRealTimeTopics();
    verify(admin).isOrphanRealTimeTopic(first.getName());
    verify(admin).isOrphanRealTimeTopic(second.getName());
  }

  @Test
  public void testDeadlineContinuesWithNextBrokerOnNextPoll() {
    TopicManager slow = mock(TopicManager.class);
    TopicManager remote = mock(TopicManager.class);
    doReturn(true).when(admin).isParent();
    doReturn(new LinkedHashSet<>(Arrays.asList("slow", "remote"))).when(config).getParentFabrics();
    doReturn(Map.of("slow", "slow-kafka", "remote", "remote-kafka")).when(config).getChildDataCenterKafkaUrlMap();
    doReturn(slow).when(admin).getTopicManager("slow-kafka");
    doReturn(remote).when(admin).getTopicManager("remote-kafka");
    doReturn("slow-kafka").when(slow).getPubSubClusterAddress();
    doReturn("remote-kafka").when(remote).getPubSubClusterAddress();
    doAnswer(ignored -> {
      nowNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(POLL_INTERVAL_MS));
      return Collections.emptyMap();
    }).when(slow).getAllTopicRetentions();

    service.markOrphanRealTimeTopics();
    verify(slow).getAllTopicRetentions();
    verify(remote, never()).getAllTopicRetentions();

    service.markOrphanRealTimeTopics();
    verify(remote).getAllTopicRetentions();
  }

  @Test
  public void testParentSkipsScanWhenAllConfiguredBrokerUrlsAreMissing() {
    doReturn(true).when(admin).isParent();
    doReturn(Collections.singleton("missing")).when(config).getParentFabrics();
    doReturn(Collections.emptyMap()).when(config).getChildDataCenterKafkaUrlMap();

    service.markOrphanRealTimeTopics();

    verify(admin, never()).getTopicManager();
  }

  @Test
  public void testParentRetriesOnNextPollWhenNoConfiguredTopicManagerCanInitialize() {
    TopicManager recovered = mock(TopicManager.class);
    String recoveringBroker = "recovering-kafka";
    String unavailableBroker = "unavailable-kafka";
    PubSubTopic orphan = topic("orphan_rt");
    doReturn(true).when(admin).isParent();
    doReturn(new LinkedHashSet<>(Arrays.asList("unavailable", "recovering"))).when(config).getParentFabrics();
    doReturn(Map.of("unavailable", unavailableBroker, "recovering", recoveringBroker)).when(config)
        .getChildDataCenterKafkaUrlMap();
    doThrow(new VeniceException("Broker unavailable")).when(admin).getTopicManager(unavailableBroker);
    doThrow(new VeniceException("Broker unavailable")).doReturn(recovered)
        .when(admin)
        .getTopicManager(recoveringBroker);
    doReturn(recoveringBroker).when(recovered).getPubSubClusterAddress();
    doReturn(Collections.singletonMap(orphan, Long.MAX_VALUE)).when(recovered).getAllTopicRetentions();
    doReturn(true).when(admin).isOrphanRealTimeTopic(orphan.getName());

    service.markOrphanRealTimeTopics();
    verify(recovered, never()).getAllTopicRetentions();

    service.markOrphanRealTimeTopics();

    verify(recovered).updateTopicRetention(orphan, DEPRECATED_RETENTION_MS);
    verify(admin, never()).getTopicManager();
  }

  @Test
  public void testParentWithoutConfiguredFabricsScansDefaultBroker() {
    doReturn(true).when(admin).isParent();
    doReturn(Collections.emptySet()).when(config).getParentFabrics();

    service.markOrphanRealTimeTopics();

    verify(topicManager).getAllTopicRetentions();
  }

  private PubSubTopic topic(String name) {
    return pubSubTopicRepository.getTopic(name);
  }
}
