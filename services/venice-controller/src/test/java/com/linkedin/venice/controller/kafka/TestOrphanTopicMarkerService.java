package com.linkedin.venice.controller.kafka;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.linkedin.venice.controller.Admin;
import com.linkedin.venice.controller.VeniceControllerMultiClusterConfig;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.helix.HelixReadOnlyStoreConfigRepository;
import com.linkedin.venice.meta.StoreConfig;
import com.linkedin.venice.pubsub.PubSubTopicRepository;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;


public class TestOrphanTopicMarkerService {
  private static final long DEPRECATED_RETENTION_MS = 1000L;

  private final PubSubTopicRepository pubSubTopicRepository = new PubSubTopicRepository();
  private Admin admin;
  private HelixReadOnlyStoreConfigRepository storeConfigRepository;
  private VeniceControllerMultiClusterConfig config;
  private TopicCleanupService topicCleanupService;
  private TopicManager topicManager;
  private OrphanTopicMarkerService service;

  @BeforeMethod
  public void setUp() {
    admin = mock(Admin.class);
    storeConfigRepository = mock(HelixReadOnlyStoreConfigRepository.class);
    doReturn(storeConfigRepository).when(admin).getStoreConfigRepo();
    doReturn(true).when(admin).isLeaderControllerOfControllerCluster();
    config = mock(VeniceControllerMultiClusterConfig.class);
    doReturn(10).when(config).getTopicCleanupMaxOrphanRTTopicsPerCycle();
    doReturn(DEPRECATED_RETENTION_MS).when(config).getDeprecatedRealTimeTopicRetentionMs();
    topicManager = mock(TopicManager.class);
    doReturn("local").when(topicManager).getPubSubClusterAddress();
    topicCleanupService = mock(TopicCleanupService.class);
    doReturn(Arrays.asList(topicManager)).when(topicCleanupService).getTopicManagersForCleanup();
    service = new OrphanTopicMarkerService(admin, config, topicCleanupService);
  }

  @Test
  public void testMarksOnlyUnusedNormalRetentionOrphansOnLeader() {
    PubSubTopic orphan = topic("orphan_rt");
    PubSubTopic inUseOrphan = topic("in_use_orphan_rt");
    PubSubTopic storeBacked = topic("existing_store_rt");
    PubSubTopic alreadyMarked = topic("marked_orphan_rt");
    PubSubTopic adminTopic = topic("venice_admin_orders_rt");
    Map<PubSubTopic, Long> retentions = new HashMap<>();
    retentions.put(orphan, Long.MAX_VALUE);
    retentions.put(inUseOrphan, Long.MAX_VALUE);
    retentions.put(storeBacked, Long.MAX_VALUE);
    retentions.put(alreadyMarked, DEPRECATED_RETENTION_MS);
    retentions.put(adminTopic, Long.MAX_VALUE);
    doReturn(retentions).when(topicManager).getAllTopicRetentions();
    doReturn(Optional.of(new StoreConfig(storeBacked.getStoreName()))).when(storeConfigRepository)
        .getStoreConfig(storeBacked.getStoreName());
    doReturn(true).when(admin).isTopicTruncatedBasedOnRetention(alreadyMarked.getName(), DEPRECATED_RETENTION_MS);
    doReturn(true).when(admin).isAdminTopic(adminTopic.getName());
    doReturn(true).when(admin).isRTTopicDeletionPermittedByAllControllers(Optional.empty(), orphan.getName());

    doReturn(false).when(admin).isLeaderControllerOfControllerCluster();
    service.markOrphanRealTimeTopics();
    verify(topicManager, never()).getAllTopicRetentions();

    doReturn(true).when(admin).isLeaderControllerOfControllerCluster();
    service.markOrphanRealTimeTopics();

    verify(topicManager).updateTopicRetention(orphan, DEPRECATED_RETENTION_MS);
    verify(topicManager, never()).updateTopicRetention(inUseOrphan, DEPRECATED_RETENTION_MS);
    verify(admin).isRTTopicDeletionPermittedByAllControllers(Optional.empty(), inUseOrphan.getName());
    for (PubSubTopic skipped: Arrays.asList(storeBacked, alreadyMarked, adminTopic)) {
      verify(admin, never()).isRTTopicDeletionPermittedByAllControllers(any(), eq(skipped.getName()));
    }
    verify(topicManager, never()).ensureTopicIsDeletedAndBlockWithRetry(any());
  }

  @Test
  public void testFailuresDoNotBlockOtherBackendsOrCandidates() {
    TopicManager failingTopicManager = mock(TopicManager.class);
    doThrow(new VeniceException("Broker unavailable")).when(failingTopicManager).getAllTopicRetentions();
    doReturn(Arrays.asList(failingTopicManager, topicManager)).when(topicCleanupService).getTopicManagersForCleanup();
    PubSubTopic failing = topic("failing_orphan_rt");
    PubSubTopic healthy = topic("healthy_orphan_rt");
    Map<PubSubTopic, Long> retentions = new HashMap<>();
    retentions.put(failing, Long.MAX_VALUE);
    retentions.put(healthy, Long.MAX_VALUE);
    doReturn(retentions).when(topicManager).getAllTopicRetentions();
    doThrow(new VeniceException("Region unavailable")).when(admin)
        .isRTTopicDeletionPermittedByAllControllers(Optional.empty(), failing.getName());
    doReturn(true).when(admin).isRTTopicDeletionPermittedByAllControllers(Optional.empty(), healthy.getName());

    service.markOrphanRealTimeTopics();

    verify(topicManager).updateTopicRetention(healthy, DEPRECATED_RETENTION_MS);
    verify(topicManager, never()).updateTopicRetention(failing, DEPRECATED_RETENTION_MS);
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

    service.markOrphanRealTimeTopics(topicManager);
    verify(admin).isRTTopicDeletionPermittedByAllControllers(any(), anyString());

    service.markOrphanRealTimeTopics(topicManager);
    verify(admin).isRTTopicDeletionPermittedByAllControllers(Optional.empty(), first.getName());
    verify(admin).isRTTopicDeletionPermittedByAllControllers(Optional.empty(), second.getName());
    verify(topicManager, never()).updateTopicRetention(any(), anyLong());
  }

  private PubSubTopic topic(String name) {
    return pubSubTopicRepository.getTopic(name);
  }
}
