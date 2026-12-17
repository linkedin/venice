package com.linkedin.venice.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.exceptions.ResourceStillExistsException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceRetriableException;
import com.linkedin.venice.helix.CachedReadOnlyStoreRepository;
import com.linkedin.venice.helix.HelixAdapterSerializer;
import com.linkedin.venice.helix.HelixReadOnlyStoreConfigRepository;
import com.linkedin.venice.helix.HelixStoreVersionAccessor;
import com.linkedin.venice.meta.BufferReplayPolicy;
import com.linkedin.venice.meta.HybridStoreConfigImpl;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.StoreConfig;
import com.linkedin.venice.meta.StoreGraveyard;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.meta.SystemStoreAttributesImpl;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionImpl;
import com.linkedin.venice.pubsub.PubSubTopicRepository;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.api.exceptions.PubSubClientException;
import com.linkedin.venice.pubsub.api.exceptions.PubSubTopicDoesNotExistException;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.utils.DataProviderUtils;
import com.linkedin.venice.utils.TestUtils;
import com.linkedin.venice.utils.Utils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.LongPredicate;
import org.apache.helix.AccessOption;
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.zookeeper.impl.client.ZkClient;
import org.mockito.MockedConstruction;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class TestRealTimeTopicDeletion {
  private static final String CLUSTER = "test-cluster";
  private static final String STORE = "test-store";
  private static final long RETENTION = TimeUnit.HOURS.toMillis(12);
  private static final PubSubTopicRepository TOPICS = new PubSubTopicRepository();
  private static final PubSubTopic RT = TOPICS.getTopic(STORE + "_rt_v1");

  private VeniceHelixAdmin admin;
  private VeniceControllerMultiClusterConfig config;
  private TopicManager local;
  private ZkClient zkClient;

  @BeforeMethod
  public void setUp() {
    admin = mock(VeniceHelixAdmin.class);
    config = mock(VeniceControllerMultiClusterConfig.class);
    local = mock(TopicManager.class);
    doReturn(config).when(admin).getMultiClusterConfigs();
    doReturn(local).when(admin).getTopicManager();
    doReturn(true).when(admin).isLeaderControllerFor(CLUSTER);
    doCallRealMethod().when(admin).checkControllerLeadershipFor(CLUSTER);
    doCallRealMethod().when(admin).cleanupRealTimeTopicsForStoreDeletion(anyString(), anyString(), anyBoolean());
    doReturn(RETENTION).when(config).getDeprecatedRealTimeTopicRetentionMs();
    doReturn(Collections.singleton(RT)).when(local).listTopics();
    doReturn(false, true).when(local).isTopicTruncated(eq(RT), any(LongPredicate.class));
    zkClient = mock(ZkClient.class);
    doReturn(Collections.singleton(CLUSTER)).when(config).getClusters();
    doReturn(mock(HelixReadOnlyStoreConfigRepository.class)).when(admin).getStoreConfigRepo();
    doReturn(zkClient).when(admin).getZkClient();
    doReturn(Arrays.asList(CLUSTER, "unled-cluster")).when(zkClient).getChildren("/");
    doCallRealMethod().when(admin).isOrphanRealTimeTopic(anyString());
  }

  @Test
  public void testAlreadyMarkedAndAbsentTopicsAreSuccessful() {
    doReturn(true).when(local).isTopicTruncated(eq(RT), any(LongPredicate.class));
    admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false);
    verify(local, never()).updateTopicRetention(RT, RETENTION);

    doReturn(false, true).when(local).isTopicTruncated(eq(RT), any(LongPredicate.class));
    doReturn(false).when(local).updateTopicRetention(RT, RETENTION);
    admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false);

    doReturn(false).when(local).isTopicTruncated(eq(RT), any(LongPredicate.class));
    doThrow(new PubSubTopicDoesNotExistException(RT)).when(local).updateTopicRetention(RT, RETENTION);
    admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false);
  }

  @Test
  public void testUnconfirmedRetentionIsRetried() {
    doReturn(true).when(local).updateTopicRetention(RT, RETENTION);
    doReturn(false).when(local).isTopicTruncated(eq(RT), any(LongPredicate.class));
    VeniceRetriableException failure = expectThrows(
        VeniceRetriableException.class,
        () -> admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false));
    assertEquals(failure.getSuppressed().length, 1);

    doReturn(true).when(local).isTopicTruncated(eq(RT), any(LongPredicate.class));
    admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false);
  }

  @Test
  public void testReadbackFailureIsNotTreatedAsAbsence() {
    doReturn(false).doThrow(new PubSubClientException("Cannot read retention"))
        .when(local)
        .isTopicTruncated(eq(RT), any(LongPredicate.class));
    expectThrows(
        VeniceRetriableException.class,
        () -> admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false));
    verify(local).updateTopicRetention(RT, RETENTION);
  }

  @Test
  public void testOnlyExactStoreRealTimeTopicsAreMarked() {
    PubSubTopic separate = TOPICS.getTopic(STORE + "_rt_v2_sep");
    PubSubTopic similarStore = TOPICS.getTopic(STORE + "-other_rt");
    PubSubTopic systemStore = TOPICS.getTopic("venice_system_store_meta_store_" + STORE + "_rt");
    PubSubTopic version = TOPICS.getTopic(STORE + "_v1");
    doReturn(new LinkedHashSet<>(Arrays.asList(RT, separate, similarStore, systemStore, version))).when(local)
        .listTopics();
    doReturn(false, true).when(local).isTopicTruncated(eq(separate), any(LongPredicate.class));

    admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false);

    verify(local).updateTopicRetention(RT, RETENTION);
    verify(local).updateTopicRetention(separate, RETENTION);
    verify(local, never()).updateTopicRetention(similarStore, RETENTION);
    verify(local, never()).updateTopicRetention(systemStore, RETENTION);
    verify(local, never()).updateTopicRetention(version, RETENTION);
  }

  @Test
  public void testParentMarksEveryFabricBeforeWaiting() {
    TopicManager first = mock(TopicManager.class);
    TopicManager second = mock(TopicManager.class);
    configureParent(first, second);
    doReturn(Collections.singleton(RT)).when(first).listTopics();
    doReturn(Collections.singleton(RT)).when(second).listTopics();
    doReturn(false, true).when(first).isTopicTruncated(eq(RT), any(LongPredicate.class));
    doReturn(false, true).when(second).isTopicTruncated(eq(RT), any(LongPredicate.class));

    expectThrows(
        VeniceRetriableException.class,
        () -> admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, true));

    verify(first).updateTopicRetention(RT, RETENTION);
    verify(second).updateTopicRetention(RT, RETENTION);
    verify(local, never()).containsTopic(any());
    verify(local, never()).listTopics();
  }

  @Test
  public void testRemoteOnlyParentTopicIsMarked() {
    TopicManager first = mock(TopicManager.class);
    TopicManager second = mock(TopicManager.class);
    configureParent(first, second);
    doReturn(Collections.singleton(RT)).when(second).listTopics();
    doReturn(false, true).when(second).isTopicTruncated(eq(RT), any(LongPredicate.class));

    admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false);

    verify(second).updateTopicRetention(RT, RETENTION);
    verify(first, never()).updateTopicRetention(any(), anyLong());
    verify(local, never()).containsTopic(any());
  }

  @Test
  public void testFabricListingFailureDoesNotSkipOtherFabrics() {
    TopicManager first = mock(TopicManager.class);
    TopicManager second = mock(TopicManager.class);
    configureParent(first, second);
    doThrow(new PubSubClientException("Broker unavailable")).when(first).listTopics();
    doReturn(Collections.singleton(RT)).when(second).listTopics();
    doReturn(false, true).when(second).isTopicTruncated(eq(RT), any(LongPredicate.class));

    expectThrows(
        VeniceRetriableException.class,
        () -> admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false));
    verify(second).updateTopicRetention(RT, RETENTION);
  }

  @Test
  public void testMissingParentFabricConfigurationFails() {
    doReturn(true).when(admin).isParent();
    doReturn(Collections.singleton("missing")).when(config).getParentFabrics();

    expectThrows(VeniceException.class, () -> admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false));
    verify(local, never()).updateTopicRetention(any(), anyLong());
  }

  @Test
  public void testParentWithoutFabricListUsesLocalCluster() {
    doReturn(true).when(admin).isParent();
    admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false);
    verify(local).updateTopicRetention(RT, RETENTION);
  }

  @Test
  public void testParentGraveyardRemovalWaitsForRealTimeTopicsInEveryParentFabric() {
    TopicManager first = mock(TopicManager.class);
    TopicManager second = mock(TopicManager.class);
    configureParent(first, second);
    doReturn("first-kafka").when(local).getPubSubClusterAddress();
    doReturn("first-kafka").when(first).getPubSubClusterAddress();
    doReturn("second-kafka").when(second).getPubSubClusterAddress();
    doReturn(Collections.emptySet()).when(local).listTopics();
    doReturn(Collections.singleton(RT)).when(second).listTopics();
    VeniceParentHelixAdmin parent = mock(VeniceParentHelixAdmin.class);
    StoreGraveyard graveyard = mock(StoreGraveyard.class);
    doReturn(admin).when(parent).getVeniceHelixAdmin();
    doReturn(graveyard).when(parent).getStoreGraveyard();
    doCallRealMethod().when(parent).removeStoreFromGraveyard(CLUSTER, STORE);
    doCallRealMethod().when(admin).checkKafkaTopicAndHelixResource(CLUSTER, STORE, true, false, false);
    doCallRealMethod().when(admin).checkRealTimeTopicsDeletedInParentFabrics(STORE);

    expectThrows(ResourceStillExistsException.class, () -> parent.removeStoreFromGraveyard(CLUSTER, STORE));
    verify(graveyard, never()).removeStoreFromGraveyard(anyString(), anyString());
    verify(first, never()).listTopics();

    doReturn(Collections.emptySet()).when(second).listTopics();
    parent.removeStoreFromGraveyard(CLUSTER, STORE);
    verify(graveyard).removeStoreFromGraveyard(CLUSTER, STORE);
  }

  @Test
  public void testLeadershipLossStopsFurtherMutations() {
    PubSubTopic second = TOPICS.getTopic(STORE + "_rt_v2");
    doReturn(new LinkedHashSet<>(Arrays.asList(RT, second))).when(local).listTopics();
    doAnswer(invocation -> {
      doReturn(false).when(admin).isLeaderControllerFor(CLUSTER);
      return true;
    }).when(local).updateTopicRetention(RT, RETENTION);

    expectThrows(VeniceException.class, () -> admin.cleanupRealTimeTopicsForStoreDeletion(CLUSTER, STORE, false));
    verify(local, never()).updateTopicRetention(second, RETENTION);
  }

  @DataProvider
  public Object[][] parentDeletionStates() {
    return new Object[][] { { false, CLUSTER, false }, { true, "another-cluster", false }, { true, CLUSTER, true } };
  }

  @Test(dataProvider = "parentDeletionStates")
  public void testParentRequiresOwnedDeletion(boolean deleting, String owningCluster, boolean allowed) {
    VeniceParentHelixAdmin parent = parentWithStoreConfig(deleting, owningCluster);
    doReturn(true).when(admin).isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName());

    assertEquals(parent.isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName()), allowed);
    verify(admin, never()).getStore(anyString(), anyString());
    if (!allowed) {
      verify(admin, never()).isRTTopicDeletionPermittedByAllControllers(anyString(), anyString());
    }
  }

  @Test
  public void testParentRequiresCrossFabricEligibility() {
    VeniceParentHelixAdmin parent = parentWithStoreConfig(true, CLUSTER);
    doReturn(false).when(admin).isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName());
    assertFalse(parent.isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName()));

    doReturn(true).when(admin).isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName());
    assertTrue(parent.isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName()));
  }

  @Test
  public void testCrossFabricEligibilityPreservesHybridToBatchProtection() {
    ControllerClient client = mock(ControllerClient.class);
    doReturn(Collections.singletonMap("child", client)).when(admin).getControllerClientMap(CLUSTER);
    doCallRealMethod().when(admin).isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName());
    StoreInfo store = new StoreInfo();
    Version hybrid = new VersionImpl(STORE, 1, "hybrid-push");
    hybrid.setHybridStoreConfig(new HybridStoreConfigImpl(10, 10, -1, BufferReplayPolicy.REWIND_FROM_EOP));
    store.setVersions(Arrays.asList(hybrid, new VersionImpl(STORE, 2, "batch-push")));
    StoreResponse response = new StoreResponse();
    response.setStore(store);
    doReturn(response).when(client).getStore(STORE);

    assertFalse(admin.isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName()));
    store
        .setVersions(Arrays.asList(new VersionImpl(STORE, 2, "batch-push"), new VersionImpl(STORE, 3, "batch-push-2")));
    assertTrue(admin.isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName()));

    doThrow(new VeniceException("Controller unavailable")).when(client).getStore(STORE);
    assertFalse(admin.isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName()));
    StoreResponse error = new StoreResponse();
    error.setError("Failed to read metadata");
    doReturn(error).when(client).getStore(STORE);
    assertFalse(admin.isRTTopicDeletionPermittedByAllControllers(CLUSTER, RT.getName()));
    verify(zkClient, never()).getChildren("/");
  }

  @Test
  public void testOrphanRejectsLiveLocalReference() {
    recordDeletedStore();
    Store referencingStore = TestUtils.createTestStore("custom-rt-owner", "owner", 1);
    referencingStore.setHybridStoreConfig(hybridConfig(RT.getName()));
    doReturn(true).when(zkClient).exists("/" + CLUSTER + "/Stores");
    doReturn(Collections.singletonList(referencingStore.getName())).when(zkClient)
        .getChildren("/" + CLUSTER + "/Stores");
    try (MockedConstruction<CachedReadOnlyStoreRepository> repositories =
        mockConstruction(CachedReadOnlyStoreRepository.class, (repository, context) -> {
          doReturn(Collections.singletonList(referencingStore)).when(repository).getAllStores();
        });
        MockedConstruction<HelixStoreVersionAccessor> versions = mockConstruction(HelixStoreVersionAccessor.class)) {
      assertFalse(admin.isOrphanRealTimeTopic(RT.getName()));
    }
  }

  @Test
  public void testOrphanRequiresGraveyardOwnershipAndNoLocalMetadata() {
    doReturn(mock(StoreGraveyard.class)).when(admin).getStoreGraveyard();
    assertFalse(admin.isOrphanRealTimeTopic(RT.getName()), "No deleted store owns the topic");

    Store deletedStore = recordDeletedStore();
    deletedStore.setLargestUsedRTVersionNumber(0);
    assertFalse(admin.isOrphanRealTimeTopic(RT.getName()), "The deleted store never used this RT version");

    deletedStore.setLargestUsedRTVersionNumber(1);
    assertTrue(admin.isOrphanRealTimeTopic(RT.getName()));
    String metaStoreRt = Utils.composeRealTimeTopic(VeniceSystemStoreType.META_STORE.getSystemStoreName(STORE));
    assertFalse(admin.isOrphanRealTimeTopic(metaStoreRt), "The deleted store had no meta store");
    deletedStore.putSystemStore(VeniceSystemStoreType.META_STORE, new SystemStoreAttributesImpl());
    assertTrue(admin.isOrphanRealTimeTopic(metaStoreRt));

    doReturn(true).when(zkClient).exists("/storeConfigs/" + STORE);
    assertFalse(admin.isOrphanRealTimeTopic(RT.getName()), "StoreConfig still exists in ZK");
    doReturn(false).when(zkClient).exists("/storeConfigs/" + STORE);
    doReturn(true).when(zkClient).exists("/" + CLUSTER + "/Stores/" + STORE);
    assertFalse(admin.isOrphanRealTimeTopic(RT.getName()), "Store znode still exists");
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testOrphanRejectsIncompleteLocalMetadataSnapshot(boolean missingStore) {
    recordDeletedStore();
    doReturn(true).when(zkClient).exists("/unled-cluster/Stores");
    doReturn(Collections.singletonList("unread-store")).when(zkClient).getChildren("/unled-cluster/Stores");
    try (MockedConstruction<CachedReadOnlyStoreRepository> repositories =
        mockConstruction(CachedReadOnlyStoreRepository.class, (repository, context) -> {
          if (!missingStore) {
            doReturn(Collections.singletonList(TestUtils.createTestStore("unread-store", "owner", 1))).when(repository)
                .getAllStores();
          }
        });
        MockedConstruction<HelixStoreVersionAccessor> versions =
            mockConstruction(HelixStoreVersionAccessor.class, (accessor, context) -> {
              doReturn(Collections.singletonList("1")).when(accessor).getVersionNumbersForStore("unread-store");
            })) {
      expectThrows(VeniceException.class, () -> admin.isOrphanRealTimeTopic(RT.getName()));
      verify(repositories.constructed().get(0)).refresh();
    }
  }

  @Test
  public void testOrphanSkipsCandidateAfterOnePartialSplitVersionRead() {
    recordDeletedStore();
    String storeRoot = "/" + CLUSTER + "/Stores";
    Store liveStore = TestUtils.createTestStore("other-store", "owner", 1);
    Version liveVersion = new VersionImpl(liveStore.getName(), 1, "push-1");
    String versionsPath = storeRoot + "/" + liveStore.getName() + "/versions";
    doReturn(true).when(zkClient).exists(storeRoot);
    doReturn(new HelixAdapterSerializer()).when(admin).getAdapterSerializer();
    try (MockedConstruction<ZkBaseDataAccessor> accessors =
        mockConstruction(ZkBaseDataAccessor.class, (accessor, context) -> {
          doReturn(new ArrayList<>(Collections.singletonList(liveStore))).when(accessor)
              .getChildren(storeRoot, null, AccessOption.PERSISTENT);
          doReturn(true).when(accessor).exists(versionsPath, AccessOption.PERSISTENT);
          doReturn(Collections.singletonList("1")).when(accessor).getChildNames(versionsPath, AccessOption.PERSISTENT);
          doReturn(Collections.emptyList(), new ArrayList<>(Collections.singletonList(liveVersion))).when(accessor)
              .getChildren(versionsPath, null, AccessOption.PERSISTENT);
        })) {
      expectThrows(VeniceException.class, () -> admin.isOrphanRealTimeTopic(RT.getName()));
      verify(accessors.constructed().get(1)).getChildren(versionsPath, null, AccessOption.PERSISTENT);
    }
  }

  private Store recordDeletedStore() {
    Store deletedStore = TestUtils.createTestStore(STORE, "owner", 1);
    deletedStore.setLargestUsedRTVersionNumber(1);
    StoreGraveyard graveyard = mock(StoreGraveyard.class);
    doReturn(graveyard).when(admin).getStoreGraveyard();
    doReturn(deletedStore).when(graveyard).getStoreFromGraveyard(CLUSTER, STORE, null);
    return deletedStore;
  }

  private HybridStoreConfigImpl hybridConfig(String realTimeTopic) {
    HybridStoreConfigImpl hybrid = new HybridStoreConfigImpl(10, 10, -1, BufferReplayPolicy.REWIND_FROM_EOP);
    hybrid.setRealTimeTopicName(realTimeTopic);
    return hybrid;
  }

  private void configureParent(TopicManager first, TopicManager second) {
    doReturn(true).when(admin).isParent();
    doReturn(new LinkedHashSet<>(Arrays.asList("first", "second"))).when(config).getParentFabrics();
    Map<String, String> addresses = new HashMap<>();
    addresses.put("first", "first-kafka");
    addresses.put("second", "second-kafka");
    doReturn(addresses).when(config).getChildDataCenterKafkaUrlMap();
    doReturn(first).when(admin).getTopicManager("first-kafka");
    doReturn(second).when(admin).getTopicManager("second-kafka");
  }

  private VeniceParentHelixAdmin parentWithStoreConfig(boolean deleting, String owningCluster) {
    VeniceParentHelixAdmin parent = mock(VeniceParentHelixAdmin.class);
    HelixReadOnlyStoreConfigRepository repository = mock(HelixReadOnlyStoreConfigRepository.class);
    StoreConfig storeConfig = new StoreConfig(STORE);
    storeConfig.setCluster(owningCluster);
    storeConfig.setDeleting(deleting);
    doReturn(repository).when(parent).getStoreConfigRepo();
    doReturn(Optional.of(storeConfig)).when(repository).getStoreConfig(STORE);
    doReturn(admin).when(parent).getVeniceHelixAdmin();
    doCallRealMethod().when(parent).isRTTopicDeletionPermittedByAllControllers(anyString(), anyString());
    return parent;
  }
}
