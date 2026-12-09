package com.linkedin.venice.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.controllerapi.AdminTopicMetadataResponse;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.ControllerResponse;
import com.linkedin.venice.controllerapi.PubSubTopicConfigResponse;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.controllerapi.SystemStoreHeartbeatResponse;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.exceptions.MetaSystemStoreDisabledException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionImpl;
import com.linkedin.venice.meta.VersionStatus;
import com.linkedin.venice.schema.SchemaEntry;
import com.linkedin.venice.utils.TestUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class MetaStoreRecoveryTest {
  private static final String CLUSTER = "cluster";
  private static final String STORE = "recovered-store";
  private static final String META = VeniceSystemStoreType.META_STORE.getSystemStoreName(STORE);
  private static final String PARENT = "parent";

  @DataProvider(name = "scopes")
  public Object[][] scopes() {
    return new Object[][] { { null }, { "east" }, { PARENT }, { PARENT + ",east" } };
  }

  @Test(dataProvider = "scopes")
  public void testRecoveryDrainsSelectedRegionsAndRetriesOnePersistedPush(String filter) {
    Fixture fixture = new Fixture();
    Set<String> selected = filter == null
        ? new HashSet<>(Arrays.asList(PARENT, "east", "west"))
        : new HashSet<>(Arrays.asList(filter.split(",")));
    if (!selected.contains(PARENT)) {
      fixture.regular.setStoreMetaSystemStoreExplicitlyDisabled(false);
      fixture.regular.setStoreMetaSystemStoreEnabled(true);
    }
    UpdateStoreQueryParams params = request(filter);

    fixture.recovery.recover(CLUSTER, STORE, params);

    assertEquals(fixture.updates, Arrays.asList(true, false));
    assertFalse(fixture.regular.isStoreMetaSystemStoreExplicitlyDisabled());
    for (String region: fixture.children.keySet()) {
      assertEquals(
          fixture.regularByRegion.get(region).isStoreMetaSystemStoreExplicitlyDisabled(),
          !selected.contains(region));
      assertEquals(fixture.regularByRegion.get(region).isStoreMetaSystemStoreEnabled(), selected.contains(region));
    }
    int allocations = selected.equals(Collections.singleton(PARENT)) ? 0 : 1;
    assertEquals(fixture.allocations.get(), allocations);
    if (allocations != 0) {
      assertEquals(fixture.meta.getLargestUsedVersionNumber(), 492);
      assertEquals(fixture.meta.getVersion(492).getPushJobId(), MetaStoreRecovery.PUSH_ID_PREFIX + 12);
      assertEquals(fixture.lastSource, selected.contains("east") ? "east" : "west");
      fixture.recovery.recover(CLUSTER, STORE, params);
      assertEquals(fixture.allocations.get(), 1, "command retry must not allocate another empty push");
      assertEquals(fixture.endOfPushWrites.get(), 1, "an already ONLINE retry must not resend SOP/EOP");
      assertEquals(fixture.updates, Arrays.asList(true, false, false));
    }
  }

  @Test
  public void testPendingBarrierAndPartialPropagationCannotStartRecoveryPush() {
    for (boolean partialClear: new boolean[] { false, true }) {
      Fixture fixture = new Fixture();
      fixture.pendingBarrier = !partialClear;
      fixture.partialClear = partialClear;

      expectThrows(VeniceException.class, () -> fixture.recovery.recover(CLUSTER, STORE, request(null)));

      assertEquals(fixture.allocations.get(), 0);
      assertTrue(fixture.regularByRegion.get("west").isStoreMetaSystemStoreExplicitlyDisabled());
      assertEquals(fixture.updates, partialClear ? Arrays.asList(true, false) : Collections.singletonList(true));
    }
  }

  @Test
  public void testUnavailableSourceAndMissingParentScopeFailBeforeChangingIntent() {
    Fixture missingParent = new Fixture();
    expectThrows(VeniceException.class, () -> missingParent.recovery.recover(CLUSTER, STORE, request("east")));
    assertTrue(missingParent.updates.isEmpty());

    Fixture unavailable = new Fixture();
    StoreResponse error = new StoreResponse();
    error.setError("authoritative metadata unavailable");
    doReturn(error).when(unavailable.children.get("west")).getStore(STORE);
    expectThrows(VeniceException.class, () -> unavailable.recovery.recover(CLUSTER, STORE, request(null)));
    assertTrue(unavailable.updates.isEmpty());

    Fixture missingSchema = new Fixture();
    doReturn(Collections.emptyList()).when(missingSchema.parent).getValueSchemas(CLUSTER, STORE);
    expectThrows(VeniceException.class, () -> missingSchema.recovery.recover(CLUSTER, STORE, request(null)));
    assertTrue(missingSchema.updates.isEmpty());
  }

  @Test
  public void testInvalidScopeAndFullConfigFalseAreNotRecovery() {
    Fixture fixture = new Fixture();
    for (String filter: new String[] { "", "unknown" }) {
      expectThrows(VeniceException.class, () -> fixture.recovery.recover(CLUSTER, STORE, request(filter)));
    }
    expectThrows(
        VeniceException.class,
        () -> fixture.recovery.recover(CLUSTER, STORE, request(null).setReplicateAllConfigs(true)));
    assertTrue(fixture.updates.isEmpty());
  }

  @Test
  public void testMissingMetadataReadIsPartialAndRetryResumesWithoutAnotherAllocation() {
    Fixture fixture = new Fixture();
    fixture.readable = false;

    expectThrows(VeniceException.class, () -> fixture.recovery.recover(CLUSTER, STORE, request(null)));

    assertEquals(fixture.allocations.get(), 1);
    assertFalse(fixture.regularByRegion.get("east").isStoreMetaSystemStoreExplicitlyDisabled());
    assertEquals(fixture.metaByRegion.get("east").getCurrentVersion(), 492);
    fixture.readable = true;
    fixture.recovery.recover(CLUSTER, STORE, request(null));
    assertEquals(fixture.allocations.get(), 1);
  }

  @Test
  public void testFailedPushIsNotSuccessAndRetryDoesNotCreateUnboundedVersions() {
    Fixture fixture = new Fixture();
    fixture.failPush = true;

    expectThrows(VeniceException.class, () -> fixture.recovery.recover(CLUSTER, STORE, request(null)));
    expectThrows(VeniceException.class, () -> fixture.recovery.recover(CLUSTER, STORE, request(null)));

    assertEquals(fixture.allocations.get(), 1);
    assertEquals(fixture.meta.getVersion(492).getStatus(), VersionStatus.ERROR);
  }

  @Test
  public void testMatchingVersionNumberFromAnotherPushCannotBeReportedRecovered() {
    Fixture fixture = new Fixture();
    fixture.wrongPushIdentity = true;
    VeniceException failure =
        expectThrows(VeniceException.class, () -> fixture.recovery.recover(CLUSTER, STORE, request(null)));
    assertTrue(failure.getMessage().contains("different push owns"));
    assertEquals(fixture.allocations.get(), 1);
    assertFalse(fixture.regularByRegion.get("east").isStoreMetaSystemStoreExplicitlyDisabled());
    assertEquals(fixture.metaByRegion.get("east").getCurrentVersion(), 492);
  }

  @Test
  public void testIncompleteRetryRejectsRetiredImmutableSourceBeforeResendingCreation() {
    Fixture fixture = new Fixture();
    fixture.regular.setStoreMetaSystemStoreExplicitlyDisabled(false);
    fixture.regularByRegion.get("west").setStoreMetaSystemStoreExplicitlyDisabled(false);
    fixture.meta.setNativeReplicationSourceFabric("east");
    Version allocated = new VersionImpl(META, 492, MetaStoreRecovery.PUSH_ID_PREFIX + "original");
    fixture.meta.addVersion(allocated);
    org.mockito.Mockito.doThrow(new MetaSystemStoreDisabledException(META))
        .when(fixture.parent)
        .checkMetaSystemStoreVersionSource(eq(CLUSTER), eq(META), any());

    expectThrows(
        MetaSystemStoreDisabledException.class,
        () -> fixture.recovery.recover(CLUSTER, STORE, request("west")));

    assertEquals(fixture.meta.getLargestUsedVersionNumber(), 492);
    assertEquals(fixture.meta.getVersions().size(), 1);
    assertEquals(fixture.allocations.get(), 0);
    assertEquals(fixture.endOfPushWrites.get(), 0);
    assertTrue(fixture.metaByRegion.get("west").getVersions().isEmpty());
    org.mockito.Mockito.verify(fixture.parent, org.mockito.Mockito.never())
        .sendAddVersionAdminMessage(
            anyString(),
            anyString(),
            anyString(),
            any(),
            anyInt(),
            any(),
            any(),
            anyInt(),
            anyInt());
  }

  private static UpdateStoreQueryParams request(String filter) {
    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setDisableMetaStore(false);
    if (filter != null) {
      params.setRegionsFilter(filter);
    }
    return params;
  }

  @Test
  public void testOnlineRetryDoesNotWriteToAnOriginalSourceThatWasSubsequentlyDisabled() {
    Fixture fixture = new Fixture();
    fixture.recovery.recover(CLUSTER, STORE, request(null));
    fixture.regularByRegion.get("east").setStoreMetaSystemStoreExplicitlyDisabled(true);
    fixture.regularByRegion.get("east").setStoreMetaSystemStoreEnabled(false);
    org.mockito.Mockito.clearInvocations(fixture.children.get("east"));
    org.mockito.Mockito.doThrow(new VeniceException("disabled original source must not be queried"))
        .when(fixture.children.get("east"))
        .getStore(anyString());

    fixture.recovery.recover(CLUSTER, STORE, request("west"));

    assertEquals(fixture.allocations.get(), 1);
    assertEquals(fixture.endOfPushWrites.get(), 1);
    assertTrue(fixture.regularByRegion.get("east").isStoreMetaSystemStoreExplicitlyDisabled());
    org.mockito.Mockito.verifyNoInteractions(fixture.children.get("east"));
  }

  /** The transport is covered separately; this fixture models authoritative state and persisted FIFO checkpoints. */
  private static final class Fixture {
    final VeniceParentHelixAdmin parent = mock(VeniceParentHelixAdmin.class);
    final VeniceHelixAdmin local = mock(VeniceHelixAdmin.class);
    final Store regular = store(STORE);
    final Store meta = store(META);
    final Map<String, ControllerClient> children = new LinkedHashMap<>();
    final Map<String, Store> regularByRegion = new LinkedHashMap<>();
    final Map<String, Store> metaByRegion = new LinkedHashMap<>();
    final Map<String, Long> childCheckpoints = new HashMap<>();
    final Map<String, Long> parentCheckpoint = new HashMap<>();
    final Map<String, Long> heartbeats = new HashMap<>();
    final AtomicLong execution = new AtomicLong(10);
    final AtomicInteger allocations = new AtomicInteger();
    final AtomicInteger endOfPushWrites = new AtomicInteger();
    final List<Boolean> updates = new ArrayList<>();
    final MetaStoreRecovery recovery = spy(new MetaStoreRecovery(parent, 1));
    boolean pendingBarrier;
    boolean partialClear;
    boolean readable = true;
    boolean failPush;
    boolean wrongPushIdentity;
    String lastSource;
    Set<String> lastTargets;
    Version lastVersion;

    Fixture() {
      meta.setLargestUsedVersionNumber(491);
      doReturn(local).when(parent).getVeniceHelixAdmin();
      doReturn(regular).when(parent).getStore(CLUSTER, STORE);
      doReturn(meta).when(parent).getStore(CLUSTER, META);
      doReturn(new SchemaEntry(1, "\"string\"")).when(parent).getKeySchema(CLUSTER, STORE);
      doReturn(Collections.singletonList(new SchemaEntry(1, "\"string\""))).when(parent)
          .getValueSchemas(CLUSTER, STORE);
      doReturn(1).when(parent).calculateNumberOfPartitions(CLUSTER, META);
      doReturn(1).when(parent).getReplicationFactor(CLUSTER, META);
      VeniceControllerMultiClusterConfig config = mock(VeniceControllerMultiClusterConfig.class);
      doReturn(PARENT).when(config).getRegionName();
      doReturn(config).when(local).getMultiClusterConfigs();
      doReturn(children).when(local).getControllerClientMap(CLUSTER);
      ExecutionIdAccessor checkpoints = mock(ExecutionIdAccessor.class);
      doReturn(parentCheckpoint).when(checkpoints).getLastSucceededExecutionIdMap(CLUSTER);
      doReturn(checkpoints).when(local).getExecutionIdAccessor();
      doAnswer(invocation -> {
        regular.setStoreMetaSystemStoreEnabled(true);
        return null;
      }).when(local).setUpMetaStoreAndMayProduceSnapshot(CLUSTER, STORE);
      for (String region: Arrays.asList("east", "west")) {
        ControllerClient client = mock(ControllerClient.class);
        children.put(region, client);
        regularByRegion.put(region, store(STORE));
        Store childMeta = store(META);
        childMeta.setLargestUsedVersionNumber(491);
        metaByRegion.put(region, childMeta);
        doAnswer(invocation -> response(regularByRegion.get(region))).when(client).getStore(STORE);
        doAnswer(invocation -> response(metaByRegion.get(region))).when(client).getStore(META);
        doAnswer(invocation -> {
          AdminTopicMetadataResponse response = new AdminTopicMetadataResponse();
          response.setExecutionId(childCheckpoints.getOrDefault(region, -1L));
          return response;
        }).when(client).getAdminTopicMetadata(any());
        doAnswer(invocation -> {
          heartbeats.put(region, invocation.getArgument(1));
          return new ControllerResponse();
        }).when(client).sendHeartbeatToSystemStore(eq(META), anyLong());
        doAnswer(invocation -> {
          SystemStoreHeartbeatResponse response = new SystemStoreHeartbeatResponse();
          response.setHeartbeatTimestamp(readable ? heartbeats.getOrDefault(region, -1L) : -1L);
          return response;
        }).when(client).getHeartbeatFromSystemStore(META);
        PubSubTopicConfigResponse topic = new PubSubTopicConfigResponse();
        topic.setTopicConfigsResponse("{}");
        doReturn(topic).when(client).getKafkaTopicConfigs(anyString());
      }
      doAnswer(invocation -> {
        UpdateStoreQueryParams params = invocation.getArgument(2);
        boolean disabled = params.disableMetaStore().get();
        updates.add(disabled);
        Set<String> selected = params.getRegionsFilter()
            .map(value -> new HashSet<>(Arrays.asList(value.split(","))))
            .orElse(new HashSet<>(Arrays.asList(PARENT, "east", "west")));
        long id = execution.incrementAndGet();
        if (selected.contains(PARENT)) {
          apply(regular, disabled);
          parentCheckpoint.put(STORE, id);
        }
        for (String region: children.keySet()) {
          if (selected.contains(region) && !(region.equals("west") && (!disabled && partialClear))) {
            apply(regularByRegion.get(region), disabled);
            if (!pendingBarrier) {
              childCheckpoints.put(region, id);
            }
          }
        }
        return id;
      }).when(recovery).update(eq(CLUSTER), eq(STORE), any());
      doAnswer(invocation -> {
        if (!invocation.getArgument(1, BooleanSupplier.class).getAsBoolean()) {
          throw new VeniceException("Metadata recovery is incomplete: pending " + invocation.getArgument(0));
        }
        return null;
      }).when(recovery).await(anyString(), any());
      doAnswer(invocation -> {
        int number = invocation.getArgument(3);
        lastVersion = meta.getVersion(number);
        lastSource = invocation.<java.util.Optional<String>>getArgument(10).get();
        lastTargets = new HashSet<>(Arrays.asList(invocation.<String>getArgument(15).split(",")));
        if (lastVersion == null) {
          allocations.incrementAndGet();
          lastVersion = new VersionImpl(META, number, invocation.getArgument(2));
          lastVersion.setPartitionCount(1);
          meta.addVersion(lastVersion);
          materialize();
        }
        return lastVersion;
      }).when(parent)
          .addVersionAndTopicOnly(
              anyString(),
              anyString(),
              anyString(),
              anyInt(),
              anyInt(),
              anyInt(),
              any(),
              anyBoolean(),
              anyBoolean(),
              any(),
              any(),
              anyLong(),
              anyLong(),
              any(),
              anyBoolean(),
              any(),
              anyInt(),
              anyInt(),
              anyInt(),
              anyBoolean());
      doAnswer(invocation -> {
        materialize();
        return null;
      }).when(parent)
          .sendAddVersionAdminMessage(
              anyString(),
              anyString(),
              anyString(),
              any(),
              anyInt(),
              any(),
              any(),
              anyInt(),
              anyInt());
      doAnswer(invocation -> {
        endOfPushWrites.incrementAndGet();
        meta.updateVersionStatus(lastVersion.getNumber(), failPush ? VersionStatus.ERROR : VersionStatus.ONLINE);
        lastVersion = meta.getVersion(lastVersion.getNumber());
        for (String region: children.keySet()) {
          if (lastTargets.contains(region)) {
            Version version = metaByRegion.get(region).getVersion(lastVersion.getNumber());
            metaByRegion.get(region).updateVersionStatus(version.getNumber(), lastVersion.getStatus());
            if (!failPush) {
              metaByRegion.get(region).setCurrentVersion(version.getNumber());
            }
          }
        }
        return null;
      }).when(parent).writeEndOfPush(eq(CLUSTER), eq(META), anyInt(), eq(true));
    }

    private void materialize() {
      long id = execution.incrementAndGet();
      parentCheckpoint.put(STORE, id);
      regular.setStoreMetaSystemStoreEnabled(true);
      for (String region: children.keySet()) {
        if (lastTargets.contains(region)) {
          Store childMeta = metaByRegion.get(region);
          if (childMeta.getVersion(lastVersion.getNumber()) == null) {
            childMeta.addVersion(
                wrongPushIdentity
                    ? new VersionImpl(META, lastVersion.getNumber(), "another-push")
                    : lastVersion.cloneVersion());
          }
          regularByRegion.get(region).setStoreMetaSystemStoreEnabled(true);
          childCheckpoints.put(region, id);
        }
      }
    }

    private static Store store(String name) {
      Store store = TestUtils.createTestStore(name, "owner", 1L);
      store.setStoreMetaSystemStoreExplicitlyDisabled(true);
      return store;
    }

    private static StoreResponse response(Store store) {
      StoreResponse response = new StoreResponse();
      response.setStore(StoreInfo.fromStore(store));
      return response;
    }

    private static void apply(Store store, boolean disabled) {
      store.setStoreMetaSystemStoreExplicitlyDisabled(disabled);
      if (disabled) {
        store.setStoreMetaSystemStoreEnabled(false);
        store.setStoreMetadataSystemStoreEnabled(false);
      }
    }
  }
}
