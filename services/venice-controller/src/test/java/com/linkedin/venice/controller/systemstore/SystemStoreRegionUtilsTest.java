package com.linkedin.venice.controller.systemstore;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.controller.versionlifecycle.VersionLifecyclePolicy;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.MultiStoreInfoResponse;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.pushmonitor.ExecutionStatus;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.testng.annotations.Test;


public class SystemStoreRegionUtilsTest {
  @Test
  public void testOnlyKnownChildLocalDisableExcludesRegionAndUnknownStateCannotSucceed() {
    String storeName = "regional-store";
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName);
    ControllerClient retired = mock(ControllerClient.class);
    ControllerClient enabled = mock(ControllerClient.class);
    ControllerClient unavailable = mock(ControllerClient.class);
    StoreInfo retiredInfo = new StoreInfo();
    retiredInfo.setName(storeName);
    retiredInfo.setStoreMetaSystemStoreExplicitlyDisabled(true);
    StoreResponse retiredResponse = new StoreResponse();
    retiredResponse.setStore(retiredInfo);
    when(retired.getStoreWithTimeout(eq(storeName), anyInt())).thenReturn(retiredResponse);
    StoreResponse enabledResponse = new StoreResponse();
    enabledResponse.setStore(new StoreInfo());
    when(enabled.getStoreWithTimeout(eq(storeName), anyInt())).thenReturn(enabledResponse);
    StoreResponse failed = new StoreResponse();
    failed.setError("region unavailable");
    when(unavailable.getStoreWithTimeout(eq(storeName), anyInt())).thenReturn(failed);
    Map<String, ControllerClient> clients = new LinkedHashMap<>();
    clients.put("retired", retired);
    clients.put("enabled", enabled);

    Map<String, ControllerClient> required = SystemStoreRegionUtils.getEnabledRegions("cluster", metaName, clients);

    assertEquals(required.keySet(), Collections.singleton("enabled"));
    assertEquals(clients.size(), 2);
    for (ExecutionStatus status: new ExecutionStatus[] { ExecutionStatus.COMPLETED, ExecutionStatus.ERROR,
        ExecutionStatus.UNKNOWN }) {
      Map<String, ExecutionStatus> statuses = Collections.singletonMap("enabled", status);
      assertEquals(
          VersionLifecyclePolicy.getFinalReturnStatus(statuses, required.keySet(), 0, new StringBuilder()),
          status,
          "intentional retirement cannot hide enabled-sibling failure or unknown status");
    }
    clients.put("unknown", unavailable);
    expectThrows(VeniceException.class, () -> SystemStoreRegionUtils.getEnabledRegions("cluster", metaName, clients));
    when(unavailable.getStoreWithTimeout(eq(storeName), anyInt())).thenThrow(new VeniceException("connection failed"));
    expectThrows(VeniceException.class, () -> SystemStoreRegionUtils.getEnabledRegions("cluster", metaName, clients));
  }

  @Test
  public void testPointMetadataQueriesShareOneBudgetAcrossChildren() {
    String storeName = "regional-store";
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName);
    ControllerClient first = mock(ControllerClient.class);
    ControllerClient second = mock(ControllerClient.class);
    ControllerClient third = mock(ControllerClient.class);
    Map<String, ControllerClient> clients = new LinkedHashMap<>();
    clients.put("first", first);
    clients.put("second", second);
    clients.put("third", third);
    StoreResponse known = new StoreResponse();
    known.setStore(new StoreInfo());
    AtomicLong timeNs = new AtomicLong();
    when(first.getStoreWithTimeout(eq(storeName), anyInt())).thenAnswer(invocation -> {
      timeNs.set(TimeUnit.SECONDS.toNanos(4));
      return known;
    });
    when(second.getStoreWithTimeout(eq(storeName), anyInt())).thenAnswer(invocation -> {
      timeNs.set(TimeUnit.SECONDS.toNanos(5));
      return known;
    });

    VeniceException exception = expectThrows(
        VeniceException.class,
        () -> SystemStoreRegionUtils.getEnabledRegions("cluster", metaName, clients, timeNs::get));

    assertTrue(exception.getMessage().contains("cluster/third"));
    verify(first).getStoreWithTimeout(storeName, 5000);
    verify(second).getStoreWithTimeout(storeName, 1000);
    verifyNoInteractions(third);
  }

  @Test
  public void testBatchMetadataKeepsUnknownRegionsAndDoesNotAffectPushStatusStores() {
    String storeName = "regional-store";
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName);
    ControllerClient retired = mock(ControllerClient.class);
    ControllerClient unknown = mock(ControllerClient.class);
    StoreInfo store = new StoreInfo();
    store.setName(storeName);
    store.setStoreMetaSystemStoreExplicitlyDisabled(true);
    MultiStoreInfoResponse response = new MultiStoreInfoResponse();
    response.setStoreInfoList(Collections.singletonList(store));
    when(retired.getClusterStoresWithTimeout(eq("cluster"), anyInt())).thenReturn(response);
    MultiStoreInfoResponse empty = new MultiStoreInfoResponse();
    empty.setStoreInfoList(Collections.emptyList());
    when(unknown.getClusterStoresWithTimeout(eq("cluster"), anyInt())).thenReturn(empty);
    Map<String, ControllerClient> clients = new LinkedHashMap<>();
    clients.put("retired", retired);
    clients.put("unknown", unknown);

    Map<String, Map<String, StoreInfo>> states = SystemStoreRegionUtils.getRegularStoresByRegion("cluster", clients);

    assertEquals(states.get("retired").get(storeName), store);
    assertEquals(states.get("unknown"), Collections.emptyMap());
    expectThrows(
        VeniceException.class,
        () -> SystemStoreRegionUtils.getEnabledRegions("cluster", metaName, clients, states));
    clients.remove("unknown");
    assertEquals(
        SystemStoreRegionUtils.getEnabledRegions("cluster", metaName, clients, states),
        Collections.emptyMap());
    String pushStatus = VeniceSystemStoreType.DAVINCI_PUSH_STATUS_STORE.getSystemStoreName(storeName);
    assertEquals(SystemStoreRegionUtils.getEnabledRegions("cluster", pushStatus, clients), clients);
    assertEquals(SystemStoreRegionUtils.getEnabledRegions("cluster", pushStatus, clients, states), clients);
    verify(retired, never()).getStoreWithTimeout(eq(storeName), anyInt());
    verify(unknown, never()).getStoreWithTimeout(eq(storeName), anyInt());
    verify(retired, never()).getClusterStores("cluster");
    verify(unknown, never()).getClusterStores("cluster");
    verify(retired).getClusterStoresWithTimeout(eq("cluster"), anyInt());
    verify(unknown).getClusterStoresWithTimeout(eq("cluster"), anyInt());
  }
}
