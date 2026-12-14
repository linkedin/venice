package com.linkedin.venice.controller.systemstore;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.common.VeniceSystemStoreUtils;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.MultiStoreInfoResponse;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.StoreInfo;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/** Region-local metadata veto reads shared by health checking and push completion. Unknown is never disabled. */
public final class SystemStoreRegionUtils {
  private static final Logger LOGGER = LogManager.getLogger(SystemStoreRegionUtils.class);
  private static final long POINT_INTENT_LOOKUP_BUDGET_NS = TimeUnit.SECONDS.toNanos(5);
  private static final long BULK_INTENT_LOOKUP_BUDGET_NS = TimeUnit.SECONDS.toNanos(10);

  private SystemStoreRegionUtils() {
  }

  public static Map<String, ControllerClient> getEnabledRegions(
      String clusterName,
      String systemStoreName,
      Map<String, ControllerClient> clients) {
    return getEnabledRegions(clusterName, systemStoreName, clients, System::nanoTime);
  }

  static Map<String, ControllerClient> getEnabledRegions(
      String clusterName,
      String systemStoreName,
      Map<String, ControllerClient> clients,
      LongSupplier nanoTime) {
    if (VeniceSystemStoreType.getSystemStoreType(systemStoreName) != VeniceSystemStoreType.META_STORE) {
      return clients;
    }
    String regularStoreName = VeniceSystemStoreType.META_STORE.extractRegularStoreName(systemStoreName);
    Map<String, ControllerClient> enabled = new LinkedHashMap<>();
    // Share one deadline across all children; each client spends its remainder on discovery and the query.
    long deadlineNs = nanoTime.getAsLong() + POINT_INTENT_LOOKUP_BUDGET_NS;
    for (Map.Entry<String, ControllerClient> entry: clients.entrySet()) {
      int timeoutMs = remainingTimeMs(deadlineNs, nanoTime.getAsLong());
      if (timeoutMs == 0) {
        throw unknownState(clusterName, regularStoreName, entry.getKey());
      }
      StoreResponse response = entry.getValue().getStoreWithTimeout(regularStoreName, timeoutMs);
      if (response == null || response.isError() || response.getStore() == null) {
        throw unknownState(clusterName, regularStoreName, entry.getKey());
      }
      if (!response.getStore().isStoreMetaSystemStoreExplicitlyDisabled()) {
        enabled.put(entry.getKey(), entry.getValue());
      }
    }
    return enabled;
  }

  /** At most one bulk request per child, under a shared deadline. Missing entries mean unknown intent. */
  public static Map<String, Map<String, StoreInfo>> getRegularStoresByRegion(
      String clusterName,
      Map<String, ControllerClient> clients) {
    Map<String, Map<String, StoreInfo>> storesByRegion = new HashMap<>();
    long deadlineNs = System.nanoTime() + BULK_INTENT_LOOKUP_BUDGET_NS;
    for (Map.Entry<String, ControllerClient> entry: clients.entrySet()) {
      int timeoutMs = remainingTimeMs(deadlineNs, System.nanoTime());
      if (timeoutMs == 0) {
        LOGGER.warn("Metadata intent lookup stopped before reading {}/{}", clusterName, entry.getKey());
        break;
      }
      Map<String, StoreInfo> stores = new HashMap<>();
      storesByRegion.put(entry.getKey(), stores);
      try {
        MultiStoreInfoResponse response = entry.getValue().getClusterStoresWithTimeout(clusterName, timeoutMs);
        if (response == null || response.isError() || response.getStoreInfoList() == null) {
          LOGGER.warn("Cannot read metadata disable intents in {}/{}", clusterName, entry.getKey());
          continue;
        }
        for (StoreInfo store: response.getStoreInfoList()) {
          if (store != null && store.getName() != null && !VeniceSystemStoreUtils.isSystemStore(store.getName())) {
            stores.put(store.getName(), store);
          }
        }
      } catch (VeniceException e) {
        LOGGER.warn("Cannot read metadata disable intents in {}/{}", clusterName, entry.getKey(), e);
      }
    }
    return storesByRegion;
  }

  static Map<String, ControllerClient> getEnabledRegions(
      String clusterName,
      String systemStoreName,
      Map<String, ControllerClient> clients,
      Map<String, Map<String, StoreInfo>> storesByRegion) {
    if (VeniceSystemStoreType.getSystemStoreType(systemStoreName) != VeniceSystemStoreType.META_STORE) {
      return clients;
    }
    Map<String, ControllerClient> enabled = new LinkedHashMap<>();
    String regularStoreName = VeniceSystemStoreType.META_STORE.extractRegularStoreName(systemStoreName);
    for (Map.Entry<String, ControllerClient> entry: clients.entrySet()) {
      StoreInfo store = storesByRegion.getOrDefault(entry.getKey(), Collections.emptyMap()).get(regularStoreName);
      if (store == null) {
        throw unknownState(clusterName, regularStoreName, entry.getKey());
      }
      if (!store.isStoreMetaSystemStoreExplicitlyDisabled()) {
        enabled.put(entry.getKey(), entry.getValue());
      }
    }
    return enabled;
  }

  private static int remainingTimeMs(long deadlineNs, long nowNs) {
    return Thread.currentThread().isInterrupted()
        ? 0
        : (int) Math.max(0, TimeUnit.NANOSECONDS.toMillis(deadlineNs - nowNs));
  }

  private static VeniceException unknownState(String clusterName, String storeName, String region) {
    return new VeniceException(
        "Unknown metadata disable intent for " + storeName + " in " + clusterName + "/" + region
            + "; cannot exclude the region or report healthy/completed");
  }
}
