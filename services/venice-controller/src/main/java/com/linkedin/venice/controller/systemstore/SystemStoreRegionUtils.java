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
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/** Region-local metadata veto reads shared by health checking and push completion. Unknown is never disabled. */
public final class SystemStoreRegionUtils {
  private static final Logger LOGGER = LogManager.getLogger(SystemStoreRegionUtils.class);

  private SystemStoreRegionUtils() {
  }

  public static Map<String, ControllerClient> getEnabledRegions(
      String clusterName,
      String systemStoreName,
      Map<String, ControllerClient> clients) {
    if (VeniceSystemStoreType.getSystemStoreType(systemStoreName) != VeniceSystemStoreType.META_STORE) {
      return clients;
    }
    String regularStoreName = VeniceSystemStoreType.META_STORE.extractRegularStoreName(systemStoreName);
    Map<String, ControllerClient> enabled = new LinkedHashMap<>();
    for (Map.Entry<String, ControllerClient> entry: clients.entrySet()) {
      StoreResponse response = entry.getValue().getStore(regularStoreName);
      if (response == null || response.isError() || response.getStore() == null) {
        throw unknownState(clusterName, regularStoreName, entry.getKey());
      }
      if (!response.getStore().isStoreMetaSystemStoreExplicitlyDisabled()) {
        enabled.put(entry.getKey(), entry.getValue());
      }
    }
    return enabled;
  }

  /** One existing bulk metadata request per child, rather than one request per store per heartbeat poll. */
  public static Map<String, Map<String, StoreInfo>> getRegularStoresByRegion(
      String clusterName,
      Map<String, ControllerClient> clients) {
    Map<String, Map<String, StoreInfo>> storesByRegion = new HashMap<>();
    for (Map.Entry<String, ControllerClient> entry: clients.entrySet()) {
      Map<String, StoreInfo> stores = new HashMap<>();
      storesByRegion.put(entry.getKey(), stores);
      try {
        MultiStoreInfoResponse response = entry.getValue().getClusterStores(clusterName);
        if (response == null || response.isError() || response.getStoreInfoList() == null) {
          LOGGER.warn(
              "Cannot read metadata disable intents in {}/{}; retaining all stores as required targets",
              clusterName,
              entry.getKey());
          continue;
        }
        for (StoreInfo store: response.getStoreInfoList()) {
          if (store != null && store.getName() != null && !VeniceSystemStoreUtils.isSystemStore(store.getName())) {
            stores.put(store.getName(), store);
          }
        }
      } catch (VeniceException e) {
        LOGGER.warn(
            "Cannot read metadata disable intents in {}/{}; retaining all stores as required targets",
            clusterName,
            entry.getKey(),
            e);
      }
    }
    return storesByRegion;
  }

  public static Map<String, ControllerClient> getEnabledRegions(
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
        throw unknownState(entry.getValue().getClusterName(), regularStoreName, entry.getKey());
      }
      if (!store.isStoreMetaSystemStoreExplicitlyDisabled()) {
        enabled.put(entry.getKey(), entry.getValue());
      }
    }
    return enabled;
  }

  private static VeniceException unknownState(String clusterName, String storeName, String region) {
    return new VeniceException(
        "Unknown metadata disable intent for " + storeName + " in " + clusterName + "/" + region
            + "; cannot exclude the region or report healthy/completed");
  }
}
