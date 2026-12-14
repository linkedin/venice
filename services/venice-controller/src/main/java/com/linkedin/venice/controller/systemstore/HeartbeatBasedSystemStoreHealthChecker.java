package com.linkedin.venice.controller.systemstore;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.controller.VeniceParentHelixAdmin;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.ControllerResponse;
import com.linkedin.venice.controllerapi.SystemStoreHeartbeatResponse;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.utils.LatencyUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * Default {@link SystemStoreHealthChecker} implementation that uses the heartbeat write+read cycle to determine
 * system store health.
 *
 * For each store, it sends a heartbeat timestamp to all child regions, then polls periodically until the heartbeat
 * is read back or a timeout is reached. A store that reads back a fresh heartbeat is marked HEALTHY; a store that
 * still returns a stale or unreachable heartbeat once the timeout elapses is marked UNHEALTHY. Stores that are
 * never polled before the check aborts (e.g., leadership loss or shutdown), or whose required regions cannot
 * be determined, are omitted from the result and deferred to the next round.
 */
public class HeartbeatBasedSystemStoreHealthChecker implements SystemStoreHealthChecker {
  private static final Logger LOGGER = LogManager.getLogger(HeartbeatBasedSystemStoreHealthChecker.class);
  private static final int DEFAULT_HEARTBEAT_CHECK_INTERVAL_IN_SECONDS = 30;
  private static final int DEFAULT_PER_SYSTEM_STORE_HEARTBEAT_CHECK_INTERVAL_IN_MS = 100;
  private static final int DEFAULT_CHECK_LOGGING_COUNT = 100;
  private static final int MAX_PENDING_META_STORES_FOR_POINT_READS = 4;

  private final VeniceParentHelixAdmin parentAdmin;
  private final int heartbeatWaitTimeInSeconds;
  private final AtomicBoolean isRunning;

  public HeartbeatBasedSystemStoreHealthChecker(
      VeniceParentHelixAdmin parentAdmin,
      int heartbeatWaitTimeInSeconds,
      AtomicBoolean isRunning) {
    this.parentAdmin = parentAdmin;
    this.heartbeatWaitTimeInSeconds = heartbeatWaitTimeInSeconds;
    this.isRunning = isRunning;
  }

  @Override
  public Map<String, HealthCheckResult> checkHealth(String clusterName, Set<String> systemStoreNames) {
    Map<String, HealthCheckResult> results = new HashMap<>();
    if (systemStoreNames.isEmpty()) {
      return Collections.emptyMap();
    }

    // Phase 1: Send heartbeats to all stores
    Map<String, Long> storeToHeartbeatTimestamp = new HashMap<>();
    Map<String, ControllerClient> clients = null;
    Map<String, Map<String, StoreInfo>> storesByRegion = null;
    int count = 0;
    long startTimestamp = System.currentTimeMillis();
    for (String storeName: systemStoreNames) {
      if (!shouldContinue(clusterName)) {
        return results;
      }
      boolean metadataStore = isMetaStore(storeName);
      long currentTimestamp;
      try {
        if (clients == null) {
          clients = getControllerClientMap(clusterName);
        }
        if (metadataStore && storesByRegion == null) {
          storesByRegion = SystemStoreRegionUtils.getRegularStoresByRegion(clusterName, clients);
        }
        currentTimestamp = System.currentTimeMillis();
        sendHeartbeatToRegions(
            storeName,
            currentTimestamp,
            getHeartbeatRegions(clusterName, storeName, clients, storesByRegion));
      } catch (VeniceException e) {
        if (metadataStore) {
          LOGGER.debug("Deferring heartbeat for {} because regional metadata intent is unknown", storeName, e);
        } else {
          LOGGER.debug("Cannot send heartbeat for {}", storeName, e);
          results.put(storeName, HealthCheckResult.UNHEALTHY);
        }
        continue;
      }
      storeToHeartbeatTimestamp.put(storeName, currentTimestamp);
      count++;
      if ((count % DEFAULT_CHECK_LOGGING_COUNT) == 0) {
        LOGGER.info(
            "Sent heartbeat to {} system stores, took: {} ms",
            count,
            LatencyUtils.getElapsedTimeFromMsToMs(startTimestamp));
      }
      LatencyUtils.sleep(DEFAULT_PER_SYSTEM_STORE_HEARTBEAT_CHECK_INTERVAL_IN_MS);
    }

    // Phase 2: Poll for heartbeat reads. A store that reads back a fresh heartbeat on any poll is marked HEALTHY
    // immediately; a store that stays stale/unreachable is kept pending and only marked UNHEALTHY after the wait
    // window elapses (handled inside checkHeartbeatFromSystemStores), so a round aborted mid-poll never records a
    // speculative UNHEALTHY. Stores never polled before an abort are omitted from the results map entirely, per the
    // SystemStoreHealthChecker contract — the caller treats missing entries as "deferred" rather than UNHEALTHY.
    checkHeartbeatFromSystemStores(clusterName, storeToHeartbeatTimestamp, results);

    return Collections.unmodifiableMap(results);
  }

  private static Map<String, ControllerClient> getHeartbeatRegions(
      String clusterName,
      String systemStoreName,
      Map<String, ControllerClient> clients,
      Map<String, Map<String, StoreInfo>> storesByRegion) {
    if (clients.isEmpty() && isMetaStore(systemStoreName)) {
      throw new VeniceException("No configured child regions for " + systemStoreName + " in " + clusterName);
    }
    return storesByRegion == null
        ? SystemStoreRegionUtils.getEnabledRegions(clusterName, systemStoreName, clients)
        : SystemStoreRegionUtils.getEnabledRegions(clusterName, systemStoreName, clients, storesByRegion);
  }

  private void sendHeartbeatToRegions(
      String systemStoreName,
      long heartbeatTimestamp,
      Map<String, ControllerClient> clients) {
    for (Map.Entry<String, ControllerClient> entry: clients.entrySet()) {
      try {
        ControllerResponse response = entry.getValue().sendHeartbeatToSystemStore(systemStoreName, heartbeatTimestamp);
        if (response == null || response.isError()) {
          LOGGER.warn("Heartbeat write failed for {} in {}; will verify by reading", systemStoreName, entry.getKey());
        }
      } catch (VeniceException e) {
        LOGGER.warn("Heartbeat write failed for {} in {}; will verify by reading", systemStoreName, entry.getKey(), e);
      }
    }
  }

  long getHeartbeatFromSystemStore(String clusterName, String systemStoreName) {
    return getHeartbeatFromRegions(
        systemStoreName,
        getHeartbeatRegions(clusterName, systemStoreName, getControllerClientMap(clusterName), null));
  }

  private long getHeartbeatFromRegions(String systemStoreName, Map<String, ControllerClient> clients) {
    long oldestHeartbeatTimestamp = Long.MAX_VALUE;
    for (Map.Entry<String, ControllerClient> entry: clients.entrySet()) {
      try {
        SystemStoreHeartbeatResponse response = entry.getValue().getHeartbeatFromSystemStore(systemStoreName);
        if (response == null || response.isError()) {
          return -1;
        }
        oldestHeartbeatTimestamp = Math.min(oldestHeartbeatTimestamp, response.getHeartbeatTimestamp());
      } catch (VeniceException e) {
        LOGGER.warn("Heartbeat read failed for {} in {}", systemStoreName, entry.getKey(), e);
        return -1;
      }
    }
    return oldestHeartbeatTimestamp;
  }

  private static boolean isMetaStore(String systemStoreName) {
    return VeniceSystemStoreType.getSystemStoreType(systemStoreName) == VeniceSystemStoreType.META_STORE;
  }

  Map<String, ControllerClient> getControllerClientMap(String clusterName) {
    return parentAdmin.getVeniceHelixAdmin().getControllerClientMap(clusterName);
  }

  void checkHeartbeatFromSystemStores(
      String clusterName,
      Map<String, Long> storeToHeartbeatTimestamp,
      Map<String, HealthCheckResult> results) {
    if (storeToHeartbeatTimestamp.isEmpty()) {
      return;
    }
    Map<String, Long> pendingStores = new HashMap<>(storeToHeartbeatTimestamp);
    Set<String> storesWithUnknownIntent = new HashSet<>();

    periodicCheckTask(clusterName, heartbeatWaitTimeInSeconds, getHeartbeatCheckIntervalInSeconds(), () -> {
      // Refresh regional intent each poll so a new retirement can unblock a pending check. When only a few
      // metadata stores remain, read just those stores instead of fetching the whole cluster again.
      boolean useBulkLookup = pendingStores.keySet()
          .stream()
          .filter(HeartbeatBasedSystemStoreHealthChecker::isMetaStore)
          .limit(MAX_PENDING_META_STORES_FOR_POINT_READS + 1L)
          .count() > MAX_PENDING_META_STORES_FOR_POINT_READS;
      Map<String, ControllerClient> clients = useBulkLookup ? getControllerClientMap(clusterName) : null;
      Map<String, Map<String, StoreInfo>> storesByRegion =
          useBulkLookup ? SystemStoreRegionUtils.getRegularStoresByRegion(clusterName, clients) : null;

      List<String> listToRemove = new ArrayList<>();
      int checkCount = 0;
      long checkStartTimestamp = System.currentTimeMillis();
      for (Map.Entry<String, Long> entry: pendingStores.entrySet()) {
        if (!shouldContinue(clusterName)) {
          return true;
        }

        String storeName = entry.getKey();
        long retrievedHeartbeatTimestamp;
        try {
          retrievedHeartbeatTimestamp = useBulkLookup
              ? getHeartbeatFromRegions(storeName, getHeartbeatRegions(clusterName, storeName, clients, storesByRegion))
              : getHeartbeatFromSystemStore(clusterName, storeName);
          storesWithUnknownIntent.remove(storeName);
        } catch (VeniceException e) {
          if (isMetaStore(storeName)) {
            LOGGER.debug("Cannot establish regional metadata intent for {}", storeName, e);
            storesWithUnknownIntent.add(storeName);
            continue;
          }
          retrievedHeartbeatTimestamp = -1;
        }
        if (retrievedHeartbeatTimestamp >= entry.getValue()) {
          // Fresh heartbeat received
          listToRemove.add(entry.getKey());
          results.put(entry.getKey(), HealthCheckResult.HEALTHY);
        } else {
          // Stale or unreachable on this poll: keep the store pending so a later poll can still flip it to
          // HEALTHY. The UNHEALTHY decision is deferred until the wait window elapses (handled after the polling
          // loop) so a round aborted mid-poll does not record a premature, speculative UNHEALTHY result.
          if (retrievedHeartbeatTimestamp == -1) {
            LOGGER.warn(
                "System store: {} in cluster: {} is not reachable for heartbeat request.",
                entry.getKey(),
                clusterName);
          } else {
            LOGGER.warn(
                "Expect heartbeat: {} from system store: {} in cluster: {}, got stale heartbeat: {}.",
                entry.getValue(),
                entry.getKey(),
                clusterName,
                retrievedHeartbeatTimestamp);
          }
        }
        checkCount++;
        if ((checkCount % DEFAULT_CHECK_LOGGING_COUNT) == 0) {
          LOGGER.info(
              "Checked heartbeat for {} system stores, took: {} ms",
              checkCount,
              LatencyUtils.getElapsedTimeFromMsToMs(checkStartTimestamp));
        }
      }
      for (String key: listToRemove) {
        pendingStores.remove(key);
      }
      return pendingStores.isEmpty();
    });

    // An unknown intent is not a failed heartbeat. Defer it just as we defer unfinished checks on abort.
    if (shouldContinue(clusterName)) {
      for (String pendingStore: pendingStores.keySet()) {
        if (!storesWithUnknownIntent.contains(pendingStore)) {
          results.put(pendingStore, HealthCheckResult.UNHEALTHY);
        }
      }
    }
  }

  void periodicCheckTask(
      String clusterName,
      int maxWaitTimeInSeconds,
      int checkIntervalInSeconds,
      BooleanSupplier checkTask) {
    long startCheckingTime = System.currentTimeMillis();
    while ((System.currentTimeMillis() - startCheckingTime) <= TimeUnit.SECONDS.toMillis(maxWaitTimeInSeconds)) {
      if (!shouldContinue(clusterName)) {
        return;
      }
      boolean result = checkTask.getAsBoolean();
      if (result) {
        LOGGER.info("Check task completed for {} ms", System.currentTimeMillis() - startCheckingTime);
        return;
      }
      LatencyUtils.sleep(TimeUnit.SECONDS.toMillis(checkIntervalInSeconds));
    }
  }

  boolean shouldContinue(String clusterName) {
    if (!isRunning.get()) {
      return false;
    }
    return parentAdmin.isLeaderControllerFor(clusterName);
  }

  int getHeartbeatCheckIntervalInSeconds() {
    return DEFAULT_HEARTBEAT_CHECK_INTERVAL_IN_SECONDS;
  }
}
