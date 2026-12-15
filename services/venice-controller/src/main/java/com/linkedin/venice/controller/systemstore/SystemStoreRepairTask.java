package com.linkedin.venice.controller.systemstore;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.common.VeniceSystemStoreUtils;
import com.linkedin.venice.controller.Admin;
import com.linkedin.venice.controller.UserSystemStoreLifeCycleHelper;
import com.linkedin.venice.controller.VeniceHelixAdmin;
import com.linkedin.venice.controller.VeniceParentHelixAdmin;
import com.linkedin.venice.controller.stats.SystemStoreHealthCheckStats;
import com.linkedin.venice.controller.systemstore.SystemStoreHealthChecker.HealthCheckResult;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.exceptions.MetaSystemStoreDisabledException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.pushmonitor.ExecutionStatus;
import com.linkedin.venice.utils.LatencyUtils;
import com.linkedin.venice.utils.LogContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * This class tries to scan all clusters for which the current parent controller is the leader.
 * It will perform the following actions for each system store of each cluster:
 * 1. Pre-filter: check that system stores are created and versions are not stale.
 * 2. Health check: run the configured {@link SystemStoreHealthChecker} (heartbeat-based by default, but pluggable).
 * 3. Repair: for any store that fails (1) or (2), run an empty push to repair it.
 * It emits metrics to indicate bad system store counts per cluster and how many stores are not fixable by the task.
 */
public class SystemStoreRepairTask implements Runnable {
  public static final Logger LOGGER = LogManager.getLogger(SystemStoreRepairTask.class);
  public static final String SYSTEM_STORE_REPAIR_JOB_PREFIX = "CONTROLLER_SYSTEM_STORE_REPAIR_JOB_";
  private static final int DEFAULT_SKIP_NEWLY_CREATED_STORE_SYSTEM_STORE_HEALTH_CHECK_IN_HOURS = 2;
  private static final int DEFAULT_REPAIR_JOB_CHECK_TIMEOUT_IN_SECONDS = 3600;
  private static final int DEFAULT_REPAIR_JOB_CHECK_INTERVAL_IN_SECONDS = 30;

  private final int versionRefreshThresholdInDays;
  private final int maxRepairPerRound;
  private final VeniceParentHelixAdmin parentAdmin;
  private final AtomicBoolean isRunning;
  private final Map<String, SystemStoreHealthCheckStats> clusterToSystemStoreHealthCheckStatsMap;
  private final SystemStoreHealthChecker healthChecker;

  public SystemStoreRepairTask(
      VeniceParentHelixAdmin parentAdmin,
      Map<String, SystemStoreHealthCheckStats> clusterToSystemStoreHealthCheckStatsMap,
      int versionRefreshThresholdInDays,
      int maxRepairPerRound,
      AtomicBoolean isRunning,
      SystemStoreHealthChecker healthChecker) {
    this.parentAdmin = parentAdmin;
    this.clusterToSystemStoreHealthCheckStatsMap = clusterToSystemStoreHealthCheckStatsMap;
    this.versionRefreshThresholdInDays = versionRefreshThresholdInDays;
    this.maxRepairPerRound = maxRepairPerRound;
    this.isRunning = isRunning;
    this.healthChecker = healthChecker;
  }

  @Override
  public void run() {
    LogContext.setLogContext(getParentAdmin().getLogContext());
    for (String clusterName: getParentAdmin().getClustersLeaderOf()) {
      if (!getClusterToSystemStoreHealthCheckStatsMap().containsKey(clusterName)) {
        continue;
      }
      try {
        LOGGER.info("Starting system store repair task for cluster: {}", clusterName);
        Set<String> unhealthySystemStoreSet = new HashSet<>();
        // Iterate all system stores and get unhealthy system stores.
        checkSystemStoresHealth(clusterName, unhealthySystemStoreSet);
        // Try repair all bad system stores.
        repairBadSystemStore(clusterName, unhealthySystemStoreSet);
        LOGGER.info("Completed system store repair task for cluster: {}", clusterName);
      } catch (Exception e) {
        LOGGER.error("System store repair task failed for cluster: {}", clusterName, e);
      }
    }
  }

  void repairBadSystemStore(String clusterName, Set<String> unhealthySystemStoreSet) {
    int configLimit = getMaxRepairPerRound();
    boolean unlimited = configLimit < 0;
    if (!unlimited && unhealthySystemStoreSet.size() > configLimit) {
      LOGGER.info(
          "Cluster {} has {} unhealthy system stores but max repair per round is {}. Deferring {} stores to next round.",
          clusterName,
          unhealthySystemStoreSet.size(),
          configLimit,
          unhealthySystemStoreSet.size() - configLimit);
    }
    Map<String, Integer> systemStoreToRepairJobVersionMap = new HashMap<>();
    Set<String> attemptedStores = new HashSet<>();
    int repairCount = 0;
    // Shuffle the unhealthy stores before applying maxRepairPerRound so that, when the cap defers some stores,
    // different stores are picked each round. This avoids two failure modes:
    // (1) HashSet iteration order is JVM-specific and stable within a JVM, which can consistently deprioritize
    // the same stores round after round.
    // (2) A fully deterministic order (e.g., sorted by name) can starve later stores indefinitely if the first
    // maxRepairPerRound stores remain unhealthy across rounds.
    List<String> repairOrder = new ArrayList<>(unhealthySystemStoreSet);
    Collections.shuffle(repairOrder);
    for (String systemStoreName: repairOrder) {
      if (!unlimited && repairCount >= configLimit) {
        break;
      }
      if (!shouldContinue(clusterName)) {
        return;
      }
      attemptedStores.add(systemStoreName);
      // Count the attempt toward the per-round cap regardless of whether materialization succeeds. Otherwise a
      // burst of stores whose repair fails fast would not consume the limit, letting one round attempt the
      // entire unhealthy set and defeat the throttle.
      repairCount++;
      String pushJobId = SYSTEM_STORE_REPAIR_JOB_PREFIX + System.currentTimeMillis();
      try {
        if (isMetaStoreDisabledInAllChildRegions(clusterName, systemStoreName)) {
          unhealthySystemStoreSet.remove(systemStoreName);
          attemptedStores.remove(systemStoreName);
          continue;
        }
        Version version = getNewSystemStoreVersion(clusterName, systemStoreName, pushJobId);
        systemStoreToRepairJobVersionMap.put(systemStoreName, version.getNumber());
        LOGGER.info(
            "Kick off a repair empty push job for store: {} in cluster: {} with expected version number: {}",
            systemStoreName,
            clusterName,
            version.getNumber());
      } catch (MetaSystemStoreDisabledException e) {
        boolean disabledInAllChildren;
        try {
          disabledInAllChildren = isMetaStoreDisabledInAllChildRegions(clusterName, systemStoreName);
        } catch (VeniceException lookupFailure) {
          LOGGER.warn(
              "Cannot verify retirement for {} in {}; keeping it unhealthy",
              systemStoreName,
              clusterName,
              lookupFailure);
          continue;
        }
        if (disabledInAllChildren) {
          LOGGER.info("Retiring stale repair selection for explicitly disabled metadata store {}", systemStoreName);
          unhealthySystemStoreSet.remove(systemStoreName);
          attemptedStores.remove(systemStoreName);
        } else {
          LOGGER.warn(
              "Parent metadata materialization is disabled for {}, but an enabled/unknown child remains unhealthy",
              systemStoreName);
        }
      } catch (Exception e) {
        LOGGER.warn("Unable to run empty push job for store: {} in cluster: {}", systemStoreName, clusterName, e);
      }
    }
    // After sending all repair request, periodically poll the push status until terminal status or timeout.
    pollSystemStorePushStatus(
        clusterName,
        systemStoreToRepairJobVersionMap,
        unhealthySystemStoreSet,
        getRepairJobCheckTimeoutInSeconds());
    // After repairing system stores, update stats again.
    updateBadSystemStoreCount(clusterName, unhealthySystemStoreSet);
    // Only count stores that were actually attempted but remain unhealthy as "not repairable".
    // Stores deferred due to maxRepairPerRound are not counted since they were never attempted.
    Set<String> notRepairableStores = new HashSet<>(attemptedStores);
    notRepairableStores.retainAll(unhealthySystemStoreSet);
    updateNotRepairableSystemStoreCount(clusterName, notRepairableStores);
  }

  /**
   * Check health of all system stores in the cluster:
   * 1. Pre-filter to get candidate stores (stores already known unhealthy are added directly).
   * 2. Run the health checker on candidates. HEALTHY stores are skipped; UNHEALTHY stores are repaired.
   */
  void checkSystemStoresHealth(String clusterName, Set<String> unhealthySystemStoreSet) {
    Set<String> candidates = preFilterSystemStores(clusterName, unhealthySystemStoreSet);

    if (candidates.isEmpty()) {
      updateBadSystemStoreCount(clusterName, unhealthySystemStoreSet);
      return;
    }

    Map<String, HealthCheckResult> results;
    try {
      results = getHealthChecker().checkHealth(clusterName, candidates);
    } catch (Exception e) {
      // Don't let a misbehaving (e.g., pluggable override) checker take down the whole cluster round — stores
      // already added to unhealthySystemStoreSet via pre-filtering should still be repaired below. The
      // remaining health-check candidates are deferred to the next round.
      LOGGER.warn(
          "Health checker {} threw an exception while checking {} candidates for cluster {}; deferring those candidates to the next round.",
          getHealthChecker().getClass().getName(),
          candidates.size(),
          clusterName,
          e);
      getSystemStoreHealthCheckErrorCounter(clusterName).incrementAndGet();
      updateBadSystemStoreCount(clusterName, unhealthySystemStoreSet);
      return;
    }
    if (results == null) {
      // A misbehaving checker returned null instead of a (possibly empty) map. Treat it like an aborted check and
      // defer all candidates to the next round, rather than letting the resulting NPE abort the whole cluster
      // round and skip repairing stores already flagged by pre-filtering.
      LOGGER.warn(
          "Health checker {} returned null for cluster {}; deferring all {} candidates to the next round.",
          getHealthChecker().getClass().getName(),
          clusterName,
          candidates.size());
      getSystemStoreHealthCheckErrorCounter(clusterName).incrementAndGet();
      updateBadSystemStoreCount(clusterName, unhealthySystemStoreSet);
      return;
    }
    int healthyCount = 0;
    int unhealthyCount = 0;
    // Iterate over returned results only; candidates without a result (e.g., checker aborted mid-run due to
    // leadership loss) are deferred to the next round rather than being penalized as unhealthy.
    for (Map.Entry<String, HealthCheckResult> entry: results.entrySet()) {
      if (!candidates.contains(entry.getKey())) {
        // A misbehaving (e.g., pluggable override) checker returned a store that was not among the candidates.
        // Ignore it so it cannot pollute the unhealthy set or the bad-store metric, which assumes system-store
        // names and would throw on an arbitrary name.
        LOGGER.warn(
            "Health checker for cluster {} returned a result for non-candidate store {}; ignoring it.",
            clusterName,
            entry.getKey());
        continue;
      }
      if (entry.getValue() == HealthCheckResult.HEALTHY) {
        healthyCount++;
      } else {
        unhealthySystemStoreSet.add(entry.getKey());
        unhealthyCount++;
      }
    }
    int deferredCount = candidates.size() - healthyCount - unhealthyCount;
    LOGGER.info(
        "Health checker for cluster {} returned: {} healthy, {} unhealthy, {} deferred (no result)",
        clusterName,
        healthyCount,
        unhealthyCount,
        deferredCount);

    updateBadSystemStoreCount(clusterName, unhealthySystemStoreSet);
  }

  /**
   * Pre-filter system stores to identify candidates for health checking:
   * 1. Add missing DaVinci push-status stores directly to unhealthySet. Add missing metadata system stores only
   *    when metadata auto-materialization is enabled and there is no explicit operator veto.
   * 2. For created system stores, check if version needs refresh; stale versions go directly to unhealthySet.
   * 3. Remaining stores become candidates for health checking (heartbeat or metrics).
   *
   * @param clusterName cluster being filtered.
   * @param unhealthySystemStoreSet [IN/OUT] mutated as a side effect: any system store identified as already
   *     unhealthy during pre-filtering (missing system store or stale or missing version) is added to this set
   *     and is NOT included in the returned candidate set.
   * @return the set of candidate system store names that passed pre-filtering and need further health checking.
   */
  Set<String> preFilterSystemStores(String clusterName, Set<String> unhealthySystemStoreSet) {
    Set<String> candidates = new HashSet<>();
    if (!shouldContinue(clusterName)) {
      return candidates;
    }
    Map<String, Long> userStoreToCreationTimestampMap = new HashMap<>();
    Set<String> explicitlyDisabledMetaStores = new HashSet<>();
    Set<String> parentDisabledMetaStores = new HashSet<>();
    Map<String, ControllerClient> children = getParentAdmin().getVeniceHelixAdmin().getControllerClientMap(clusterName);
    Map<String, Map<String, StoreInfo>> regionalStores =
        SystemStoreRegionUtils.getRegularStoresByRegion(clusterName, children);
    List<Store> storeList = getParentAdmin().getAllStores(clusterName);
    boolean autoMaterializeMetaSystemStore = getParentAdmin().getVeniceHelixAdmin()
        .getMultiClusterConfigs()
        .getControllerConfig(clusterName)
        .isAutoMaterializeMetaSystemStoreEnabled();

    // First pass: check user stores for missing system stores
    for (Store store: storeList) {
      if (!shouldContinue(clusterName)) {
        return candidates;
      }

      if (!VeniceSystemStoreUtils.isSystemStore(store.getName())) {
        String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(store.getName());
        boolean noRequiredChildren = children.isEmpty() && store.isStoreMetaSystemStoreExplicitlyDisabled();
        if (!children.isEmpty()) {
          try {
            noRequiredChildren =
                SystemStoreRegionUtils.getEnabledRegions(clusterName, metaName, children, regionalStores).isEmpty();
          } catch (VeniceException e) {
            LOGGER
                .debug("Cannot establish regional metadata intent for {}; health check remains required", metaName, e);
          }
        }
        if (noRequiredChildren) {
          explicitlyDisabledMetaStores.add(metaName);
          unhealthySystemStoreSet.remove(metaName);
        }
        if (store.isStoreMetaSystemStoreExplicitlyDisabled()) {
          parentDisabledMetaStores.add(metaName);
        }
        userStoreToCreationTimestampMap
            .put(VeniceSystemStoreType.META_STORE.getSystemStoreName(store.getName()), store.getCreatedTime());
        userStoreToCreationTimestampMap.put(
            VeniceSystemStoreType.DAVINCI_PUSH_STATUS_STORE.getSystemStoreName(store.getName()),
            store.getCreatedTime());
        if (isStoreNewlyCreated(store.getCreatedTime())) {
          continue;
        }
        if (store.isMigrating()) {
          LOGGER.info("Store: {} is being migrated, will skip it for now.", store.getName());
          continue;
        }
        if (store.isStoreMetaSystemStoreExplicitlyDisabled() && !noRequiredChildren) {
          // getAllStores hides the synthetic store when the parent flag is false. Still observe enabled
          // siblings; a parent-only disable must not turn their failures into a healthy global result.
          candidates.add(metaName);
        }
        if (!store.isDaVinciPushStatusStoreEnabled()) {
          unhealthySystemStoreSet
              .add(VeniceSystemStoreType.DAVINCI_PUSH_STATUS_STORE.getSystemStoreName(store.getName()));
        }
        if (autoMaterializeMetaSystemStore && !store.isStoreMetaSystemStoreEnabled()
            && !store.isStoreMetaSystemStoreExplicitlyDisabled() && !noRequiredChildren) {
          unhealthySystemStoreSet.add(VeniceSystemStoreType.META_STORE.getSystemStoreName(store.getName()));
        }
      }
    }

    // Second pass: check system stores for version staleness; remaining become candidates
    for (Store store: storeList) {
      if (!shouldContinue(clusterName)) {
        return candidates;
      }

      if (!(VeniceSystemStoreUtils.isSystemStore(store.getName())
          && VeniceSystemStoreUtils.isUserSystemStore(store.getName()))) {
        continue;
      }

      // Defensive for a stale snapshot containing a synthetic store no longer exposed by getAllStores().
      if (explicitlyDisabledMetaStores.contains(store.getName())) {
        unhealthySystemStoreSet.remove(store.getName());
        continue;
      }
      if (parentDisabledMetaStores.contains(store.getName())) {
        continue;
      }

      if (store.isMigrating()) {
        LOGGER.info("Store: {} is being migrated, will skip it for now.", store.getName());
        continue;
      }

      if (isStoreNewlyCreated(userStoreToCreationTimestampMap.getOrDefault(store.getName(), 0L))) {
        continue;
      }

      if (unhealthySystemStoreSet.contains(store.getName())) {
        continue;
      }

      List<Version> storeVersionList = store.getVersions();
      long latestCreatedTime = storeVersionList.stream().mapToLong(Version::getCreatedTime).max().orElse(0);
      boolean versionTooOldOrMissing = LatencyUtils.getElapsedTimeFromMsToMs(latestCreatedTime) > TimeUnit.DAYS
          .toMillis(getVersionRefreshThresholdInDays());

      if (versionTooOldOrMissing) {
        if (latestCreatedTime == 0) {
          LOGGER.info("Adding the system store: {} to the repair set as there is no version.", store.getName());
        } else {
          long versionAgeInMs = System.currentTimeMillis() - latestCreatedTime;
          LOGGER.info(
              "Adding the system store: {} to the repair set as the version age: {} exceeds threshold.",
              store.getName(),
              versionAgeInMs);
        }
        unhealthySystemStoreSet.add(store.getName());
        continue;
      }

      candidates.add(store.getName());
    }

    return candidates;
  }

  private boolean isMetaStoreDisabledInAllChildRegions(String clusterName, String systemStoreName) {
    if (VeniceSystemStoreType.getSystemStoreType(systemStoreName) != VeniceSystemStoreType.META_STORE) {
      return false;
    }
    VeniceHelixAdmin admin = getParentAdmin().getVeniceHelixAdmin();
    Map<String, ControllerClient> clients = admin.getControllerClientMap(clusterName);
    if (!clients.isEmpty()) {
      return SystemStoreRegionUtils.getEnabledRegions(clusterName, systemStoreName, clients).isEmpty();
    }
    Store regularStore = getParentAdmin()
        .getStore(clusterName, VeniceSystemStoreType.META_STORE.extractRegularStoreName(systemStoreName));
    return regularStore != null && regularStore.isStoreMetaSystemStoreExplicitlyDisabled();
  }

  /**
   * Poll the system store push status until it reaches terminal status.
   * Remove a store from the unhealthy set when the push completes or all metadata targets are explicitly retired.
   */
  void pollSystemStorePushStatus(
      String clusterName,
      Map<String, Integer> systemStoreToRepairJobVersionMap,
      Set<String> unhealthySystemStoreSet,
      int repairJobCheckTimeoutInSeconds) {
    long startCheckingTime = System.currentTimeMillis();
    periodicCheckTask(clusterName, repairJobCheckTimeoutInSeconds, getRepairJobCheckIntervalInSeconds(), () -> {
      List<String> keyToRemove = new ArrayList<>();
      for (Map.Entry<String, Integer> entry: systemStoreToRepairJobVersionMap.entrySet()) {
        try {
          String kafkaTopic = Version.composeKafkaTopic(entry.getKey(), entry.getValue());
          Admin.OfflinePushStatusInfo pushStatus;
          if (VeniceSystemStoreType.getSystemStoreType(entry.getKey()) == VeniceSystemStoreType.META_STORE) {
            // Resolve intent once in the same check that queries the required children's job status.
            Optional<Admin.OfflinePushStatusInfo> metaPushStatus =
                getParentAdmin().getMetaStoreRepairPushStatus(clusterName, kafkaTopic);
            if (!metaPushStatus.isPresent()) {
              LOGGER.info(
                  "Retiring repair poll for {} in {}: all targets are explicitly disabled",
                  entry.getKey(),
                  clusterName);
              keyToRemove.add(entry.getKey());
              unhealthySystemStoreSet.remove(entry.getKey());
              continue;
            }
            pushStatus = metaPushStatus.get();
          } else {
            pushStatus = getParentAdmin().getOffLinePushStatus(clusterName, kafkaTopic);
          }
          if (pushStatus.getExecutionStatus().isTerminal()) {
            keyToRemove.add(entry.getKey());
            long elapsedTimeInMillis = System.currentTimeMillis() - startCheckingTime;
            if (pushStatus.getExecutionStatus().equals(ExecutionStatus.COMPLETED)) {
              LOGGER.info(
                  "Repair job successful for store: {}, version: {} in: {} ms.",
                  entry.getKey(),
                  entry.getValue(),
                  elapsedTimeInMillis);
              unhealthySystemStoreSet.remove(entry.getKey());
            } else {
              LOGGER.warn(
                  "Repair job failed for store: {}, version: {} in: {} ms.",
                  entry.getKey(),
                  entry.getValue(),
                  elapsedTimeInMillis);
            }
          }
        } catch (Exception e) {
          LOGGER.warn("Caught exception in polling push status for system store: {}", entry.getKey(), e);
        }
      }
      for (String key: keyToRemove) {
        systemStoreToRepairJobVersionMap.remove(key);
      }
      return systemStoreToRepairJobVersionMap.isEmpty();
    });
    if (systemStoreToRepairJobVersionMap.isEmpty()) {
      LOGGER.info("Finish all repair job.");
    } else {
      LOGGER.warn("Time out waiting repair job for: {}", systemStoreToRepairJobVersionMap.keySet());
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
      // Wait for certain period for next round of check.
      LatencyUtils.sleep(TimeUnit.SECONDS.toMillis(checkIntervalInSeconds));
    }
  }

  void updateBadSystemStoreCount(String clusterName, Set<String> newUnhealthySystemStoreSet) {
    long newBadMetaSystemStoreCount = newUnhealthySystemStoreSet.stream()
        .filter(x -> VeniceSystemStoreType.getSystemStoreType(x).equals(VeniceSystemStoreType.META_STORE))
        .count();
    getBadMetaStoreCount(clusterName).set(newBadMetaSystemStoreCount);
    getBadPushStatusStoreCount(clusterName).set(newUnhealthySystemStoreSet.size() - newBadMetaSystemStoreCount);
    LOGGER.info(
        "Cluster: {} collected unhealthy system stores: {}. Meta system store count: {}, push status system store count: {}",
        clusterName,
        newUnhealthySystemStoreSet.toString(),
        getBadMetaStoreCount(clusterName).get(),
        getBadPushStatusStoreCount(clusterName).get());
  }

  void updateNotRepairableSystemStoreCount(String clusterName, Set<String> notRepairableSystemStoreSet) {
    getNotRepairableSystemStoreCounter(clusterName).set(notRepairableSystemStoreSet.size());
    LOGGER.info("Cluster: {} has not repairable system stores: {}", clusterName, notRepairableSystemStoreSet);
  }

  AtomicBoolean getIsRunning() {
    return isRunning;
  }

  boolean isStoreNewlyCreated(long creationTimestamp) {
    return LatencyUtils.getElapsedTimeFromMsToMs(creationTimestamp) < TimeUnit.HOURS
        .toMillis(DEFAULT_SKIP_NEWLY_CREATED_STORE_SYSTEM_STORE_HEALTH_CHECK_IN_HOURS);
  }

  Map<String, SystemStoreHealthCheckStats> getClusterToSystemStoreHealthCheckStatsMap() {
    return clusterToSystemStoreHealthCheckStatsMap;
  }

  SystemStoreHealthCheckStats getClusterSystemStoreHealthCheckStats(String clusterName) {
    return getClusterToSystemStoreHealthCheckStatsMap().get(clusterName);
  }

  AtomicLong getBadMetaStoreCount(String clusterName) {
    return getClusterSystemStoreHealthCheckStats(clusterName).getBadMetaSystemStoreCounter();
  }

  AtomicLong getBadPushStatusStoreCount(String clusterName) {
    return getClusterSystemStoreHealthCheckStats(clusterName).getBadPushStatusSystemStoreCounter();
  }

  AtomicLong getNotRepairableSystemStoreCounter(String clusterName) {
    return getClusterSystemStoreHealthCheckStats(clusterName).getNotRepairableSystemStoreCounter();
  }

  AtomicLong getSystemStoreHealthCheckErrorCounter(String clusterName) {
    return getClusterSystemStoreHealthCheckStats(clusterName).getSystemStoreHealthCheckErrorCounter();
  }

  boolean shouldContinue(String clusterName) {
    if (!getIsRunning().get()) {
      return false;
    }
    return getParentAdmin().isLeaderControllerFor(clusterName);
  }

  VeniceParentHelixAdmin getParentAdmin() {
    return parentAdmin;
  }

  Version getNewSystemStoreVersion(String clusterName, String systemStoreName, String pushJobId) {
    return UserSystemStoreLifeCycleHelper
        .materializeSystemStore(getParentAdmin(), clusterName, systemStoreName, pushJobId);
  }

  int getRepairJobCheckTimeoutInSeconds() {
    return DEFAULT_REPAIR_JOB_CHECK_TIMEOUT_IN_SECONDS;
  }

  int getRepairJobCheckIntervalInSeconds() {
    return DEFAULT_REPAIR_JOB_CHECK_INTERVAL_IN_SECONDS;
  }

  int getMaxRepairPerRound() {
    return maxRepairPerRound;
  }

  int getVersionRefreshThresholdInDays() {
    return versionRefreshThresholdInDays;
  }

  SystemStoreHealthChecker getHealthChecker() {
    return healthChecker;
  }
}
