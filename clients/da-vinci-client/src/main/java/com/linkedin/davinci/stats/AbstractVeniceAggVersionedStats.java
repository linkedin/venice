package com.linkedin.davinci.stats;

import static com.linkedin.venice.meta.Store.NON_EXISTING_VERSION;

import com.linkedin.venice.meta.ReadOnlyStoreRepository;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.StoreDataChangedListener;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.stats.StatsSupplier;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.concurrent.VeniceConcurrentHashMap;
import io.tehuti.metrics.MetricsRepository;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


public abstract class AbstractVeniceAggVersionedStats<STATS, STATS_REPORTER extends AbstractVeniceStatsReporter<STATS>>
    implements StoreDataChangedListener {
  private static final Logger LOGGER = LogManager.getLogger(AbstractVeniceAggVersionedStats.class);

  private final Supplier<STATS> statsInitiator;
  private final StatsSupplier<STATS_REPORTER> reporterSupplier;

  protected final ReadOnlyStoreRepository metadataRepository;
  private final MetricsRepository metricsRepository;

  private final Map<String, VeniceVersionedStats<STATS, STATS_REPORTER>> aggStats;
  private final boolean unregisterMetricForDeletedStoreEnabled;
  private final boolean roleScopedStatsEnabled;
  private final boolean unregisterMetricForAbsentFutureVersionEnabled;

  protected MetricsRepository getMetricsRepository() {
    return metricsRepository;
  }

  public AbstractVeniceAggVersionedStats(
      MetricsRepository metricsRepository,
      ReadOnlyStoreRepository metadataRepository,
      Supplier<STATS> statsInitiator,
      StatsSupplier<STATS_REPORTER> reporterSupplier,
      boolean unregisterMetricForDeletedStoreEnabled) {
    this(
        metricsRepository,
        metadataRepository,
        statsInitiator,
        reporterSupplier,
        unregisterMetricForDeletedStoreEnabled,
        false);
  }

  /**
   * @param roleScopedStatsEnabled keep current/future stats keyed by version role; see
   *                               {@link #recordVersionedRoleAndTotalStat}.
   */
  public AbstractVeniceAggVersionedStats(
      MetricsRepository metricsRepository,
      ReadOnlyStoreRepository metadataRepository,
      Supplier<STATS> statsInitiator,
      StatsSupplier<STATS_REPORTER> reporterSupplier,
      boolean unregisterMetricForDeletedStoreEnabled,
      boolean roleScopedStatsEnabled) {
    this(
        metricsRepository,
        metadataRepository,
        statsInitiator,
        reporterSupplier,
        unregisterMetricForDeletedStoreEnabled,
        roleScopedStatsEnabled,
        false);
  }

  /**
   * @param unregisterMetricForAbsentFutureVersionEnabled register a store's {@code <store>_future} reporter only while
   *                                                      the store has a future version
   */
  public AbstractVeniceAggVersionedStats(
      MetricsRepository metricsRepository,
      ReadOnlyStoreRepository metadataRepository,
      Supplier<STATS> statsInitiator,
      StatsSupplier<STATS_REPORTER> reporterSupplier,
      boolean unregisterMetricForDeletedStoreEnabled,
      boolean roleScopedStatsEnabled,
      boolean unregisterMetricForAbsentFutureVersionEnabled) {
    this.metadataRepository = metadataRepository;
    this.metricsRepository = metricsRepository;
    this.statsInitiator = statsInitiator;
    this.reporterSupplier = reporterSupplier;

    this.aggStats = new VeniceConcurrentHashMap<>();
    this.unregisterMetricForDeletedStoreEnabled = unregisterMetricForDeletedStoreEnabled;
    this.roleScopedStatsEnabled = roleScopedStatsEnabled;
    this.unregisterMetricForAbsentFutureVersionEnabled = unregisterMetricForAbsentFutureVersionEnabled;
    metadataRepository.registerStoreDataChangedListener(this);
    loadAllStats();
  }

  public synchronized void loadAllStats() {
    metadataRepository.getAllStores().forEach(store -> {
      addStore(store);
      updateTotalStats(store.getName());
    });
  }

  protected void recordVersionedAndTotalStat(String storeName, int version, Consumer<STATS> function) {
    if (isStoreMetricsSuppressed(storeName)) {
      return;
    }
    VeniceVersionedStats<STATS, STATS_REPORTER> stats = getVersionedStats(storeName);
    Utils.computeIfNotNull(stats.getTotalStats(), function);
    Utils.computeIfNotNull(stats.getStats(version), function);
  }

  /**
   * Like {@link #recordVersionedAndTotalStat}, but also records into the stats for the version's role at record time,
   * so unread values don't move from future to current on version swap.
   */
  protected void recordVersionedRoleAndTotalStat(String storeName, int version, Consumer<STATS> function) {
    if (isStoreMetricsSuppressed(storeName)) {
      return;
    }
    VeniceVersionedStats<STATS, STATS_REPORTER> stats = getVersionedStats(storeName);
    Utils.computeIfNotNull(stats.getTotalStats(), function);
    Utils.computeIfNotNull(stats.getStats(version), function);
    Utils.computeIfNotNull(stats.getRoleStats(version), function);
  }

  protected final boolean isStoreMetricsSuppressed(String storeName) {
    return VeniceMetricsRepository.isStoreMetricsSuppressed(metricsRepository, storeName);
  }

  protected STATS getTotalStats(String storeName) {
    return getVersionedStats(storeName).getTotalStats();
  }

  protected STATS getStats(String storeName, int version) {
    return getVersionedStats(storeName).getStats(version);
  }

  protected void registerConditionalStats(String storeName) {
    getVersionedStats(storeName).registerConditionalStats();
  }

  private VeniceVersionedStats<STATS, STATS_REPORTER> getVersionedStats(String storeName) {
    VeniceVersionedStats<STATS, STATS_REPORTER> stats = aggStats.get(storeName);
    if (stats == null) {
      Store store = metadataRepository.getStoreOrThrow(storeName);
      stats = addStore(store);
      updateTotalStats(storeName);
    }
    return stats;
  }

  /**
   * Applies version info to a VeniceVersionedStats object. This is the core logic shared by both
   * {@link #addStore(Store)} (initialization) and {@link #updateStatsVersionInfo(String, List, int)}
   * (updates).
   *
   * <p>Guards both setCurrentVersion and setFutureVersion with equality checks. This is critical
   * because both methods have side effects: they call {@link VeniceVersionedStats#getStats(int)}
   * which creates a new stats entry if absent, then wire that entry to the reporter via
   * setCurrentStats/setFutureStats. Calling either with NON_EXISTING_VERSION would create a
   * stats entry with version 0.
   */
  private void applyVersionInfo(
      VeniceVersionedStats<STATS, STATS_REPORTER> versionedStats,
      String storeName,
      List<Version> existingVersions,
      int newCurrentVersion) {
    if (newCurrentVersion != versionedStats.getCurrentVersion()) {
      versionedStats.setCurrentVersion(newCurrentVersion);
    }

    List<Integer> existingVersionNumbers =
        existingVersions.stream().map(Version::getNumber).collect(Collectors.toList());

    // remove old versions except version 0. Version 0 is the default version when a store is created. Since no one will
    // report to it, it is always "empty". We use it to reset reporters. eg. when a topic goes from in-flight to
    // current, we reset in-flight reporter to version 0.
    versionedStats.getAllVersionNumbers()
        .stream()
        .filter(versionNum -> !existingVersionNumbers.contains(versionNum) && versionNum != NON_EXISTING_VERSION)
        .forEach(versionNum -> {
          versionedStats.removeVersion(versionNum);
          cleanupVersionResources(storeName, versionNum);
        });

    for (Version version: existingVersions) {
      versionedStats.addVersion(version.getNumber());
    }
    int futureVersion = OtelVersionedStatsUtils.computeFutureVersion(existingVersions);

    if (futureVersion != versionedStats.getFutureVersion()) {
      versionedStats.setFutureVersion(futureVersion);
    }

    onVersionInfoUpdated(storeName, versionedStats.getCurrentVersion(), versionedStats.getFutureVersion());
  }

  /**
   * Adds a store and initializes its version info. Uses computeIfAbsent for thread-safety,
   * ensuring version info is always initialized exactly once when the store is first added.
   */
  protected VeniceVersionedStats<STATS, STATS_REPORTER> addStore(Store store) {
    return aggStats.computeIfAbsent(store.getName(), s -> {
      VeniceVersionedStats<STATS, STATS_REPORTER> newStats = new VeniceVersionedStats<>(
          metricsRepository,
          s,
          statsInitiator,
          reporterSupplier,
          roleScopedStatsEnabled,
          unregisterMetricForAbsentFutureVersionEnabled);
      applyVersionInfo(newStats, store.getName(), store.getVersions(), store.getCurrentVersion());
      return newStats;
    });
  }

  protected void updateStatsVersionInfo(String storeName, List<Version> existingVersions, int newCurrentVersion) {
    VeniceVersionedStats<STATS, STATS_REPORTER> versionedStats = getVersionedStats(storeName);
    applyVersionInfo(versionedStats, storeName, existingVersions, newCurrentVersion);
    updateTotalStats(storeName);
  }

  @Override
  public void handleStoreCreated(Store store) {
    addStore(store);
  }

  @Override
  public void handleStoreDeleted(String storeName) {
    VeniceVersionedStats<STATS, STATS_REPORTER> stats = aggStats.remove(storeName);
    if (stats == null) {
      LOGGER.debug("Trying to delete stats but store '{}' is not in the metric list.", storeName);
    } else if (unregisterMetricForDeletedStoreEnabled) {
      stats.unregisterStats();
    }
  }

  @Override
  public void handleStoreChanged(Store store) {
    updateStatsVersionInfo(store.getName(), store.getVersions(), store.getCurrentVersion());
  }

  /**
   * return {@link Store#NON_EXISTING_VERSION} if future version doesn't exist.
   */
  protected int getFutureVersion(String storeName) {
    return getVersionedStats(storeName).getFutureVersion();
  }

  /**
   * return {@link Store#NON_EXISTING_VERSION} if current version doesn't exist.
   */
  protected int getCurrentVersion(String storeName) {
    return getVersionedStats(storeName).getCurrentVersion();
  }

  /**
   * Some versioned stats might always increasing; in this case, the value in the total stats should be updated with
   * the aggregated values across the new version list.
   */
  protected void updateTotalStats(String storeName) {
    // no-op
  }

  /**
   * Hook method called when version info is updated for a store.
   * Subclasses can override this to update existing OTel stats with new version info.
   *
   * <p><b>WARNING:</b> This method may be called from within {@code aggStats.computeIfAbsent}
   * in {@link #addStore(Store)}. Implementations MUST NOT call {@link #getCurrentVersion},
   * {@link #getFutureVersion}, or {@link #getVersionedStats} — these re-enter {@code aggStats}
   * and cause a deadlock or IllegalStateException. Use {@code computeIfPresent} on the subclass's
   * own OTel stats map to update existing entries only.
   */
  protected void onVersionInfoUpdated(String storeName, int currentVersion, int futureVersion) {
    // no-op by default
  }

  /**
   * Hook method for subclasses to clean up version-specific resources (e.g., OTel stats)
   * when a version is removed. Same re-entrance warning as {@link #onVersionInfoUpdated}.
   */
  protected void cleanupVersionResources(String storeName, int version) {
    // no-op by default
  }
}
