package com.linkedin.davinci.stats;

import static com.linkedin.venice.meta.Store.NON_EXISTING_VERSION;

import com.linkedin.davinci.stats.OtelVersionedStatsUtils.VersionInfo;
import com.linkedin.venice.common.VeniceSystemStoreUtils;
import com.linkedin.venice.stats.AbstractVeniceStats;
import com.linkedin.venice.stats.StatsSupplier;
import io.tehuti.metrics.MetricsRepository;
import io.tehuti.metrics.stats.AsyncGauge;


public class VeniceVersionedStatsReporter<STATS, STATS_REPORTER extends AbstractVeniceStatsReporter<STATS>>
    extends AbstractVeniceStats {
  // Published as one snapshot so record-time role classification sees a consistent current/future pair.
  private volatile VersionInfo versionInfo = VersionInfo.NON_EXISTING;

  private final String storeName;
  private final StatsSupplier<STATS_REPORTER> statsSupplier;
  private final STATS_REPORTER currentStatsReporter;
  private final STATS_REPORTER totalStatsReporter;
  private final boolean isSystemStore;
  private final boolean unregisterMetricForAbsentFutureVersion;

  // The fields below are guarded by this. The future reporter is null for system stores, and also while there is no
  // future version when unregisterMetricForAbsentFutureVersion is enabled.
  private STATS_REPORTER futureStatsReporter;
  private STATS futureRoleStats;
  private boolean conditionalStatsRegistered;
  private boolean unregistered;

  public VeniceVersionedStatsReporter(
      MetricsRepository metricsRepository,
      String storeName,
      StatsSupplier<STATS_REPORTER> statsSupplier) {
    this(metricsRepository, storeName, statsSupplier, false);
  }

  /**
   * @param unregisterMetricForAbsentFutureVersion register the {@code <store>_future} reporter only while the store
   *                                               has a future version
   */
  public VeniceVersionedStatsReporter(
      MetricsRepository metricsRepository,
      String storeName,
      StatsSupplier<STATS_REPORTER> statsSupplier,
      boolean unregisterMetricForAbsentFutureVersion) {
    super(metricsRepository, storeName);

    this.storeName = storeName;
    this.statsSupplier = statsSupplier;
    this.isSystemStore = VeniceSystemStoreUtils.isSystemStore(storeName);
    this.unregisterMetricForAbsentFutureVersion = unregisterMetricForAbsentFutureVersion;

    registerSensor(
        "current_version",
        new AsyncGauge((ignored1, ignored2) -> versionInfo.getCurrentVersion(), "current_version"));
    registerSensor(
        "future_version",
        new AsyncGauge((ignored1, ignored2) -> versionInfo.getFutureVersion(), "future_version"));

    this.currentStatsReporter = statsSupplier.get(metricsRepository, storeName + "_current", (String) null);
    if (!isSystemStore) {
      // A store starts without a future version.
      this.futureStatsReporter =
          unregisterMetricForAbsentFutureVersion ? null : createFutureStatsReporter(metricsRepository);
      this.totalStatsReporter = statsSupplier.get(metricsRepository, storeName + "_total", (String) null);
    } else {
      this.totalStatsReporter = null;
    }
  }

  public synchronized void registerConditionalStats() {
    if (unregistered) {
      return;
    }
    this.conditionalStatsRegistered = true;
    this.currentStatsReporter.registerConditionalStats();
    if (!isSystemStore) {
      if (futureStatsReporter != null) {
        futureStatsReporter.registerConditionalStats();
      }
      this.totalStatsReporter.registerConditionalStats();
    }
  }

  public synchronized void unregisterStats() {
    this.unregistered = true;
    this.currentStatsReporter.unregisterStats();
    if (!isSystemStore) {
      if (futureStatsReporter != null) {
        futureStatsReporter.unregisterStats();
      }
      this.totalStatsReporter.unregisterStats();
    }
    super.unregisterAllSensors();
  }

  public int getCurrentVersion() {
    return versionInfo.getCurrentVersion();
  }

  public int getFutureVersion() {
    return versionInfo.getFutureVersion();
  }

  public VersionInfo getVersionInfo() {
    return versionInfo;
  }

  public synchronized void setCurrentStats(int version, STATS stats) {
    versionInfo = new VersionInfo(version, versionInfo.getFutureVersion());
    linkStatsWithReporter(currentStatsReporter, stats);
  }

  public synchronized void setFutureStats(int version, STATS stats) {
    versionInfo = new VersionInfo(versionInfo.getCurrentVersion(), version);
    if (unregisterMetricForAbsentFutureVersion && !isSystemStore) {
      if (version == NON_EXISTING_VERSION) {
        if (futureStatsReporter != null) {
          futureStatsReporter.unregisterStats();
          futureStatsReporter = null;
        }
        return;
      }
      if (futureStatsReporter == null && !unregistered) {
        STATS_REPORTER reporter = createFutureStatsReporter(getMetricsRepository());
        reporter.setStats(stats);
        if (conditionalStatsRegistered) {
          // After setStats, since some conditional stats depend on the linked stats (e.g. A/A ingestion).
          reporter.registerConditionalStats();
        }
        futureStatsReporter = reporter;
        return;
      }
    }
    linkStatsWithReporter(futureStatsReporter, stats);
  }

  public void setTotalStats(STATS totalStats) {
    linkStatsWithReporter(totalStatsReporter, totalStats);
  }

  /** Links role-scoped stats once; unlike {@link #setCurrentStats}, they are not re-pointed on swap. */
  public synchronized void setRoleStats(STATS currentRoleStats, STATS futureRoleStats) {
    this.futureRoleStats = futureRoleStats;
    currentStatsReporter.setRoleStats(currentRoleStats);
    if (futureStatsReporter != null) {
      futureStatsReporter.setRoleStats(futureRoleStats);
    }
  }

  /** Creating the reporter registers its sensors, the same way as at store setup. */
  private STATS_REPORTER createFutureStatsReporter(MetricsRepository metricsRepository) {
    STATS_REPORTER reporter = statsSupplier.get(metricsRepository, storeName + "_future", (String) null);
    reporter.setRoleStats(futureRoleStats);
    return reporter;
  }

  private void linkStatsWithReporter(STATS_REPORTER reporter, STATS stats) {
    if (reporter != null) {
      reporter.setStats(stats);
    }
  }
}
