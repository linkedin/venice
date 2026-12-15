package com.linkedin.davinci.stats.ingestion.heartbeat;

import com.google.common.annotations.VisibleForTesting;
import com.linkedin.davinci.stats.AbstractVeniceAggVersionedStats;
import com.linkedin.venice.meta.ReadOnlyStoreRepository;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.stats.StatsSupplier;
import com.linkedin.venice.stats.dimensions.ReplicaState;
import com.linkedin.venice.stats.dimensions.ReplicaType;
import com.linkedin.venice.stats.dimensions.VeniceChunkingStatus;
import com.linkedin.venice.stats.dimensions.VeniceRegionLocality;
import com.linkedin.venice.stats.dimensions.VeniceReplicationMode;
import com.linkedin.venice.stats.dimensions.VeniceStoreWriteType;
import com.linkedin.venice.utils.concurrent.VeniceConcurrentHashMap;
import io.tehuti.metrics.MetricsRepository;
import java.util.Map;
import java.util.function.Supplier;


/**
 * Manages Tehuti and OTel heartbeat/record-level delay stats per store.
 *
 * <p><b>OTel stats lifecycle:</b> OTel stats are created lazily on first metric recording via
 * {@link #getOrCreateHeartbeatOtelStats} and {@link #getOrCreateRecordLevelDelayOtelStats}.
 * Version info updates from {@link #handleStoreChanged} propagate to existing OTel stats
 * via {@link #onVersionInfoUpdated} ({@code computeIfPresent}). See
 * {@link #getOrCreateHeartbeatOtelStats} for why version info is fetched outside the lambda.
 */
public class HeartbeatVersionedStats extends AbstractVeniceAggVersionedStats<HeartbeatStat, HeartbeatStatReporter> {
  private final Map<HeartbeatKey, IngestionTimestampEntry> leaderMonitors;
  private final Map<HeartbeatKey, IngestionTimestampEntry> followerMonitors;

  // OpenTelemetry metrics per store
  private final Map<String, HeartbeatOtelStats> heartbeatOtelStatsMap;
  private final Map<String, RecordLevelDelayOtelStats> recordLevelDelayOtelStatsMap;
  private final String clusterName;

  // Time supplier for testability: defaults to System.currentTimeMillis()
  private Supplier<Long> currentTimeSupplier = System::currentTimeMillis;

  public HeartbeatVersionedStats(
      MetricsRepository metricsRepository,
      ReadOnlyStoreRepository metadataRepository,
      Supplier<HeartbeatStat> statsInitiator,
      StatsSupplier<HeartbeatStatReporter> reporterSupplier,
      Map<HeartbeatKey, IngestionTimestampEntry> leaderMonitors,
      Map<HeartbeatKey, IngestionTimestampEntry> followerMonitors,
      String clusterName,
      boolean unregisterMetricForAbsentFutureVersionEnabled) {
    super(
        metricsRepository,
        metadataRepository,
        statsInitiator,
        reporterSupplier,
        true,
        false,
        unregisterMetricForAbsentFutureVersionEnabled);
    this.leaderMonitors = leaderMonitors;
    this.followerMonitors = followerMonitors;
    this.clusterName = clusterName;
    this.heartbeatOtelStatsMap = new VeniceConcurrentHashMap<>();
    this.recordLevelDelayOtelStatsMap = new VeniceConcurrentHashMap<>();
  }

  public void recordLeaderLag(
      String storeName,
      int version,
      String region,
      long heartbeatTs,
      VeniceStoreWriteType writeType,
      VeniceChunkingStatus chunkingStatus,
      VeniceRegionLocality locality,
      VeniceReplicationMode replicationMode) {
    if (isStoreMetricsSuppressed(storeName)) {
      return;
    }
    // Calculate current time and delay once for both Tehuti and OTel metrics
    long currentTime = currentTimeSupplier.get();
    long delay = currentTime - heartbeatTs;

    // Tehuti metrics
    getStats(storeName, version).recordReadyToServeLeaderLag(region, delay, currentTime);

    // OTel metrics
    getOrCreateHeartbeatOtelStats(storeName).recordHeartbeatDelayOtelMetrics(
        version,
        region,
        ReplicaType.LEADER,
        ReplicaState.READY_TO_SERVE, // Leaders are always ready to serve
        writeType,
        chunkingStatus,
        locality,
        replicationMode,
        delay);
  }

  public void recordFollowerLag(
      String storeName,
      int version,
      String region,
      long heartbeatTs,
      boolean isReadyToServe,
      VeniceStoreWriteType writeType,
      VeniceChunkingStatus chunkingStatus,
      VeniceRegionLocality locality,
      VeniceReplicationMode replicationMode) {
    if (isStoreMetricsSuppressed(storeName)) {
      return;
    }
    // Calculate current time and delay once for all metrics
    long currentTime = currentTimeSupplier.get();
    long delay = currentTime - heartbeatTs;

    // If the partition is ready to serve, report it's lag to the main lag metric. Otherwise, report it
    // to the catch up metric.
    // The metric which isn't updated is squelched by reporting delay=0 (to appear caught up and mute alerts)
    long readyToServeDelay = isReadyToServe ? delay : 0;
    long catchingUpDelay = isReadyToServe ? 0 : delay;

    // Record to both Tehuti sensors (one gets actual delay, other gets 0 for squelching)
    getStats(storeName, version).recordReadyToServeFollowerLag(region, readyToServeDelay, currentTime);
    getStats(storeName, version).recordCatchingUpFollowerLag(region, catchingUpDelay, currentTime);

    // Record to both OTel dimensions (one gets actual delay, other gets 0 for squelching)
    HeartbeatOtelStats otelStats = getOrCreateHeartbeatOtelStats(storeName);
    otelStats.recordHeartbeatDelayOtelMetrics(
        version,
        region,
        ReplicaType.FOLLOWER,
        ReplicaState.READY_TO_SERVE,
        writeType,
        chunkingStatus,
        locality,
        replicationMode,
        readyToServeDelay);
    otelStats.recordHeartbeatDelayOtelMetrics(
        version,
        region,
        ReplicaType.FOLLOWER,
        ReplicaState.CATCHING_UP,
        writeType,
        chunkingStatus,
        locality,
        replicationMode,
        catchingUpDelay);
  }

  public void recordLeaderRecordLag(
      String storeName,
      int version,
      String region,
      long recordTs,
      VeniceStoreWriteType writeType,
      VeniceChunkingStatus chunkingStatus,
      VeniceRegionLocality locality,
      VeniceReplicationMode replicationMode) {
    if (isStoreMetricsSuppressed(storeName)) {
      return;
    }
    long currentTime = currentTimeSupplier.get();
    long delay = currentTime - recordTs;

    // OTel metrics only (no Tehuti for record-level delays)
    getOrCreateRecordLevelDelayOtelStats(storeName).recordRecordDelayOtelMetrics(
        version,
        region,
        ReplicaType.LEADER,
        ReplicaState.READY_TO_SERVE, // Leaders are always ready to serve
        writeType,
        chunkingStatus,
        locality,
        replicationMode,
        delay);
  }

  public void recordFollowerRecordLag(
      String storeName,
      int version,
      String region,
      long recordTs,
      boolean isReadyToServe,
      VeniceStoreWriteType writeType,
      VeniceChunkingStatus chunkingStatus,
      VeniceRegionLocality locality,
      VeniceReplicationMode replicationMode) {
    if (isStoreMetricsSuppressed(storeName)) {
      return;
    }
    long currentTime = currentTimeSupplier.get();
    long delay = currentTime - recordTs;

    long readyToServeDelay = isReadyToServe ? delay : 0;
    long catchingUpDelay = isReadyToServe ? 0 : delay;

    // OTel metrics only (no Tehuti for record-level delays)
    RecordLevelDelayOtelStats otelStats = getOrCreateRecordLevelDelayOtelStats(storeName);
    otelStats.recordRecordDelayOtelMetrics(
        version,
        region,
        ReplicaType.FOLLOWER,
        ReplicaState.READY_TO_SERVE,
        writeType,
        chunkingStatus,
        locality,
        replicationMode,
        readyToServeDelay);
    otelStats.recordRecordDelayOtelMetrics(
        version,
        region,
        ReplicaType.FOLLOWER,
        ReplicaState.CATCHING_UP,
        writeType,
        chunkingStatus,
        locality,
        replicationMode,
        catchingUpDelay);
  }

  /** No-op: heartbeat stats are loaded lazily when the first heartbeat/record arrives. */
  @Override
  public synchronized void loadAllStats() {
    // No-op
  }

  @Override
  public void handleStoreCreated(Store store) {
    // No-op
  }

  @Override
  public void handleStoreDeleted(String storeName) {
    try {
      super.handleStoreDeleted(storeName);
    } finally {
      HeartbeatOtelStats otelStats = heartbeatOtelStatsMap.remove(storeName);
      if (otelStats != null) {
        otelStats.close();
      }
      RecordLevelDelayOtelStats recordStats = recordLevelDelayOtelStatsMap.remove(storeName);
      if (recordStats != null) {
        recordStats.close();
      }
    }
  }

  @Override
  public void handleStoreChanged(Store store) {
    if (isStoreAssignedToThisNode(store.getName())) {
      updateStatsVersionInfo(store.getName(), store.getVersions(), store.getCurrentVersion());
    }
  }

  /** Updates version info for existing OTel stats. No null guard needed: lazy loading means
   *  this is never called from the super() constructor. */
  @Override
  protected void onVersionInfoUpdated(String storeName, int currentVersion, int futureVersion) {
    heartbeatOtelStatsMap.computeIfPresent(storeName, (store, stats) -> {
      stats.updateVersionInfo(currentVersion, futureVersion);
      return stats;
    });
    recordLevelDelayOtelStatsMap.computeIfPresent(storeName, (store, stats) -> {
      stats.updateVersionInfo(currentVersion, futureVersion);
      return stats;
    });
  }

  boolean isStoreAssignedToThisNode(String store) {
    if (leaderMonitors == null || followerMonitors == null) {
      // TODO: We have to do this because theres a self call in the constructor
      // of the superclass of this class. We shouldn't have to do this
      return false;
    }
    for (HeartbeatKey key: leaderMonitors.keySet()) {
      if (key.storeName.equals(store)) {
        return true;
      }
    }
    for (HeartbeatKey key: followerMonitors.keySet()) {
      if (key.storeName.equals(store)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Gets or creates heartbeat OTel stats for a store. {@code getCurrentVersion}/{@code getFutureVersion}
   * are called <b>before</b> {@code computeIfAbsent} because they can trigger
   * {@code addStore} → {@code onVersionInfoUpdated} → {@code heartbeatOtelStatsMap.computeIfPresent},
   * which would re-enter this same map from inside the lambda (violates ConcurrentHashMap contract).
   * The {@code get()} fast-path skips these calls when stats already exist.
   */
  private HeartbeatOtelStats getOrCreateHeartbeatOtelStats(String storeName) {
    HeartbeatOtelStats existing = heartbeatOtelStatsMap.get(storeName);
    if (existing != null) {
      return existing;
    }
    int currentVersion = getCurrentVersion(storeName);
    int futureVersion = getFutureVersion(storeName);
    return heartbeatOtelStatsMap.computeIfAbsent(storeName, key -> {
      HeartbeatOtelStats stats = new HeartbeatOtelStats(getMetricsRepository(), storeName, clusterName);
      stats.updateVersionInfo(currentVersion, futureVersion);
      return stats;
    });
  }

  /**
   * Same pattern as {@link #getOrCreateHeartbeatOtelStats}. SLO classification dimensions
   * (write type, chunking, locality) are now caller-supplied on every emit call — see
   * {@link #emitPerRecordLeaderOtelMetric} / {@link #emitPerRecordFollowerOtelMetric}.
   */
  private RecordLevelDelayOtelStats getOrCreateRecordLevelDelayOtelStats(String storeName) {
    RecordLevelDelayOtelStats existing = recordLevelDelayOtelStatsMap.get(storeName);
    if (existing != null) {
      return existing;
    }
    int currentVersion = getCurrentVersion(storeName);
    int futureVersion = getFutureVersion(storeName);
    return recordLevelDelayOtelStatsMap.computeIfAbsent(storeName, key -> {
      RecordLevelDelayOtelStats stats = new RecordLevelDelayOtelStats(getMetricsRepository(), storeName, clusterName);
      stats.updateVersionInfo(currentVersion, futureVersion);
      return stats;
    });
  }

  /**
   * Emits a per-record OTel metric for leader record delay (called per record, not aggregated).
   * Uses {@code get()} as a fast path; falls back to {@code getOrCreate} on first call per store.
   */
  public void emitPerRecordLeaderOtelMetric(
      String storeName,
      int version,
      String region,
      long delay,
      VeniceStoreWriteType writeType,
      VeniceChunkingStatus chunkingStatus,
      VeniceRegionLocality locality,
      VeniceReplicationMode replicationMode) {
    RecordLevelDelayOtelStats otelStats = getOrLazilyCreateRecordLevelDelayOtelStats(storeName);
    if (otelStats == null || !otelStats.emitOtelMetrics()) {
      return;
    }
    otelStats.recordRecordDelayOtelMetrics(
        version,
        region,
        ReplicaType.LEADER,
        ReplicaState.READY_TO_SERVE,
        writeType,
        chunkingStatus,
        locality,
        replicationMode,
        delay);
  }

  /**
   * Emits a per-record OTel metric for follower record delay (called per record, not aggregated).
   * Uses {@code get()} as a fast path; falls back to {@code getOrCreate} on first call per store.
   */
  public void emitPerRecordFollowerOtelMetric(
      String storeName,
      int version,
      String region,
      long delay,
      boolean isReadyToServe,
      VeniceStoreWriteType writeType,
      VeniceChunkingStatus chunkingStatus,
      VeniceRegionLocality locality,
      VeniceReplicationMode replicationMode) {
    RecordLevelDelayOtelStats otelStats = getOrLazilyCreateRecordLevelDelayOtelStats(storeName);
    if (otelStats == null || !otelStats.emitOtelMetrics()) {
      return;
    }
    ReplicaState replicaState = isReadyToServe ? ReplicaState.READY_TO_SERVE : ReplicaState.CATCHING_UP;
    otelStats.recordRecordDelayOtelMetrics(
        version,
        region,
        ReplicaType.FOLLOWER,
        replicaState,
        writeType,
        chunkingStatus,
        locality,
        replicationMode,
        delay);
  }

  /**
   * Fast-path lookup with lazy initialization fallback.
   * Returns null if the store is not found in the metadata repository (e.g., store was deleted).
   */
  private RecordLevelDelayOtelStats getOrLazilyCreateRecordLevelDelayOtelStats(String storeName) {
    RecordLevelDelayOtelStats existing = recordLevelDelayOtelStatsMap.get(storeName);
    if (existing != null) {
      return existing;
    }
    if (!metadataRepository.hasStore(storeName)) {
      return null;
    }
    return getOrCreateRecordLevelDelayOtelStats(storeName);
  }

  @VisibleForTesting
  HeartbeatStat getStatsForTesting(String storeName, int version) {
    return getStats(storeName, version);
  }

  @VisibleForTesting
  HeartbeatOtelStats getOtelStatsForTesting(String storeName) {
    return heartbeatOtelStatsMap.get(storeName);
  }

  @VisibleForTesting
  RecordLevelDelayOtelStats getRecordLevelDelayOtelStatsForTesting(String storeName) {
    return recordLevelDelayOtelStatsMap.get(storeName);
  }

  @VisibleForTesting
  void setCurrentTimeSupplier(Supplier<Long> timeSupplier) {
    this.currentTimeSupplier = timeSupplier;
  }
}
