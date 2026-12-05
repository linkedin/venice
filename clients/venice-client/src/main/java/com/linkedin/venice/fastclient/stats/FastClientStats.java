package com.linkedin.venice.fastclient.stats;

import static com.linkedin.venice.client.stats.ClientMetricEntity.RETRY_CALL_COUNT;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.METADATA_STALENESS_DURATION;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RECORD_CACHE_ENTRY_COUNT;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RECORD_CACHE_HIT_CALL_TIME;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RECORD_CACHE_HIT_COUNT;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RECORD_CACHE_READ_FAILURE_COUNT;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RECORD_CACHE_SIZE;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.REQUEST_FANOUT_COUNT;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RETRY_REQUEST_WIN_COUNT;
import static com.linkedin.venice.stats.ClientType.FAST_CLIENT;
import static com.linkedin.venice.stats.dimensions.RequestRetryType.ERROR_RETRY;
import static com.linkedin.venice.stats.dimensions.RequestRetryType.LONG_TAIL_RETRY;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.metrics.ModuleMetricEntityInterface.getUniqueMetricEntities;

import com.linkedin.venice.client.stats.BasicClientStats;
import com.linkedin.venice.client.stats.ClientStats;
import com.linkedin.venice.fastclient.cache.FastClientRecordCache;
import com.linkedin.venice.read.RequestType;
import com.linkedin.venice.stats.OpenTelemetryMetricsSetup;
import com.linkedin.venice.stats.TehutiUtils;
import com.linkedin.venice.stats.VeniceOpenTelemetryMetricsRepository;
import com.linkedin.venice.stats.dimensions.RejectionReason;
import com.linkedin.venice.stats.dimensions.RequestFanoutType;
import com.linkedin.venice.stats.dimensions.RequestRetryType;
import com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions;
import com.linkedin.venice.stats.metrics.AsyncMetricEntityStateBase;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.stats.metrics.MetricEntityStateBase;
import com.linkedin.venice.stats.metrics.MetricEntityStateOneEnum;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityInterface;
import com.linkedin.venice.stats.metrics.TehutiMetricNameEnum;
import io.opentelemetry.api.common.Attributes;
import io.tehuti.Metric;
import io.tehuti.metrics.MetricsRepository;
import io.tehuti.metrics.Sensor;
import io.tehuti.metrics.stats.AsyncGauge;
import io.tehuti.metrics.stats.Avg;
import io.tehuti.metrics.stats.Max;
import io.tehuti.metrics.stats.OccurrenceRate;
import io.tehuti.metrics.stats.Rate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;


public class FastClientStats extends ClientStats {
  /**
   * Returns the enum classes that compose {@link #FAST_CLIENT_METRIC_ENTITIES}: the thin-client ones plus
   * {@link FastClientMetricEntity}. This is the single source of truth used by both production aggregation and tests.
   */
  public static List<Class<? extends ModuleMetricEntityInterface>> getFastClientMetricEntityEnumClasses() {
    List<Class<? extends ModuleMetricEntityInterface>> enumClasses =
        new ArrayList<>(BasicClientStats.getMetricEntityEnumClasses());
    enumClasses.add(FastClientMetricEntity.class);
    return enumClasses;
  }

  /**
   * Every metric entity a Fast Client emits. Pass it to {@code VeniceMetricsConfig.Builder#setMetricEntities} so Fast
   * Client histograms such as {@link FastClientMetricEntity#RECORD_CACHE_HIT_CALL_TIME} use exponential buckets.
   */
  public static final Collection<MetricEntity> FAST_CLIENT_METRIC_ENTITIES =
      getUniqueMetricEntities(getFastClientMetricEntityEnumClasses());

  private final String storeName;
  private final boolean storeLoadControllerEnabled;

  private volatile MetricEntityStateOneEnum<RejectionReason> noAvailableReplicaRequestCount;
  private volatile MetricEntityStateOneEnum<RejectionReason> rejectedRequestCountByLoadController;
  private final Sensor dualReadFastClientSlowerRequestCountSensor;
  private final Sensor dualReadFastClientSlowerRequestRatioSensor;
  private final Sensor dualReadFastClientErrorThinClientSucceedRequestCountSensor;
  private final Sensor dualReadFastClientErrorThinClientSucceedRequestRatioSensor;
  private final Sensor dualReadThinClientFastClientLatencyDeltaSensor;

  private final Sensor leakedRequestCountSensor;
  private volatile MetricEntityStateOneEnum<RejectionReason> rejectionRatio;

  // OTel metrics
  private volatile MetricEntityStateOneEnum<RequestRetryType> longTailRetry;
  private volatile MetricEntityStateOneEnum<RequestRetryType> errorRetry;
  private volatile MetricEntityStateBase retryRequestWin;
  private volatile AsyncMetricEntityStateBase metadataStalenessHighWatermark;
  private volatile MetricEntityStateOneEnum<RequestFanoutType> retryFanoutSize;
  private volatile MetricEntityStateOneEnum<RequestFanoutType> originalFanoutSize;
  private volatile MetricEntityStateBase recordCacheHitCount;
  private volatile MetricEntityStateBase recordCacheHitCallTime;
  private volatile MetricEntityStateBase recordCacheReadFailureCount;
  /** Store and cluster dimensions, without the request method, for store-level async gauges. */
  private volatile Map<VeniceMetricsDimensions, String> storeLevelDimensionsMap;
  private volatile Attributes storeLevelAttributes;
  /** The shared cache whose size the gauges report. Guarded by {@code this}, like the gauges below. */
  private FastClientRecordCache gaugedRecordCache;
  private AsyncMetricEntityStateBase recordCacheEntryCount;
  private AsyncMetricEntityStateBase recordCacheSize;
  private long cacheTimeStampInMs = 0;

  /**
   * Preserves registration of all optional feature metrics for callers without client feature flags.
   */
  public static FastClientStats getClientStats(
      MetricsRepository metricsRepository,
      String statsPrefix,
      String storeName,
      RequestType requestType) {
    return getClientStats(metricsRepository, statsPrefix, storeName, requestType, true, true);
  }

  /**
   * Registers optional feature metrics only when the corresponding client feature is enabled.
   */
  public static FastClientStats getClientStats(
      MetricsRepository metricsRepository,
      String statsPrefix,
      String storeName,
      RequestType requestType,
      boolean dualReadEnabled,
      boolean storeLoadControllerEnabled) {
    String metricName = statsPrefix.isEmpty() ? storeName : statsPrefix + "." + storeName;
    return new FastClientStats(metricsRepository, metricName, requestType, dualReadEnabled, storeLoadControllerEnabled);
  }

  private FastClientStats(
      MetricsRepository metricsRepository,
      String storeName,
      RequestType requestType,
      boolean dualReadEnabled,
      boolean storeLoadControllerEnabled) {
    super(metricsRepository, storeName, requestType, FAST_CLIENT);

    this.storeName = storeName;
    this.storeLoadControllerEnabled = storeLoadControllerEnabled;

    buildFastClientOtelStats();

    if (dualReadEnabled) {
      Rate requestRate = getRequestRate();
      Rate fastClientSlowerRequestRate = new OccurrenceRate();
      this.dualReadFastClientSlowerRequestCountSensor =
          registerSensor("dual_read_fastclient_slower_request_count", fastClientSlowerRequestRate);
      this.dualReadFastClientSlowerRequestRatioSensor = registerSensor(
          new TehutiUtils.SimpleRatioStat(
              fastClientSlowerRequestRate,
              requestRate,
              "dual_read_fastclient_slower_request_ratio"));
      Rate fastClientErrorThinClientSucceedRequestRate = new OccurrenceRate();
      this.dualReadFastClientErrorThinClientSucceedRequestCountSensor = registerSensor(
          "dual_read_fastclient_error_thinclient_succeed_request_count",
          fastClientErrorThinClientSucceedRequestRate);
      this.dualReadFastClientErrorThinClientSucceedRequestRatioSensor = registerSensor(
          new TehutiUtils.SimpleRatioStat(
              fastClientErrorThinClientSucceedRequestRate,
              requestRate,
              "dual_read_fastclient_error_thinclient_succeed_request_ratio"));
      this.dualReadThinClientFastClientLatencyDeltaSensor =
          registerSensorWithDetailedPercentiles("dual_read_thinclient_fastclient_latency_delta", new Max(), new Avg());
    } else {
      Sensor noopSensor = metricsRepository.getNoopSensor("dual_read");
      this.dualReadFastClientSlowerRequestCountSensor = noopSensor;
      this.dualReadFastClientSlowerRequestRatioSensor = noopSensor;
      this.dualReadFastClientErrorThinClientSucceedRequestCountSensor = noopSensor;
      this.dualReadFastClientErrorThinClientSucceedRequestRatioSensor = noopSensor;
      this.dualReadThinClientFastClientLatencyDeltaSensor = noopSensor;
    }
    this.leakedRequestCountSensor = registerSensor("leaked_request_count", new OccurrenceRate());
  }

  /**
   * Register the size gauges once for the dispatcher's shared cache, on the SINGLE_GET stats. Batch reads use the same
   * cache, so they must not register a second set. The gauges carry store and cluster only. As with other client
   * metrics, independent clients sharing a repository need distinct stats prefixes.
   * No-op when OpenTelemetry is disabled: these metrics have no Tehuti equivalent.
   */
  public synchronized void registerCacheGauges(FastClientRecordCache cache) {
    if (getRequestType() != RequestType.SINGLE_GET) {
      throw new IllegalStateException("Cache gauges belong to the shared store/client namespace");
    }
    if (gaugedRecordCache == null) {
      gaugedRecordCache = cache;
      buildRecordCacheGauges();
    }
  }

  /**
   * Close the size gauges of {@code cache} so the OTel SDK drops their callbacks and no longer references the cache.
   * Other client metrics keep reporting. A cache that is not the registered one (for example one that was replaced
   * by a newer client using the same stats) is ignored.
   */
  public synchronized void unregisterCacheGauges(FastClientRecordCache cache) {
    if (gaugedRecordCache == cache) {
      closeRecordCacheGauges();
      gaugedRecordCache = null;
    }
  }

  /** (Re)creates the gauges for {@link #gaugedRecordCache} with the current dimensions. Caller holds {@code this}. */
  private void buildRecordCacheGauges() {
    closeRecordCacheGauges();
    FastClientRecordCache cache = gaugedRecordCache;
    if (cache == null || !emitOpenTelemetryMetrics()) {
      return;
    }
    recordCacheEntryCount = AsyncMetricEntityStateBase.create(
        RECORD_CACHE_ENTRY_COUNT.getMetricEntity(),
        otelRepository,
        storeLevelDimensionsMap,
        storeLevelAttributes,
        cache::getEntryCount);
    recordCacheSize = AsyncMetricEntityStateBase.create(
        RECORD_CACHE_SIZE.getMetricEntity(),
        otelRepository,
        storeLevelDimensionsMap,
        storeLevelAttributes,
        cache::getEstimatedWeightInBytes);
  }

  /** Caller holds {@code this}. */
  private void closeRecordCacheGauges() {
    if (recordCacheEntryCount != null) {
      otelRepository
          .closeObservableInstrument(RECORD_CACHE_ENTRY_COUNT.getMetricEntity(), recordCacheEntryCount.getOtelMetric());
      recordCacheEntryCount = null;
    }
    if (recordCacheSize != null) {
      otelRepository.closeObservableInstrument(RECORD_CACHE_SIZE.getMetricEntity(), recordCacheSize.getOtelMetric());
      recordCacheSize = null;
    }
  }

  /**
   * Successful per-key cache lookup plus metadata resolution, decompression and deserialization, in milliseconds.
   * Excludes key serialization, routing, callbacks and remote fetches. Misses and failures are not samples.
   */
  public void recordCacheHitLatency(double latencyInMs) {
    recordCacheHitCallTime.record(latencyInMs);
  }

  /** One count per failed cache read. Logs retain the failure phase. */
  public void recordCacheReadFailure() {
    recordCacheReadFailureCount.record(1);
  }

  /** Bounded execution phases, not exception classes or messages. Metadata includes compressor/deserializer resolution. */
  public enum CacheReadFailureReason {
    METADATA, DECOMPRESSION, DESERIALIZATION
  }

  public void recordCacheHitKeyCount(int keyCount) {
    recordCacheHitCount.record(keyCount);
  }

  /**
   * Builds (or rebuilds) the {@link com.linkedin.venice.stats.metrics.MetricEntityState}-backed
   * wrappers declared on this class that depend on {@link #baseDimensionsMap} /
   * {@link #baseAttributes}. Called once from the constructor and again from
   * {@link #rebuildOtelStats()} so this class's metrics pick up updated dimension values.
   */
  private void buildFastClientOtelStats() {
    this.noAvailableReplicaRequestCount = MetricEntityStateOneEnum.create(
        FastClientMetricEntity.REQUEST_REJECTION_COUNT.getMetricEntity(),
        otelRepository,
        (sensorName, stats) -> registerSensor(sensorName, stats),
        FastClientTehutiMetricName.NO_AVAILABLE_REPLICA_REQUEST_COUNT,
        Collections.singletonList(new OccurrenceRate()),
        baseDimensionsMap,
        RejectionReason.class);

    if (storeLoadControllerEnabled) {
      this.rejectedRequestCountByLoadController = MetricEntityStateOneEnum.create(
          FastClientMetricEntity.REQUEST_REJECTION_COUNT.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensor(sensorName, stats),
          FastClientTehutiMetricName.REJECTED_REQUEST_COUNT_BY_LOAD_CONTROLLER,
          Collections.singletonList(new OccurrenceRate()),
          baseDimensionsMap,
          RejectionReason.class);

      this.rejectionRatio = MetricEntityStateOneEnum.create(
          FastClientMetricEntity.REQUEST_REJECTION_RATIO.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensor(sensorName, stats),
          FastClientTehutiMetricName.REJECTION_RATIO,
          Arrays.asList(new Avg(), new Max()),
          baseDimensionsMap,
          RejectionReason.class);
    } else {
      // Omitting the OTel repository and Tehuti registration makes these states no-ops for both backends.
      this.rejectedRequestCountByLoadController = MetricEntityStateOneEnum
          .create(FastClientMetricEntity.REQUEST_REJECTION_COUNT.getMetricEntity(), null, null, RejectionReason.class);
      this.rejectionRatio = MetricEntityStateOneEnum
          .create(FastClientMetricEntity.REQUEST_REJECTION_RATIO.getMetricEntity(), null, null, RejectionReason.class);
    }

    this.longTailRetry = MetricEntityStateOneEnum.create(
        RETRY_CALL_COUNT.getMetricEntity(),
        otelRepository,
        (sensorName, stats) -> registerSensor(sensorName, stats),
        FastClientTehutiMetricName.LONG_TAIL_RETRY_REQUEST,
        Collections.singletonList(new OccurrenceRate()),
        baseDimensionsMap,
        RequestRetryType.class);
    this.errorRetry = MetricEntityStateOneEnum.create(
        RETRY_CALL_COUNT.getMetricEntity(),
        otelRepository,
        (sensorName, stats) -> registerSensor(sensorName, stats),
        FastClientTehutiMetricName.ERROR_RETRY_REQUEST,
        Collections.singletonList(new OccurrenceRate()),
        baseDimensionsMap,
        RequestRetryType.class);

    this.retryRequestWin = MetricEntityStateBase.create(
        RETRY_REQUEST_WIN_COUNT.getMetricEntity(),
        otelRepository,
        (sensorName, stats) -> registerSensor(sensorName, stats),
        FastClientTehutiMetricName.RETRY_REQUEST_WIN,
        Collections.singletonList(new OccurrenceRate()),
        baseDimensionsMap,
        getBaseAttributes());

    // OTel: fanout_size (MIN_MAX_COUNT_SUM_AGGREGATIONS) with dimensions: venice.store.name, venice.request.method,
    // venice.request.fanout_type
    this.retryFanoutSize = MetricEntityStateOneEnum.create(
        REQUEST_FANOUT_COUNT.getMetricEntity(),
        otelRepository,
        (sensorName, stats) -> registerSensor(sensorName, stats),
        FastClientTehutiMetricName.RETRY_FANOUT_SIZE,
        Arrays.asList(new Avg(), new Max()),
        baseDimensionsMap,
        RequestFanoutType.class);

    this.originalFanoutSize = MetricEntityStateOneEnum.create(
        REQUEST_FANOUT_COUNT.getMetricEntity(),
        otelRepository,
        (sensorName, stats) -> registerSensor(sensorName, stats),
        FastClientTehutiMetricName.FANOUT_SIZE,
        Arrays.asList(new Avg(), new Max()),
        baseDimensionsMap,
        RequestFanoutType.class);

    Map<VeniceMetricsDimensions, String> metadataStalenessDims = null;
    Attributes metadataStalenessAttrs = null;
    if (emitOpenTelemetryMetrics()) {
      String cluster = baseDimensionsMap == null ? null : baseDimensionsMap.get(VENICE_CLUSTER_NAME);
      OpenTelemetryMetricsSetup.OpenTelemetryMetricsSetupInfo metadataStalenessSetup =
          OpenTelemetryMetricsSetup.builder(getMetricsRepository())
              .setStoreName(storeName)
              .setClusterName(cluster)
              .build();
      metadataStalenessDims = metadataStalenessSetup.getBaseDimensionsMap();
      metadataStalenessAttrs = metadataStalenessSetup.getBaseAttributes();
    }

    // Close the previous observable gauge (if any) before re-registering.
    AsyncMetricEntityStateBase previousStaleness = this.metadataStalenessHighWatermark;
    if (previousStaleness != null) {
      otelRepository
          .closeObservableInstrument(METADATA_STALENESS_DURATION.getMetricEntity(), previousStaleness.getOtelMetric());
    }
    this.metadataStalenessHighWatermark = AsyncMetricEntityStateBase.create(
        METADATA_STALENESS_DURATION.getMetricEntity(),
        otelRepository,
        (sensorName, stats) -> registerSensor(sensorName, stats),
        FastClientTehutiMetricName.METADATA_STALENESS_HIGH_WATERMARK_MS,
        Collections.singletonList(
            new AsyncGauge(
                (ignored1, ignored2) -> this.cacheTimeStampInMs == 0
                    ? Double.NaN
                    : System.currentTimeMillis() - this.cacheTimeStampInMs,
                FastClientTehutiMetricName.METADATA_STALENESS_HIGH_WATERMARK_MS.getMetricName())),
        metadataStalenessDims,
        metadataStalenessAttrs,
        () -> this.cacheTimeStampInMs == 0 ? 0 : (System.currentTimeMillis() - this.cacheTimeStampInMs));

    buildRecordCacheOtelStats(metadataStalenessDims, metadataStalenessAttrs);
  }

  /**
   * Record cache metrics are OTel-only. Per-read metrics exist only for the request types that read the cache; the
   * size gauges use store and cluster dimensions because the cache is shared by all request types.
   */
  private void buildRecordCacheOtelStats(
      Map<VeniceMetricsDimensions, String> storeLevelDims,
      Attributes storeLevelAttrs) {
    RequestType requestType = getRequestType();
    boolean cacheRequestType = requestType == RequestType.SINGLE_GET || requestType == RequestType.MULTI_GET_STREAMING;
    VeniceOpenTelemetryMetricsRepository cacheOtelRepository = cacheRequestType ? otelRepository : null;
    Map<VeniceMetricsDimensions, String> cacheDims = cacheRequestType ? baseDimensionsMap : null;
    Attributes cacheAttrs = cacheRequestType ? getBaseAttributes() : null;
    this.recordCacheHitCount = MetricEntityStateBase
        .create(RECORD_CACHE_HIT_COUNT.getMetricEntity(), cacheOtelRepository, cacheDims, cacheAttrs);
    this.recordCacheHitCallTime = MetricEntityStateBase
        .create(RECORD_CACHE_HIT_CALL_TIME.getMetricEntity(), cacheOtelRepository, cacheDims, cacheAttrs);
    this.recordCacheReadFailureCount = MetricEntityStateBase
        .create(RECORD_CACHE_READ_FAILURE_COUNT.getMetricEntity(), cacheOtelRepository, cacheDims, cacheAttrs);

    this.storeLevelDimensionsMap = storeLevelDims;
    this.storeLevelAttributes = storeLevelAttrs;
    rebuildRecordCacheGauges();
  }

  /** Recreates the registered cache's gauges with the current dimensions, if a cache is registered. */
  private synchronized void rebuildRecordCacheGauges() {
    if (gaugedRecordCache != null) {
      buildRecordCacheGauges();
    }
  }

  @Override
  protected void rebuildOtelStats() {
    super.rebuildOtelStats();
    buildFastClientOtelStats();
  }

  public void recordNoAvailableReplicaRequest() {
    noAvailableReplicaRequestCount.record(1, RejectionReason.NO_REPLICAS_AVAILABLE);
  }

  public void recordFastClientSlowerRequest() {
    dualReadFastClientSlowerRequestCountSensor.record();
  }

  public void recordFastClientErrorThinClientSucceedRequest() {
    dualReadFastClientErrorThinClientSucceedRequestCountSensor.record();
  }

  public void recordThinClientFastClientLatencyDelta(double latencyDelta) {
    dualReadThinClientFastClientLatencyDeltaSensor.record(latencyDelta);
  }

  public void recordLongTailRetryRequest() {
    longTailRetry.record(1, LONG_TAIL_RETRY);
  }

  @Override
  public void recordErrorRetryRequest() {
    errorRetry.record(1, ERROR_RETRY);
  }

  public void recordRetryRequestWin() {
    retryRequestWin.record(1);
  }

  public void updateCacheTimestamp(long cacheTimeStampInMs) {
    this.cacheTimeStampInMs = cacheTimeStampInMs;
  }

  public void recordFanoutSize(int size) {
    originalFanoutSize.record(size, RequestFanoutType.ORIGINAL);
  }

  public void recordRetryFanoutSize(int size) {
    retryFanoutSize.record(size, RequestFanoutType.RETRY);
  }

  public void recordRejectedRequestByLoadController() {
    rejectedRequestCountByLoadController.record(1, RejectionReason.THROTTLED_BY_LOAD_CONTROLLER);
  }

  public void recordRejectionRatio(double rejectionRatio) {
    this.rejectionRatio.record(rejectionRatio, RejectionReason.THROTTLED_BY_LOAD_CONTROLLER);
  }

  /**
   * This method is a utility method to build concise summaries useful in tests
   * and for logging. It generates a single string for all metrics for a sensor
   * @return
   * @param sensorName
   */
  public String buildSensorStatSummary(String sensorName, String... stats) {
    List<Double> metricValues = getMetricValues(sensorName, stats);
    StringBuilder builder = new StringBuilder();
    String sensorFullName = getSensorFullName(sensorName);
    builder.append(sensorFullName).append(":");
    builder.append(
        IntStream.range(0, stats.length)
            .mapToObj((statIdx) -> stats[statIdx] + "=" + metricValues.get(statIdx))
            .collect(Collectors.joining(",")));
    return builder.toString();
  }

  /**
   * This method is a utility method to get metric values useful in tests
   * and for logging.
   * @return
   * @param sensorName
   */
  public List<Double> getMetricValues(String sensorName, String... stats) {
    String sensorFullName = getSensorFullName(sensorName);
    List<Double> collect = Arrays.stream(stats).map((stat) -> {
      Metric metric = getMetricsRepository().getMetric(sensorFullName + "." + stat);
      return (metric != null ? metric.value() : Double.NaN);
    }).collect(Collectors.toList());
    return collect;
  }

  /**
   * Metric names for tehuti metrics used in this class.
   */
  public enum FastClientTehutiMetricName implements TehutiMetricNameEnum {
    LONG_TAIL_RETRY_REQUEST, ERROR_RETRY_REQUEST, RETRY_REQUEST_WIN, METADATA_STALENESS_HIGH_WATERMARK_MS, FANOUT_SIZE,
    RETRY_FANOUT_SIZE, NO_AVAILABLE_REPLICA_REQUEST_COUNT, REJECTED_REQUEST_COUNT_BY_LOAD_CONTROLLER, REJECTION_RATIO
  }
}
