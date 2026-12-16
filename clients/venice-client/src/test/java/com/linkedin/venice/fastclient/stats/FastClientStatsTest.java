package com.linkedin.venice.fastclient.stats;

import static com.linkedin.venice.client.stats.BasicClientStats.CLIENT_METRIC_ENTITIES;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.*;
import static com.linkedin.venice.read.RequestType.SINGLE_GET;
import static com.linkedin.venice.stats.ClientType.FAST_CLIENT;
import static com.linkedin.venice.stats.VeniceMetricsConfig.VENICE_META_STORE_METRICS_ENABLED;
import static com.linkedin.venice.stats.dimensions.RejectionReason.NO_REPLICAS_AVAILABLE;
import static com.linkedin.venice.stats.dimensions.RejectionReason.THROTTLED_BY_LOAD_CONTROLLER;
import static com.linkedin.venice.stats.dimensions.RequestFanoutType.ORIGINAL;
import static com.linkedin.venice.stats.dimensions.RequestFanoutType.RETRY;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_FANOUT_TYPE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_METHOD;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_REJECTION_REASON;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STORE_NAME;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateHistogramPointData;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateLongPointDataFromCounter;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.venice.fastclient.cache.FastClientRecordCache;
import com.linkedin.venice.fastclient.utils.ClientTestUtils;
import com.linkedin.venice.read.RequestType;
import com.linkedin.venice.stats.OpenTelemetryMetricsSetup;
import com.linkedin.venice.stats.VeniceMetricsConfig;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.utils.metrics.MetricsRepositoryUtils;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.tehuti.Metric;
import io.tehuti.metrics.MetricsRepository;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;


public class FastClientStatsTest {
  @Test
  public void testCacheReadFailureUsesOneRatePerSupportedRequestType() {
    MetricsRepository repository =
        new MetricsRepository(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig());
    try {
      for (RequestType type: RequestType.values()) {
        FastClientStats stats = FastClientStats.getClientStats(repository, "", "cache_store", type, false, false);
        stats.recordCacheReadFailure();
        Metric metric = repository
            .getMetric(ClientTestUtils.getMetricPrefix("cache_store", type) + "cache_read_failure.OccurrenceRate");
        if (type == SINGLE_GET || type == RequestType.MULTI_GET_STREAMING) {
          assertTrue(metric.value() > 0);
        } else {
          assertNull(metric);
        }
      }
      assertEquals(
          repository.metrics().keySet().stream().filter(name -> name.contains("cache_read_failure")).count(),
          2L);
    } finally {
      repository.close();
    }
  }

  @Test
  public void testCacheMetricsAreNoopsWhenTehutiIsDisabled() {
    try (VeniceMetricsRepository repository =
        new VeniceMetricsRepository(new VeniceMetricsConfig.Builder().emitTehutiMetrics(false).build())) {
      FastClientStats stats = FastClientStats.getClientStats(repository, "", "cache_store", SINGLE_GET, false, false);
      FastClientRecordCache cache = mock(FastClientRecordCache.class);
      stats.registerCacheGauges(cache);
      stats.recordCacheHitLatency(1);
      stats.recordCacheReadFailure();
      assertTrue(repository.metrics().keySet().stream().noneMatch(name -> name.contains("--cache_")));
      verifyNoInteractions(cache);
    }
  }

  @Test
  public void testStatsPrefixDoesNotChangeMetaStoreOptOut() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (VeniceMetricsRepository repository =
        createMetricsRepository(reader, Map.of(VENICE_META_STORE_METRICS_ENABLED, "false"))) {
      String metaStore = "venice_system_store_meta_store_example";
      FastClientRecordCache cache = mock(FastClientRecordCache.class);
      FastClientStats metaStats = FastClientStats.getClientStats(repository, "test_prefix", metaStore, SINGLE_GET);
      metaStats.registerCacheGauges(cache);
      metaStats.recordRetryRequestWin();
      metaStats.updateCacheTimestamp(System.currentTimeMillis() - 1);
      assertTrue(repository.metrics().isEmpty());
      assertTrue(reader.collectAllMetrics().isEmpty());

      FastClientStats regularStats = FastClientStats.getClientStats(repository, metaStore, "example", SINGLE_GET);
      regularStats.registerCacheGauges(cache);
      regularStats.recordRetryRequestWin();
      assertNotNull(
          regularStats.getMetricsRepository()
              .getMetric("." + metaStore + "_example--cache_estimated_entry_count.Gauge"));
      regularStats.unregisterCacheGauges(cache);
      validateLongPointDataFromCounter(
          reader,
          1,
          getBaseAttributes(metaStore + ".example"),
          RETRY_REQUEST_WIN_COUNT.getMetricEntity().getMetricName(),
          FAST_CLIENT.getMetricsPrefix());
    }
  }

  private FastClientStats createStats(InMemoryMetricReader inMemoryMetricReader) {
    return FastClientStats
        .getClientStats(createMetricsRepository(inMemoryMetricReader, Map.of()), "", "test_store", SINGLE_GET);
  }

  private VeniceMetricsRepository createMetricsRepository(
      InMemoryMetricReader inMemoryMetricReader,
      Map<String, String> configs) {
    Set<MetricEntity> allMetricEntities = new HashSet<>(CLIENT_METRIC_ENTITIES);
    for (FastClientMetricEntity entity: FastClientMetricEntity.values()) {
      allMetricEntities.add(entity.getMetricEntity());
    }
    return new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setServiceName(FAST_CLIENT.getName())
            .setMetricPrefix(FAST_CLIENT.getMetricsPrefix())
            .setMetricEntities(allMetricEntities)
            .extractAndSetOtelConfigs(configs)
            .setEmitOtelMetrics(true)
            .setOtelAdditionalMetricsReader(inMemoryMetricReader)
            .setTehutiMetricConfig(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig())
            .build());
  }

  @Test
  public void testRetryRequestWin() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    FastClientStats stats = createStats(inMemoryMetricReader);

    stats.recordRetryRequestWin();

    // Check Tehuti metric
    Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
    assertTrue(metrics.get(".test_store--retry_request_win.OccurrenceRate").value() > 0.0);

    // Check OTel metric
    Attributes expectedAttr = getBaseAttributes("test_store");
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1,
        expectedAttr,
        RETRY_REQUEST_WIN_COUNT.getMetricEntity().getMetricName(),
        FAST_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testMetadataStalenessHighWatermark() throws Exception {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    FastClientStats stats = createStats(inMemoryMetricReader);

    long deltaMs = 123L;
    stats.updateCacheTimestamp(System.currentTimeMillis() - deltaMs);

    // Check Tehuti metric - AsyncGauge uses the metric name as stat name
    Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
    double value = metrics.get(".test_store--metadata_staleness_high_watermark_ms.Gauge").value();
    assertTrue(value >= deltaMs, "metadata staleness should be at least the delta set");

    // Check OTel metric - METADATA_STALENESS_DURATION is an ASYNC_GAUGE (gauge).
    // Carries store + cluster, but excludes request method (staleness is store-level, not per-method).
    Attributes expectedAttr = Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), "test_store")
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
        .build();

    // Since the gauge value is time-dependent, we'll just validate that a gauge metric exists
    // with the correct attributes and has a reasonable value (>= our delta)
    Collection<MetricData> metricsData = inMemoryMetricReader.collectAllMetrics();
    boolean foundGaugeMetric = metricsData.stream()
        .filter(
            metricData -> metricData.getName()
                .equals("venice.fast_client." + METADATA_STALENESS_DURATION.getMetricEntity().getMetricName()))
        .flatMap(metricData -> metricData.getLongGaugeData().getPoints().stream())
        .anyMatch(point -> point.getAttributes().equals(expectedAttr) && point.getValue() >= deltaMs);

    assertTrue(foundGaugeMetric, "Should find metadata staleness gauge metric with value >= " + deltaMs);

    // After a cluster-name update (e.g., on a 301-driven migration), the staleness gauge must
    // be rebuilt to carry the new cluster — otherwise its label stays stale until process restart.
    String newCluster = "test_cluster";
    stats.onClusterNameUpdated(newCluster);

    Attributes expectedAttrAfterUpdate = Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), "test_store")
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), newCluster)
        .build();
    Collection<MetricData> metricsDataAfterUpdate = inMemoryMetricReader.collectAllMetrics();
    boolean foundGaugeWithNewCluster = metricsDataAfterUpdate.stream()
        .filter(
            metricData -> metricData.getName()
                .equals("venice.fast_client." + METADATA_STALENESS_DURATION.getMetricEntity().getMetricName()))
        .flatMap(metricData -> metricData.getLongGaugeData().getPoints().stream())
        .anyMatch(point -> point.getAttributes().equals(expectedAttrAfterUpdate) && point.getValue() >= deltaMs);
    assertTrue(
        foundGaugeWithNewCluster,
        "After onClusterNameUpdated(" + newCluster + "), the staleness gauge should be emitted with the new cluster");
  }

  @Test
  public void testOriginalFanoutSize() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    FastClientStats stats = createStats(inMemoryMetricReader);

    int fanoutSize = 5;
    stats.recordFanoutSize(fanoutSize);

    // Check Tehuti metrics
    Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();

    // Check if the specific metrics exist before accessing them
    Metric avgMetric = metrics.get(".test_store--fanout_size.Avg");
    Metric maxMetric = metrics.get(".test_store--fanout_size.Max");

    if (avgMetric == null) {
      throw new AssertionError(
          "Expected metric '.test_store--fanout_size.Avg' not found. Available metrics: " + metrics.keySet());
    }
    if (maxMetric == null) {
      throw new AssertionError(
          "Expected metric '.test_store--fanout_size.Max' not found. Available metrics: " + metrics.keySet());
    }

    assertEquals((int) avgMetric.value(), fanoutSize);
    assertEquals((int) maxMetric.value(), fanoutSize);

    // Check OTel metric
    Attributes expectedAttr = getAttributesWithFanoutType("test_store", ORIGINAL);
    validateHistogramPointData(
        inMemoryMetricReader,
        fanoutSize,
        fanoutSize,
        1,
        fanoutSize,
        expectedAttr,
        REQUEST_FANOUT_COUNT.getMetricEntity().getMetricName(),
        FAST_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testRetryFanoutSize() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    FastClientStats stats = createStats(inMemoryMetricReader);

    int fanoutSize = 3;
    stats.recordRetryFanoutSize(fanoutSize);

    // Check Tehuti metrics
    Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
    assertEquals((int) metrics.get(".test_store--retry_fanout_size.Avg").value(), fanoutSize);
    assertEquals((int) metrics.get(".test_store--retry_fanout_size.Max").value(), fanoutSize);

    // Check OTel metric
    Attributes expectedAttr = getAttributesWithFanoutType("test_store", RETRY);
    validateHistogramPointData(
        inMemoryMetricReader,
        fanoutSize,
        fanoutSize,
        1,
        fanoutSize,
        expectedAttr,
        REQUEST_FANOUT_COUNT.getMetricEntity().getMetricName(),
        FAST_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testRejectionRatio() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    FastClientStats stats = createStats(inMemoryMetricReader);

    double ratio = 0.42;
    stats.recordRejectionRatio(ratio);

    // Check Tehuti metrics
    Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
    assertEquals(metrics.get(".test_store--rejection_ratio.Avg").value(), ratio, 1e-9);
    assertEquals(metrics.get(".test_store--rejection_ratio.Max").value(), ratio, 1e-9);

    // Check OTel metric - REQUEST_REJECTION_RATIO is now MIN_MAX_COUNT_SUM_AGGREGATIONS (histogram)
    Attributes expectedAttr = getAttributesWithRejectionReason("test_store", THROTTLED_BY_LOAD_CONTROLLER);
    validateHistogramPointData(
        inMemoryMetricReader,
        ratio,
        ratio,
        1,
        ratio,
        expectedAttr,
        REQUEST_REJECTION_RATIO.getMetricEntity().getMetricName(),
        FAST_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testNoAvailableReplicaRequestCount() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    FastClientStats stats = createStats(inMemoryMetricReader);

    stats.recordNoAvailableReplicaRequest();

    // Check Tehuti metric
    Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
    assertTrue(metrics.get(".test_store--no_available_replica_request_count.OccurrenceRate").value() > 0.0);

    // Check OTel metric
    Attributes expectedAttr = getAttributesWithRejectionReason("test_store", NO_REPLICAS_AVAILABLE);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1,
        expectedAttr,
        REQUEST_REJECTION_COUNT.getMetricEntity().getMetricName(),
        FAST_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testFastClientSubclassMetricPicksUpClusterUpdateAfterMigration() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    FastClientStats stats = createStats(inMemoryMetricReader);
    String clusterA = "venice-cluster-A";
    String clusterB = "venice-cluster-B";

    // Seed staleness so the async-gauge callback emits a value during collection below.
    stats.updateCacheTimestamp(System.currentTimeMillis() - 100L);

    stats.onClusterNameUpdated(clusterA);
    stats.recordNoAvailableReplicaRequest();

    stats.onClusterNameUpdated(clusterB);
    stats.recordNoAvailableReplicaRequest();

    Attributes expectedAttrsClusterB = Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), "test_store")
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), clusterB)
        .put(VENICE_REQUEST_METHOD.getDimensionNameInDefaultFormat(), SINGLE_GET.getDimensionValue())
        .put(
            VENICE_REQUEST_REJECTION_REASON.getDimensionNameInDefaultFormat(),
            NO_REPLICAS_AVAILABLE.getDimensionValue())
        .build();

    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1,
        expectedAttrsClusterB,
        REQUEST_REJECTION_COUNT.getMetricEntity().getMetricName(),
        FAST_CLIENT.getMetricsPrefix());

    // Async-gauge no-leak guard: each rebuildOtelStats() must close the previous observable
    // gauge before re-registering. Otherwise the OTel SDK retains the unknown-cluster and
    // clusterA callbacks alongside clusterB, and a single collection emits three data points.
    String stalenessMetricName = "venice.fast_client." + METADATA_STALENESS_DURATION.getMetricEntity().getMetricName();
    Collection<MetricData> metricsData = inMemoryMetricReader.collectAllMetrics();
    long stalenessPointCount = metricsData.stream()
        .filter(md -> md.getName().equals(stalenessMetricName))
        .flatMap(md -> md.getLongGaugeData().getPoints().stream())
        .count();
    assertEquals(
        stalenessPointCount,
        1L,
        "Expected exactly one staleness data point after migrations; previous callbacks leaked");

    Attributes expectedStalenessAttrs = Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), "test_store")
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), clusterB)
        .build();
    boolean stalenessCarriesLatestCluster = metricsData.stream()
        .filter(md -> md.getName().equals(stalenessMetricName))
        .flatMap(md -> md.getLongGaugeData().getPoints().stream())
        .anyMatch(point -> point.getAttributes().equals(expectedStalenessAttrs));
    assertTrue(stalenessCarriesLatestCluster, "Sole staleness data point should carry " + clusterB);
  }

  @Test
  public void testRejectedRequestCountByLoadController() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    FastClientStats stats = createStats(inMemoryMetricReader);

    stats.recordRejectedRequestByLoadController();

    // Check Tehuti metric
    Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
    assertTrue(metrics.get(".test_store--rejected_request_count_by_load_controller.OccurrenceRate").value() > 0.0);

    // Check OTel metric
    Attributes expectedAttr = getAttributesWithRejectionReason("test_store", THROTTLED_BY_LOAD_CONTROLLER);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1,
        expectedAttr,
        REQUEST_REJECTION_COUNT.getMetricEntity().getMetricName(),
        FAST_CLIENT.getMetricsPrefix());
  }

  private Attributes getBaseAttributes(String storeName) {
    // Bootstrap stats (no clusterName via test fixture) emit with the UNKNOWN sentinel.
    return Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), storeName)
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
        .put(VENICE_REQUEST_METHOD.getDimensionNameInDefaultFormat(), SINGLE_GET.getDimensionValue())
        .build();
  }

  private Attributes getAttributesWithFanoutType(
      String storeName,
      com.linkedin.venice.stats.dimensions.RequestFanoutType fanoutType) {
    return Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), storeName)
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
        .put(VENICE_REQUEST_METHOD.getDimensionNameInDefaultFormat(), SINGLE_GET.getDimensionValue())
        .put(VENICE_REQUEST_FANOUT_TYPE.getDimensionNameInDefaultFormat(), fanoutType.getDimensionValue())
        .build();
  }

  private Attributes getAttributesWithRejectionReason(
      String storeName,
      com.linkedin.venice.stats.dimensions.RejectionReason rejectionReason) {
    return Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), storeName)
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
        .put(VENICE_REQUEST_METHOD.getDimensionNameInDefaultFormat(), SINGLE_GET.getDimensionValue())
        .put(VENICE_REQUEST_REJECTION_REASON.getDimensionNameInDefaultFormat(), rejectionReason.getDimensionValue())
        .build();
  }

}
