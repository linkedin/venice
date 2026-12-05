package com.linkedin.venice.fastclient.stats;

import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.*;
import static com.linkedin.venice.fastclient.utils.ClientTestUtils.createFastClientOtelMetricsRepository;
import static com.linkedin.venice.fastclient.utils.ClientTestUtils.getFastClientMetricPoints;
import static com.linkedin.venice.read.RequestType.SINGLE_GET;
import static com.linkedin.venice.stats.ClientType.FAST_CLIENT;
import static com.linkedin.venice.stats.dimensions.RejectionReason.NO_REPLICAS_AVAILABLE;
import static com.linkedin.venice.stats.dimensions.RejectionReason.THROTTLED_BY_LOAD_CONTROLLER;
import static com.linkedin.venice.stats.dimensions.RequestFanoutType.ORIGINAL;
import static com.linkedin.venice.stats.dimensions.RequestFanoutType.RETRY;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_FANOUT_TYPE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_METHOD;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_REJECTION_REASON;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STORE_NAME;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateExponentialHistogramPointData;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateHistogramPointData;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateLongPointDataFromCounter;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.venice.fastclient.cache.FastClientRecordCache;
import com.linkedin.venice.read.RequestType;
import com.linkedin.venice.stats.OpenTelemetryMetricsSetup;
import com.linkedin.venice.stats.VeniceMetricsConfig;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.utils.metrics.MetricsRepositoryUtils;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.data.PointData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.tehuti.Metric;
import io.tehuti.metrics.MetricsRepository;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;


public class FastClientStatsTest {
  private static final String CACHE_STORE = "test_store";

  @Test
  public void testRecordCacheReadMetricsAreEmittedOnlyForCacheRequestTypes() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (VeniceMetricsRepository repository = createFastClientOtelMetricsRepository(reader)) {
      for (RequestType type: RequestType.values()) {
        FastClientStats stats = FastClientStats.getClientStats(repository, "", CACHE_STORE, type, false, false);
        stats.recordCacheHitKeyCount(2);
        stats.recordCacheHitLatency(5.0);
        stats.recordCacheReadFailure();
      }

      for (RequestType type: new RequestType[] { SINGLE_GET, RequestType.MULTI_GET_STREAMING }) {
        Attributes attributes = cacheAttributes(OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME, type);
        validateLongPointDataFromCounter(
            reader,
            2,
            attributes,
            RECORD_CACHE_HIT_COUNT.getMetricEntity().getMetricName(),
            FAST_CLIENT.getMetricsPrefix());
        validateLongPointDataFromCounter(
            reader,
            1,
            attributes,
            RECORD_CACHE_READ_FAILURE_COUNT.getMetricEntity().getMetricName(),
            FAST_CLIENT.getMetricsPrefix());
        validateExponentialHistogramPointData(
            reader,
            5.0,
            5.0,
            1,
            5.0,
            attributes,
            RECORD_CACHE_HIT_CALL_TIME.getMetricEntity().getMetricName(),
            FAST_CLIENT.getMetricsPrefix());
      }
      // Every other request type is a no-op: only the two cache request methods appear.
      Collection<MetricData> metricsData = reader.collectAllMetrics();
      Set<String> expectedMethods = new HashSet<>(
          Arrays.asList(SINGLE_GET.getDimensionValue(), RequestType.MULTI_GET_STREAMING.getDimensionValue()));
      for (FastClientMetricEntity entity: new FastClientMetricEntity[] { RECORD_CACHE_HIT_COUNT,
          RECORD_CACHE_HIT_CALL_TIME, RECORD_CACHE_READ_FAILURE_COUNT }) {
        Set<String> methods = new HashSet<>();
        for (PointData point: recordCachePoints(metricsData, entity)) {
          methods.add(
              point.getAttributes()
                  .get(AttributeKey.stringKey(VENICE_REQUEST_METHOD.getDimensionNameInDefaultFormat())));
        }
        assertEquals(methods, expectedMethods, entity.name());
      }
      // The size gauges belong to registerCacheGauges, not to the read path.
      assertTrue(recordCachePoints(metricsData, RECORD_CACHE_ENTRY_COUNT).isEmpty());
      assertTrue(recordCachePoints(metricsData, RECORD_CACHE_SIZE).isEmpty());
      // Tehuti/RRD no longer carries any record cache metric.
      assertTrue(
          repository.metrics().keySet().stream().noneMatch(name -> name.contains("cache_")),
          repository.metrics().keySet().toString());
    }
  }

  @Test
  public void testRecordCacheMetricsAreNoopsWhenOtelIsDisabled() {
    MetricsRepository[] repositories = { new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setServiceName(FAST_CLIENT.getName())
            .setMetricPrefix(FAST_CLIENT.getMetricsPrefix())
            .setEmitOtelMetrics(false)
            .build()),
        new MetricsRepository(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig()) };
    for (MetricsRepository repository: repositories) {
      try {
        FastClientStats stats = FastClientStats.getClientStats(repository, "", CACHE_STORE, SINGLE_GET, false, false);
        FastClientRecordCache cache = mock(FastClientRecordCache.class);
        stats.registerCacheGauges(cache);
        stats.recordCacheHitKeyCount(1);
        stats.recordCacheHitLatency(1);
        stats.recordCacheReadFailure();
        stats.onClusterNameUpdated("venice-cluster-A");
        stats.unregisterCacheGauges(cache);
        assertTrue(repository.metrics().keySet().stream().noneMatch(name -> name.contains("cache_")));
        verifyNoInteractions(cache);
      } finally {
        repository.close();
      }
    }
  }

  @Test
  public void testRecordCacheGaugesReportRegisteredCacheUntilUnregistered() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (VeniceMetricsRepository repository = createFastClientOtelMetricsRepository(reader)) {
      FastClientStats stats = FastClientStats.getClientStats(repository, "", CACHE_STORE, SINGLE_GET, false, false);
      assertNoRecordCacheGauges(reader.collectAllMetrics());

      FastClientRecordCache cache = mockCache(3, 300);
      FastClientRecordCache otherCache = mockCache(7, 700);
      stats.registerCacheGauges(cache);
      stats.registerCacheGauges(otherCache); // Registered once per shared cache: the second call is ignored.
      expectThrows(
          IllegalStateException.class,
          () -> FastClientStats
              .getClientStats(repository, "", CACHE_STORE, RequestType.MULTI_GET_STREAMING, false, false)
              .registerCacheGauges(cache));
      stats.unregisterCacheGauges(otherCache); // Not the registered cache: must not remove its gauges.
      assertRecordCacheGauges(reader.collectAllMetrics(), OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME, 3, 300);
      verifyNoInteractions(otherCache);

      stats.unregisterCacheGauges(cache);
      clearInvocations(cache);
      assertNoRecordCacheGauges(reader.collectAllMetrics());
      // The closed instruments' callbacks are gone, so the SDK no longer reads (or references) the closed cache.
      verifyNoInteractions(cache);

      // A replacement cache (for example after close and recreate) reports on its own.
      stats.registerCacheGauges(otherCache);
      assertRecordCacheGauges(reader.collectAllMetrics(), OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME, 7, 700);
      verifyNoInteractions(cache);
    }
  }

  @Test
  public void testRecordCacheMetricsFollowClusterUpdatesWithoutLeakingGauges() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (VeniceMetricsRepository repository = createFastClientOtelMetricsRepository(reader)) {
      FastClientStats stats = FastClientStats.getClientStats(repository, "", CACHE_STORE, SINGLE_GET, false, false);
      FastClientRecordCache cache = mockCache(3, 300);
      stats.registerCacheGauges(cache);
      stats.onClusterNameUpdated("venice-cluster-A");
      stats.onClusterNameUpdated("venice-cluster-B");
      stats.recordCacheHitKeyCount(1);

      // One point per gauge: the unknown-cluster and cluster-A instruments were closed on each rebuild.
      assertRecordCacheGauges(reader.collectAllMetrics(), "venice-cluster-B", 3, 300);
      validateLongPointDataFromCounter(
          reader,
          1,
          cacheAttributes("venice-cluster-B", SINGLE_GET),
          RECORD_CACHE_HIT_COUNT.getMetricEntity().getMetricName(),
          FAST_CLIENT.getMetricsPrefix());

      stats.unregisterCacheGauges(cache);
      stats.onClusterNameUpdated("venice-cluster-C"); // A rebuild after unregister must not bring the gauges back.
      assertNoRecordCacheGauges(reader.collectAllMetrics());
    }
  }

  private static FastClientRecordCache mockCache(long entryCount, long weightInBytes) {
    FastClientRecordCache cache = mock(FastClientRecordCache.class);
    doReturn(entryCount).when(cache).getEntryCount();
    doReturn(weightInBytes).when(cache).getEstimatedWeightInBytes();
    return cache;
  }

  private static Attributes cacheAttributes(String clusterName, RequestType type) {
    AttributesBuilder builder = Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), CACHE_STORE)
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), clusterName);
    if (type != null) {
      builder.put(VENICE_REQUEST_METHOD.getDimensionNameInDefaultFormat(), type.getDimensionValue());
    }
    return builder.build();
  }

  private static List<PointData> recordCachePoints(Collection<MetricData> metricsData, FastClientMetricEntity entity) {
    return getFastClientMetricPoints(metricsData, entity.getMetricEntity());
  }

  private static void assertRecordCacheGauges(
      Collection<MetricData> metricsData,
      String clusterName,
      long entryCount,
      long weightInBytes) {
    Attributes attributes = cacheAttributes(clusterName, null);
    for (FastClientMetricEntity entity: new FastClientMetricEntity[] { RECORD_CACHE_ENTRY_COUNT, RECORD_CACHE_SIZE }) {
      List<PointData> points = recordCachePoints(metricsData, entity);
      assertEquals(points.size(), 1, entity.name() + " points: " + points);
      LongPointData point = (LongPointData) points.get(0);
      assertEquals(point.getAttributes(), attributes);
      assertEquals(point.getValue(), entity == RECORD_CACHE_ENTRY_COUNT ? entryCount : weightInBytes, entity.name());
    }
  }

  private static void assertNoRecordCacheGauges(Collection<MetricData> metricsData) {
    assertEquals(recordCachePoints(metricsData, RECORD_CACHE_ENTRY_COUNT), Collections.emptyList());
    assertEquals(recordCachePoints(metricsData, RECORD_CACHE_SIZE), Collections.emptyList());
  }

  private FastClientStats createStats(InMemoryMetricReader inMemoryMetricReader) {
    return FastClientStats
        .getClientStats(createFastClientOtelMetricsRepository(inMemoryMetricReader), "", "test_store", SINGLE_GET);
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
