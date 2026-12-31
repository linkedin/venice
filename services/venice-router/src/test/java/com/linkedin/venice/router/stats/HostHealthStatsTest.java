package com.linkedin.venice.router.stats;

import static com.linkedin.venice.router.stats.HostHealthOtelMetricEntity.LEAKED_PENDING_REQUEST_COUNT;
import static com.linkedin.venice.router.stats.HostHealthOtelMetricEntity.UNHEALTHY_CHECK_COUNT;
import static com.linkedin.venice.router.stats.HostHealthOtelMetricEntity.UNHEALTHY_HOST_COUNT;
import static com.linkedin.venice.router.stats.HostHealthOtelMetricEntity.UNHEALTHY_PENDING_QUEUE_DURATION;
import static com.linkedin.venice.stats.dimensions.VeniceHostUnhealthyReason.DELAY_JOIN;
import static com.linkedin.venice.stats.dimensions.VeniceHostUnhealthyReason.HEART_BEAT_FAILURE;
import static com.linkedin.venice.stats.dimensions.VeniceHostUnhealthyReason.OFFLINE_INSTANCE;
import static com.linkedin.venice.stats.dimensions.VeniceHostUnhealthyReason.TOO_MANY_PENDING_REQUEST;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_HOST_UNHEALTHY_REASON;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateHistogramPointData;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateLongPointDataFromCounter;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateObservableCounterValue;
import static org.testng.Assert.assertEquals;

import com.linkedin.venice.router.RouterServer;
import com.linkedin.venice.stats.VeniceMetricsConfig;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.stats.dimensions.VeniceHostUnhealthyReason;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.tehuti.metrics.MetricsRepository;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.testng.annotations.Test;


public class HostHealthStatsTest {
  private static final String METRIC_PREFIX = "router";
  private static final String CLUSTER_NAME = "test-cluster";
  private static final String HOST = "host.example.com_1690";

  @Test
  public void testOtelMetricsAreRecordedOnceByTotalStats() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    recordAll(new AggHostHealthStats(CLUSTER_NAME, createMetricsRepository(true, reader)));

    // Each event is recorded to both the per-host and the total stats, but only the total stats emit OTel
    String checkCount = UNHEALTHY_CHECK_COUNT.getMetricEntity().getMetricName();
    validateObservableCounterValue(reader, 1, reasonAttributes(OFFLINE_INSTANCE), checkCount, METRIC_PREFIX);
    validateObservableCounterValue(reader, 1, reasonAttributes(TOO_MANY_PENDING_REQUEST), checkCount, METRIC_PREFIX);
    validateObservableCounterValue(reader, 2, reasonAttributes(HEART_BEAT_FAILURE), checkCount, METRIC_PREFIX);
    validateObservableCounterValue(reader, 1, reasonAttributes(DELAY_JOIN), checkCount, METRIC_PREFIX);

    String hostCount = UNHEALTHY_HOST_COUNT.getMetricEntity().getMetricName();
    validateHistogramPointData(reader, 1, 3, 2, 4, reasonAttributes(HEART_BEAT_FAILURE), hostCount, METRIC_PREFIX);
    validateHistogramPointData(
        reader,
        2,
        2,
        1,
        2,
        reasonAttributes(TOO_MANY_PENDING_REQUEST),
        hostCount,
        METRIC_PREFIX);

    Attributes clusterAttributes =
        Attributes.builder().put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), CLUSTER_NAME).build();
    validateHistogramPointData(
        reader,
        100,
        300,
        2,
        400,
        clusterAttributes,
        UNHEALTHY_PENDING_QUEUE_DURATION.getMetricEntity().getMetricName(),
        METRIC_PREFIX);
    validateLongPointDataFromCounter(
        reader,
        1,
        clusterAttributes,
        LEAKED_PENDING_REQUEST_COUNT.getMetricEntity().getMetricName(),
        METRIC_PREFIX);
  }

  @Test
  public void testTehutiMetricNamesAndValuesAreUnchanged() {
    MetricsRepository metricsRepository = createMetricsRepository(true, InMemoryMetricReader.create());
    recordAll(new AggHostHealthStats(CLUSTER_NAME, metricsRepository));

    // A null value marks a rate, which depends on time, so only its name is checked
    Map<String, Double> expected = new HashMap<>();
    for (String statsName: Arrays.asList("total", "host_example_com_1690")) {
      String prefix = "." + statsName + "--";
      expected.put(prefix + "unhealthy_host_offline_instance.Count", 1.0);
      expected.put(prefix + "unhealthy_host_too_many_pending_request.Count", 1.0);
      expected.put(prefix + "unhealthy_host_heart_beat_failure.Count", 2.0);
      expected.put(prefix + "unhealthy_host_delay_join.OccurrenceRate", null);
      expected.put(prefix + "leaked_pending_request_count.Count", 1.0);
      expected.put(prefix + "unhealthy_pending_queue.OccurrenceRate", null);
      expected.put(prefix + "unhealthy_pending_queue_duration.Avg", 200.0);
      expected.put(prefix + "unhealthy_pending_queue_duration.Min", 100.0);
      expected.put(prefix + "unhealthy_pending_queue_duration.Max", 300.0);
      expected.put(prefix + "unhealthy_pending_queue_duration.SampledTotal", 400.0);
    }
    // Only the total stats have the unhealthy host counts
    expected.put(".total--unhealthy_host_count_caused_by_pending_queue.Avg", 2.0);
    expected.put(".total--unhealthy_host_count_caused_by_pending_queue.Min", 2.0);
    expected.put(".total--unhealthy_host_count_caused_by_pending_queue.Max", 2.0);
    expected.put(".total--unhealthy_host_count_caused_by_router_heart_beat.Avg", 2.0);
    expected.put(".total--unhealthy_host_count_caused_by_router_heart_beat.Min", 1.0);
    expected.put(".total--unhealthy_host_count_caused_by_router_heart_beat.Max", 3.0);

    assertEquals(metricsRepository.metrics().keySet(), expected.keySet());
    expected.forEach((name, value) -> {
      if (value != null) {
        assertEquals(metricsRepository.getMetric(name).value(), value, name);
      }
    });
  }

  @Test
  public void testNoFailureWithoutOtel() {
    recordAll(new AggHostHealthStats(CLUSTER_NAME, createMetricsRepository(false, null)));
    MetricsRepository plainMetricsRepository = new MetricsRepository();
    recordAll(new AggHostHealthStats(CLUSTER_NAME, plainMetricsRepository));
    assertEquals(plainMetricsRepository.getMetric(".total--unhealthy_host_heart_beat_failure.Count").value(), 2.0);
  }

  private static VeniceMetricsRepository createMetricsRepository(boolean emitOtel, InMemoryMetricReader reader) {
    return new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setMetricPrefix(METRIC_PREFIX)
            .setMetricEntities(RouterServer.ROUTER_SERVICE_METRIC_ENTITIES)
            .setEmitOtelMetrics(emitOtel)
            .setOtelAdditionalMetricsReader(reader)
            .build());
  }

  private static void recordAll(AggHostHealthStats stats) {
    stats.recordUnhealthyHostOfflineInstance(HOST);
    stats.recordUnhealthyHostTooManyPendingRequest(HOST);
    stats.recordUnhealthyHostHeartBeatFailure(HOST);
    stats.recordUnhealthyHostHeartBeatFailure(HOST);
    stats.recordUnhealthyHostDelayJoin(HOST);
    stats.recordLeakedPendingRequestCount(HOST);
    stats.recordPendingRequestUnhealthyDuration(HOST, 100);
    stats.recordPendingRequestUnhealthyDuration(HOST, 300);
    stats.recordUnhealthyHostCountCausedByPendingQueue(2);
    stats.recordUnhealthyHostCountCausedByRouterHeartBeat(1);
    stats.recordUnhealthyHostCountCausedByRouterHeartBeat(3);
  }

  private static Attributes reasonAttributes(VeniceHostUnhealthyReason reason) {
    return Attributes.builder()
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), CLUSTER_NAME)
        .put(VENICE_HOST_UNHEALTHY_REASON.getDimensionNameInDefaultFormat(), reason.getDimensionValue())
        .build();
  }
}
