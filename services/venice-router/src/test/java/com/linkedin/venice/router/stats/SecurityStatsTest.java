package com.linkedin.venice.router.stats;

import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.CONNECTION_ACTIVE_COUNT;
import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.CONNECTION_NON_SSL_REQUEST_COUNT;
import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.CONNECTION_REJECTED_COUNT;
import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.SSL_HANDSHAKE_COUNT;
import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.SSL_HANDSHAKE_CUMULATIVE_FAILED_COUNT;
import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.SSL_HANDSHAKE_PENDING_COUNT;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_OPERATION_OUTCOME;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateLongPointDataFromCounter;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateLongPointDataFromGauge;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateObservableCounterValue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;

import com.linkedin.alpini.netty4.ssl.SslInitializer;
import com.linkedin.venice.router.RouterServer;
import com.linkedin.venice.stats.VeniceMetricsConfig;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.stats.dimensions.VeniceOperationOutcome;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.tehuti.metrics.MetricConfig;
import io.tehuti.metrics.MetricsRepository;
import io.tehuti.metrics.stats.AsyncGauge;
import java.util.HashMap;
import java.util.Map;
import org.testng.annotations.Test;


public class SecurityStatsTest {
  private static final String METRIC_PREFIX = "router";
  private static final String CLUSTER_NAME = "test-cluster";
  private static final Attributes CLUSTER_ATTRIBUTES =
      Attributes.builder().put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), CLUSTER_NAME).build();

  @Test
  public void testOtelMetricsAreRecordedWithClusterDimension() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (VeniceMetricsRepository metricsRepository = createMetricsRepository(true, reader)) {
      recordAll(new SecurityStats(metricsRepository, "security", CLUSTER_NAME));

      String handshakeCount = SSL_HANDSHAKE_COUNT.getMetricEntity().getMetricName();
      validateLongPointDataFromCounter(
          reader,
          2,
          outcomeAttributes(VeniceOperationOutcome.SUCCESS),
          handshakeCount,
          METRIC_PREFIX);
      validateLongPointDataFromCounter(
          reader,
          1,
          outcomeAttributes(VeniceOperationOutcome.FAIL),
          handshakeCount,
          METRIC_PREFIX);
      validateLongPointDataFromGauge(reader, 5, CLUSTER_ATTRIBUTES, metricName(CONNECTION_ACTIVE_COUNT), METRIC_PREFIX);
      validateObservableCounterValue(
          reader,
          2,
          CLUSTER_ATTRIBUTES,
          metricName(CONNECTION_REJECTED_COUNT),
          METRIC_PREFIX);
      validateObservableCounterValue(
          reader,
          1,
          CLUSTER_ATTRIBUTES,
          metricName(CONNECTION_NON_SSL_REQUEST_COUNT),
          METRIC_PREFIX);
      validateLongPointDataFromGauge(
          reader,
          1,
          CLUSTER_ATTRIBUTES,
          metricName(SSL_HANDSHAKE_PENDING_COUNT),
          METRIC_PREFIX);
      validateLongPointDataFromGauge(
          reader,
          3,
          CLUSTER_ATTRIBUTES,
          metricName(SSL_HANDSHAKE_CUMULATIVE_FAILED_COUNT),
          METRIC_PREFIX);
    }
  }

  @Test
  public void testTehutiMetricNamesAndValuesAreUnchanged() {
    try (VeniceMetricsRepository metricsRepository = createMetricsRepository(true, InMemoryMetricReader.create())) {
      recordAll(new SecurityStats(metricsRepository, "security", CLUSTER_NAME));

      // A null value marks a rate, which depends on time, so only its name is checked
      Map<String, Double> expected = new HashMap<>();
      expected.put(".security--ssl_error.Count", 1.0);
      expected.put(".security--ssl_success.Count", 2.0);
      expected.put(".security--connection_count.Avg", 5.0);
      expected.put(".security--connection_count.Max", 5.0);
      expected.put(".security--connection_count_gauge.Gauge", 5.0);
      expected.put(".security--non_ssl_request_count.Avg", 1.0);
      expected.put(".security--non_ssl_request_count.Max", 1.0);
      expected.put(".security--rejected_connection_count.Rate", null);
      expected.put(".security--pending_ssl_handshake_count.Gauge", 1.0);
      expected.put(".security--total_failed_ssl_handshake_count.Gauge", 3.0);

      assertEquals(metricsRepository.metrics().keySet(), expected.keySet());
      expected.forEach((name, value) -> {
        if (value != null) {
          assertEquals(metricsRepository.getMetric(name).value(), value, name);
        }
      });
    }
  }

  @Test
  public void testNoFailureWithoutOtel() {
    try (VeniceMetricsRepository metricsRepository = createMetricsRepository(false, null)) {
      recordAll(new SecurityStats(metricsRepository, "security", CLUSTER_NAME));
    }
    MetricsRepository plainMetricsRepository = new MetricsRepository();
    recordAll(new SecurityStats(plainMetricsRepository, "security", CLUSTER_NAME));
    assertEquals(plainMetricsRepository.getMetric(".security--ssl_success.Count").value(), 2.0);
  }

  private static VeniceMetricsRepository createMetricsRepository(boolean emitOtel, InMemoryMetricReader reader) {
    // A dedicated AsyncGauge executor, so closing this repository leaves Tehuti's shared default executor running
    return new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setMetricPrefix(METRIC_PREFIX)
            .setMetricEntities(RouterServer.ROUTER_SERVICE_METRIC_ENTITIES)
            .setEmitOtelMetrics(emitOtel)
            .setOtelAdditionalMetricsReader(reader)
            .setTehutiMetricConfig(new MetricConfig(new AsyncGauge.AsyncGaugeExecutor.Builder().build()))
            .build());
  }

  private static void recordAll(SecurityStats stats) {
    SslInitializer sslInitializer = mock(SslInitializer.class);
    doReturn(10L).when(sslInitializer).getHandshakesStarted();
    doReturn(6L).when(sslInitializer).getHandshakesSuccessful();
    doReturn(3L).when(sslInitializer).getHandshakesFailed();
    stats.registerSslHandshakeSensors(sslInitializer);
    stats.recordSslSuccess();
    stats.recordSslSuccess();
    stats.recordSslError();
    stats.recordNonSslRequest();
    stats.recordLiveConnectionCount(5);
    stats.recordRejectedConnectionCount(1);
    stats.recordRejectedConnectionCount(1);
  }

  private static String metricName(SecurityOtelMetricEntity metricEntity) {
    return metricEntity.getMetricEntity().getMetricName();
  }

  private static Attributes outcomeAttributes(VeniceOperationOutcome outcome) {
    return Attributes.builder()
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), CLUSTER_NAME)
        .put(VENICE_OPERATION_OUTCOME.getDimensionNameInDefaultFormat(), outcome.getDimensionValue())
        .build();
  }
}
