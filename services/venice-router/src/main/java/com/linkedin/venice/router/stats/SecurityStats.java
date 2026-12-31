package com.linkedin.venice.router.stats;

import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.CONNECTION_ACTIVE_COUNT;
import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.CONNECTION_NON_SSL_REQUEST_COUNT;
import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.CONNECTION_REJECTED_COUNT;
import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.SSL_HANDSHAKE_COUNT;
import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.SSL_HANDSHAKE_CUMULATIVE_FAILED_COUNT;
import static com.linkedin.venice.router.stats.SecurityOtelMetricEntity.SSL_HANDSHAKE_PENDING_COUNT;

import com.linkedin.alpini.netty4.ssl.SslInitializer;
import com.linkedin.venice.stats.AbstractVeniceStats;
import com.linkedin.venice.stats.LongAdderRateGauge;
import com.linkedin.venice.stats.OpenTelemetryMetricsSetup;
import com.linkedin.venice.stats.VeniceOpenTelemetryMetricsRepository;
import com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions;
import com.linkedin.venice.stats.dimensions.VeniceOperationOutcome;
import com.linkedin.venice.stats.metrics.AsyncMetricEntityStateBase;
import com.linkedin.venice.stats.metrics.MetricEntityStateBase;
import com.linkedin.venice.stats.metrics.MetricEntityStateOneEnum;
import com.linkedin.venice.stats.metrics.TehutiMetricNameEnum;
import io.opentelemetry.api.common.Attributes;
import io.tehuti.metrics.MetricsRepository;
import io.tehuti.metrics.Sensor;
import io.tehuti.metrics.stats.AsyncGauge;
import io.tehuti.metrics.stats.Avg;
import io.tehuti.metrics.stats.Count;
import io.tehuti.metrics.stats.Max;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;


public class SecurityStats extends AbstractVeniceStats {
  enum TehutiMetricName implements TehutiMetricNameEnum {
    SSL_ERROR, SSL_SUCCESS, CONNECTION_COUNT_GAUGE, NON_SSL_REQUEST_COUNT, REJECTED_CONNECTION_COUNT,
    PENDING_SSL_HANDSHAKE_COUNT, TOTAL_FAILED_SSL_HANDSHAKE_COUNT
  }

  private final VeniceOpenTelemetryMetricsRepository otelRepository;
  private final Map<VeniceMetricsDimensions, String> baseDimensionsMap;
  private final Attributes baseAttributes;
  private final MetricEntityStateOneEnum<VeniceOperationOutcome> sslErrorCount;
  private final MetricEntityStateOneEnum<VeniceOperationOutcome> sslSuccessCount;
  // Tehuti only: OTel reads the same active connection count through the connection.active_count gauge
  private final Sensor liveConnectionCountSensor;
  private final MetricEntityStateBase nonSslRequestCount;
  private final MetricEntityStateBase rejectedConnectionCount;

  private final AtomicInteger activeConnectionCount = new AtomicInteger();

  public SecurityStats(MetricsRepository repository, String name, String clusterName) {
    super(repository, name);
    OpenTelemetryMetricsSetup.OpenTelemetryMetricsSetupInfo otelData =
        OpenTelemetryMetricsSetup.builder(repository).setClusterName(clusterName).build();
    this.otelRepository = otelData.getOtelRepository();
    this.baseDimensionsMap = otelData.getBaseDimensionsMap();
    this.baseAttributes = otelData.getBaseAttributes();

    this.sslErrorCount = createSslHandshakeCountMetric(TehutiMetricName.SSL_ERROR);
    this.sslSuccessCount = createSslHandshakeCountMetric(TehutiMetricName.SSL_SUCCESS);
    this.liveConnectionCountSensor = registerSensor("connection_count", new Avg(), new Max());
    registerAsyncGauge(
        CONNECTION_ACTIVE_COUNT,
        TehutiMetricName.CONNECTION_COUNT_GAUGE,
        () -> activeConnectionCount.get());
    this.nonSslRequestCount = MetricEntityStateBase.create(
        CONNECTION_NON_SSL_REQUEST_COUNT.getMetricEntity(),
        otelRepository,
        this::registerSensor,
        TehutiMetricName.NON_SSL_REQUEST_COUNT,
        Arrays.asList(new Avg(), new Max()),
        baseDimensionsMap,
        baseAttributes);
    this.rejectedConnectionCount = MetricEntityStateBase.create(
        CONNECTION_REJECTED_COUNT.getMetricEntity(),
        otelRepository,
        this::registerSensor,
        TehutiMetricName.REJECTED_CONNECTION_COUNT,
        Collections.singletonList(new LongAdderRateGauge()),
        baseDimensionsMap,
        baseAttributes);
  }

  /** ssl_error and ssl_success keep their own Tehuti sensors and share one OTel metric with an outcome dimension. */
  private MetricEntityStateOneEnum<VeniceOperationOutcome> createSslHandshakeCountMetric(
      TehutiMetricName tehutiMetricName) {
    return MetricEntityStateOneEnum.create(
        SSL_HANDSHAKE_COUNT.getMetricEntity(),
        otelRepository,
        this::registerSensor,
        tehutiMetricName,
        Collections.singletonList(new Count()),
        baseDimensionsMap,
        VeniceOperationOutcome.class);
  }

  /** Registers a Tehuti {@link AsyncGauge} and an OTel ASYNC_GAUGE that read the same value. */
  private void registerAsyncGauge(
      SecurityOtelMetricEntity otelMetric,
      TehutiMetricName tehutiMetricName,
      LongSupplier valueSupplier) {
    AsyncMetricEntityStateBase.create(
        otelMetric.getMetricEntity(),
        otelRepository,
        this::registerSensor,
        tehutiMetricName,
        Collections.singletonList(
            new AsyncGauge((ignored1, ignored2) -> valueSupplier.getAsLong(), tehutiMetricName.getMetricName())),
        baseDimensionsMap,
        baseAttributes,
        valueSupplier);
  }

  public void recordSslError() {
    this.sslErrorCount.record(1, VeniceOperationOutcome.FAIL);
  }

  public void recordSslSuccess() {
    this.sslSuccessCount.record(1, VeniceOperationOutcome.SUCCESS);
  }

  /**
   * Record all HTTP requests received in routers.
   */
  public void recordNonSslRequest() {
    this.nonSslRequestCount.record(1);
  }

  /**
   * This function will be triggered in {@link com.linkedin.alpini.netty4.handlers.ConnectionControlHandler}
   * or {@link com.linkedin.alpini.netty4.handlers.ConnectionLimitHandler} depending on the connection handle mode.
   */
  public void recordLiveConnectionCount(int connectionCount) {
    this.activeConnectionCount.set(connectionCount);
    updateConnectionCountInCurrentMetricTimeWindow();
  }

  public void recordRejectedConnectionCount(int rejectedConnectionCount) {
    this.rejectedConnectionCount.record(rejectedConnectionCount);
  }

  /**
   * Calling this function doesn't mean the active connection counter is updated; this function will only update
   * the metric with the connection counter maintained above {@link SecurityStats#activeConnectionCount}
   *
   * Since new connections or inactive connections events might not happen in each one-minute time window, a more
   * active path like data request path will be leveraged to record avg/max connections in each time window.
   */
  public void updateConnectionCountInCurrentMetricTimeWindow() {
    this.liveConnectionCountSensor.record(activeConnectionCount.get());
  }

  public void registerSslHandshakeSensors(SslInitializer sslInitializer) {
    registerAsyncGauge(
        SSL_HANDSHAKE_PENDING_COUNT,
        TehutiMetricName.PENDING_SSL_HANDSHAKE_COUNT,
        () -> sslInitializer.getHandshakesStarted()
            - (sslInitializer.getHandshakesSuccessful() + sslInitializer.getHandshakesFailed()));
    registerAsyncGauge(
        SSL_HANDSHAKE_CUMULATIVE_FAILED_COUNT,
        TehutiMetricName.TOTAL_FAILED_SSL_HANDSHAKE_COUNT,
        sslInitializer::getHandshakesFailed);
  }
}
