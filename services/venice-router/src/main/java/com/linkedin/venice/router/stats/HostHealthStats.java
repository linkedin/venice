package com.linkedin.venice.router.stats;

import static com.linkedin.venice.router.stats.HostHealthOtelMetricEntity.LEAKED_PENDING_REQUEST_COUNT;
import static com.linkedin.venice.router.stats.HostHealthOtelMetricEntity.UNHEALTHY_CHECK_COUNT;
import static com.linkedin.venice.router.stats.HostHealthOtelMetricEntity.UNHEALTHY_HOST_COUNT;
import static com.linkedin.venice.router.stats.HostHealthOtelMetricEntity.UNHEALTHY_PENDING_QUEUE_DURATION;

import com.linkedin.venice.stats.AbstractVeniceAggStats;
import com.linkedin.venice.stats.AbstractVeniceStats;
import com.linkedin.venice.stats.OpenTelemetryMetricsSetup;
import com.linkedin.venice.stats.VeniceOpenTelemetryMetricsRepository;
import com.linkedin.venice.stats.dimensions.VeniceHostUnhealthyReason;
import com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions;
import com.linkedin.venice.stats.metrics.MetricEntityStateBase;
import com.linkedin.venice.stats.metrics.MetricEntityStateOneEnum;
import com.linkedin.venice.stats.metrics.TehutiMetricNameEnum;
import io.opentelemetry.api.common.Attributes;
import io.tehuti.metrics.MeasurableStat;
import io.tehuti.metrics.MetricsRepository;
import io.tehuti.metrics.Sensor;
import io.tehuti.metrics.stats.Avg;
import io.tehuti.metrics.stats.Count;
import io.tehuti.metrics.stats.Max;
import io.tehuti.metrics.stats.Min;
import io.tehuti.metrics.stats.OccurrenceRate;
import io.tehuti.metrics.stats.SampledTotal;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;


/**
 * This class is used to monitor the various reasons for unhealthy hosts.
 *
 * <p>Only the total stats emit OTel metrics: {@link AggHostHealthStats} records every event to them, so the OTel
 * metrics need no per-host dimension. The per-host stats keep their Tehuti sensors.
 */
public class HostHealthStats extends AbstractVeniceStats {
  enum TehutiMetricName implements TehutiMetricNameEnum {
    UNHEALTHY_HOST_OFFLINE_INSTANCE, UNHEALTHY_HOST_TOO_MANY_PENDING_REQUEST, UNHEALTHY_HOST_HEART_BEAT_FAILURE,
    LEAKED_PENDING_REQUEST_COUNT, UNHEALTHY_PENDING_QUEUE_DURATION, UNHEALTHY_HOST_DELAY_JOIN,
    UNHEALTHY_HOST_COUNT_CAUSED_BY_PENDING_QUEUE, UNHEALTHY_HOST_COUNT_CAUSED_BY_ROUTER_HEART_BEAT
  }

  private final VeniceOpenTelemetryMetricsRepository otelRepository;
  private final Map<VeniceMetricsDimensions, String> baseDimensionsMap;
  private final MetricEntityStateOneEnum<VeniceHostUnhealthyReason> unhealthyHostOfflineInstance;
  private final MetricEntityStateOneEnum<VeniceHostUnhealthyReason> unhealthyHostTooManyPendingRequest;
  private final MetricEntityStateOneEnum<VeniceHostUnhealthyReason> unhealthyHostHeartBeatFailure;
  private final MetricEntityStateBase leakedPendingRequestCount;
  private final MetricEntityStateBase unhealthyPendingQueueDuration;
  // Tehuti only: the count of the OTel unhealthy pending queue duration metric covers it
  private final Sensor unhealthyPendingRateSensor;
  private final MetricEntityStateOneEnum<VeniceHostUnhealthyReason> unhealthyHostDelayJoin;
  // Only the total stats record the unhealthy host counts; null in the per-host stats
  private final MetricEntityStateOneEnum<VeniceHostUnhealthyReason> unhealthyHostCountCausedByPendingQueue;
  private final MetricEntityStateOneEnum<VeniceHostUnhealthyReason> unhealthyHostCountCausedByHeartBeat;

  public HostHealthStats(MetricsRepository metricsRepository, String name, String clusterName) {
    super(metricsRepository, name);
    boolean isTotal = name.equals(AbstractVeniceAggStats.STORE_NAME_FOR_TOTAL_STAT);
    OpenTelemetryMetricsSetup.OpenTelemetryMetricsSetupInfo otelData =
        OpenTelemetryMetricsSetup.builder(metricsRepository)
            .setClusterName(clusterName)
            .setOtelEnabledOverride(isTotal)
            .build();
    this.otelRepository = otelData.getOtelRepository();
    this.baseDimensionsMap = otelData.getBaseDimensionsMap();
    Attributes baseAttributes = otelData.getBaseAttributes();

    this.unhealthyHostOfflineInstance =
        createReasonMetric(UNHEALTHY_CHECK_COUNT, TehutiMetricName.UNHEALTHY_HOST_OFFLINE_INSTANCE, new Count());
    this.unhealthyHostTooManyPendingRequest = createReasonMetric(
        UNHEALTHY_CHECK_COUNT,
        TehutiMetricName.UNHEALTHY_HOST_TOO_MANY_PENDING_REQUEST,
        new Count());
    this.unhealthyHostHeartBeatFailure =
        createReasonMetric(UNHEALTHY_CHECK_COUNT, TehutiMetricName.UNHEALTHY_HOST_HEART_BEAT_FAILURE, new Count());
    this.leakedPendingRequestCount = MetricEntityStateBase.create(
        LEAKED_PENDING_REQUEST_COUNT.getMetricEntity(),
        otelRepository,
        this::registerSensor,
        TehutiMetricName.LEAKED_PENDING_REQUEST_COUNT,
        Collections.singletonList(new Count()),
        baseDimensionsMap,
        baseAttributes);
    this.unhealthyPendingQueueDuration = MetricEntityStateBase.create(
        UNHEALTHY_PENDING_QUEUE_DURATION.getMetricEntity(),
        otelRepository,
        this::registerSensor,
        TehutiMetricName.UNHEALTHY_PENDING_QUEUE_DURATION,
        Arrays.asList(new Avg(), new Min(), new Max(), new SampledTotal()),
        baseDimensionsMap,
        baseAttributes);
    this.unhealthyPendingRateSensor = registerSensor("unhealthy_pending_queue", new OccurrenceRate());
    this.unhealthyHostDelayJoin =
        createReasonMetric(UNHEALTHY_CHECK_COUNT, TehutiMetricName.UNHEALTHY_HOST_DELAY_JOIN, new OccurrenceRate());
    if (isTotal) {
      // This is trying to avoid emit unnecessary metrics per route
      this.unhealthyHostCountCausedByPendingQueue = createReasonMetric(
          UNHEALTHY_HOST_COUNT,
          TehutiMetricName.UNHEALTHY_HOST_COUNT_CAUSED_BY_PENDING_QUEUE,
          new Avg(),
          new Min(),
          new Max());
      this.unhealthyHostCountCausedByHeartBeat = createReasonMetric(
          UNHEALTHY_HOST_COUNT,
          TehutiMetricName.UNHEALTHY_HOST_COUNT_CAUSED_BY_ROUTER_HEART_BEAT,
          new Avg(),
          new Min(),
          new Max());
    } else {
      this.unhealthyHostCountCausedByPendingQueue = null;
      this.unhealthyHostCountCausedByHeartBeat = null;
    }
  }

  /**
   * Each reason keeps its own Tehuti sensor, while the OTel metric is shared and tells the reasons apart with the
   * {@link VeniceHostUnhealthyReason} dimension.
   */
  private MetricEntityStateOneEnum<VeniceHostUnhealthyReason> createReasonMetric(
      HostHealthOtelMetricEntity otelMetric,
      TehutiMetricName tehutiMetricName,
      MeasurableStat... tehutiStats) {
    return MetricEntityStateOneEnum.create(
        otelMetric.getMetricEntity(),
        otelRepository,
        this::registerSensor,
        tehutiMetricName,
        Arrays.asList(tehutiStats),
        baseDimensionsMap,
        VeniceHostUnhealthyReason.class);
  }

  public void recordUnhealthyHostOfflineInstance() {
    unhealthyHostOfflineInstance.record(1, VeniceHostUnhealthyReason.OFFLINE_INSTANCE);
  }

  public void recordUnhealthyHostTooManyPendingRequest() {
    unhealthyHostTooManyPendingRequest.record(1, VeniceHostUnhealthyReason.TOO_MANY_PENDING_REQUEST);
  }

  public void recordUnhealthyHostHeartBeatFailure() {
    unhealthyHostHeartBeatFailure.record(1, VeniceHostUnhealthyReason.HEART_BEAT_FAILURE);
  }

  public void recordLeakedPendingRequestCount() {
    leakedPendingRequestCount.record(1);
  }

  public void recordUnhealthyPendingQueueDuration(double duration) {
    unhealthyPendingRateSensor.record();
    unhealthyPendingQueueDuration.record(duration);
  }

  public void recordUnhealthyHostCountCausedByPendingQueue(int count) {
    if (unhealthyHostCountCausedByPendingQueue != null) {
      unhealthyHostCountCausedByPendingQueue.record(count, VeniceHostUnhealthyReason.TOO_MANY_PENDING_REQUEST);
    }
  }

  public void recordUnhealthyHostCountCausedByRouterHeartBeat(int count) {
    if (unhealthyHostCountCausedByHeartBeat != null) {
      unhealthyHostCountCausedByHeartBeat.record(count, VeniceHostUnhealthyReason.HEART_BEAT_FAILURE);
    }
  }

  public void recordUnhealthyHostDelayJoin() {
    unhealthyHostDelayJoin.record(1, VeniceHostUnhealthyReason.DELAY_JOIN);
  }
}
