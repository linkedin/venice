package com.linkedin.venice.router.stats;

import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_HOST_UNHEALTHY_REASON;
import static com.linkedin.venice.utils.Utils.setOf;

import com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.stats.metrics.MetricType;
import com.linkedin.venice.stats.metrics.MetricUnit;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityInterface;
import java.util.Set;


/**
 * OTel metric entity definitions for {@link HostHealthStats}. They have no per-host dimension, as only the total stats
 * of {@link AggHostHealthStats} emit them.
 */
public enum HostHealthOtelMetricEntity implements ModuleMetricEntityInterface {
  UNHEALTHY_CHECK_COUNT(
      "host_health.unhealthy_check_count", MetricType.ASYNC_COUNTER_FOR_HIGH_PERF_CASES, MetricUnit.NUMBER,
      "Count of host health checks during request routing that found a storage host unhealthy, by reason",
      setOf(VENICE_CLUSTER_NAME, VENICE_HOST_UNHEALTHY_REASON)
  ),

  UNHEALTHY_HOST_COUNT(
      "host_health.unhealthy_host_count", MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS, MetricUnit.NUMBER,
      "Number of storage hosts the router has marked unhealthy, by reason",
      setOf(VENICE_CLUSTER_NAME, VENICE_HOST_UNHEALTHY_REASON)
  ),

  UNHEALTHY_PENDING_QUEUE_DURATION(
      "host_health.unhealthy_pending_queue_duration", MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS, MetricUnit.MILLISECOND,
      "Time a storage host stayed unhealthy because of too many pending requests", setOf(VENICE_CLUSTER_NAME)
  ),

  LEAKED_PENDING_REQUEST_COUNT(
      "host_health.leaked_pending_request_count", MetricType.COUNTER, MetricUnit.NUMBER,
      "Count of pending requests to storage hosts that never completed and were cleaned up", setOf(VENICE_CLUSTER_NAME)
  );

  private final MetricEntity metricEntity;

  HostHealthOtelMetricEntity(
      String metricName,
      MetricType metricType,
      MetricUnit unit,
      String description,
      Set<VeniceMetricsDimensions> dimensions) {
    this.metricEntity = new MetricEntity(metricName, metricType, unit, description, dimensions);
  }

  @Override
  public MetricEntity getMetricEntity() {
    return metricEntity;
  }
}
