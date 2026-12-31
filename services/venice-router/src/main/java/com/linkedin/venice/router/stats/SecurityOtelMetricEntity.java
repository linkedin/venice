package com.linkedin.venice.router.stats;

import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_OPERATION_OUTCOME;
import static com.linkedin.venice.utils.Utils.setOf;

import com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.stats.metrics.MetricType;
import com.linkedin.venice.stats.metrics.MetricUnit;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityInterface;
import java.util.Set;


/**
 * OTel metric entity definitions for {@link SecurityStats}: client connections to the router and their SSL handshakes.
 */
public enum SecurityOtelMetricEntity implements ModuleMetricEntityInterface {
  CONNECTION_ACTIVE_COUNT(
      "connection.active_count", MetricType.ASYNC_GAUGE, MetricUnit.NUMBER,
      "Number of active client connections to the router", setOf(VENICE_CLUSTER_NAME)
  ),

  CONNECTION_REJECTED_COUNT(
      "connection.rejected_count", MetricType.ASYNC_COUNTER_FOR_HIGH_PERF_CASES, MetricUnit.NUMBER,
      "Count of client connections rejected because the router reached its connection limit", setOf(VENICE_CLUSTER_NAME)
  ),

  CONNECTION_NON_SSL_REQUEST_COUNT(
      "connection.non_ssl_request_count", MetricType.ASYNC_COUNTER_FOR_HIGH_PERF_CASES, MetricUnit.NUMBER,
      "Count of requests received on connections without SSL", setOf(VENICE_CLUSTER_NAME)
  ),

  SSL_HANDSHAKE_COUNT(
      "connection.ssl_handshake.count", MetricType.COUNTER, MetricUnit.NUMBER,
      "Count of completed SSL handshakes by outcome", setOf(VENICE_CLUSTER_NAME, VENICE_OPERATION_OUTCOME)
  ),

  SSL_HANDSHAKE_PENDING_COUNT(
      "connection.ssl_handshake.pending_count", MetricType.ASYNC_GAUGE, MetricUnit.NUMBER,
      "Number of SSL handshakes started but not completed", setOf(VENICE_CLUSTER_NAME)
  ),

  SSL_HANDSHAKE_CUMULATIVE_FAILED_COUNT(
      "connection.ssl_handshake.cumulative_failed_count", MetricType.ASYNC_GAUGE, MetricUnit.NUMBER,
      "Failed SSL handshakes since the router started, including connections closed during the handshake",
      setOf(VENICE_CLUSTER_NAME)
  );

  private final MetricEntity metricEntity;

  SecurityOtelMetricEntity(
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
