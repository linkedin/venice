package com.linkedin.venice.fastclient.stats;

import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_FANOUT_TYPE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_METHOD;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_REJECTION_REASON;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STORE_NAME;
import static com.linkedin.venice.utils.Utils.setOf;

import com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.stats.metrics.MetricType;
import com.linkedin.venice.stats.metrics.MetricUnit;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityInterface;
import java.util.Set;


public enum FastClientMetricEntity implements ModuleMetricEntityInterface {
  /**
   * Count of retry requests where the retry "won" (outperformed the original).
   */
  RETRY_REQUEST_WIN_COUNT(
      "retry.request.win_count", MetricType.COUNTER, MetricUnit.NUMBER, "Count of retry requests which won",
      setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)
  ),

  /**
   * Metadata staleness watermark reported asynchronously in milliseconds.
   */
  METADATA_STALENESS_DURATION(
      "metadata.staleness_duration", MetricType.ASYNC_GAUGE, MetricUnit.MILLISECOND,
      "High watermark of metadata staleness in ms", setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME)
  ),

  /**
   * Fanout size distribution for requests, with fanout type as a dimension.
   */
  REQUEST_FANOUT_COUNT(
      "request.fanout_count", MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS, MetricUnit.NUMBER, "Fanout size for requests",
      setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD, VENICE_REQUEST_FANOUT_TYPE)
  ),

  /**
   * Count of requests rejected by the client.
   */
  REQUEST_REJECTION_COUNT(
      "request.rejection_count", MetricType.COUNTER, MetricUnit.NUMBER, "Count of requests rejected by the client",
      setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD, VENICE_REQUEST_REJECTION_REASON)
  ),

  /**
   * Ratio of requests rejected by the client to total requests.
   * TODO: Evaluate if this metric can be implemented as a derived OTel metric and if so, migrate to that.
   */
  REQUEST_REJECTION_RATIO(
      "request.rejection_ratio", MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS, MetricUnit.NUMBER,
      "Ratio of requests rejected by the client to total requests",
      setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD, VENICE_REQUEST_REJECTION_REASON)
  ),

  /**
   * Count of keys served from the record cache.
   */
  RECORD_CACHE_HIT_COUNT(
      "record_cache.hit_count", MetricType.COUNTER, MetricUnit.NUMBER, "Count of keys served from the record cache",
      setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)
  ),

  /**
   * Time for a successful record cache lookup: cache read, metadata resolution, decompression and deserialization.
   * Misses and failed reads are not recorded.
   */
  RECORD_CACHE_HIT_CALL_TIME(
      "record_cache.hit.call_time", MetricType.HISTOGRAM, MetricUnit.MILLISECOND,
      "Latency of successful record cache lookups, including decompression and deserialization",
      setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)
  ),

  /**
   * Count of record cache reads that failed and fell back to the server.
   */
  RECORD_CACHE_READ_FAILURE_COUNT(
      "record_cache.read_failure_count", MetricType.COUNTER, MetricUnit.NUMBER,
      "Count of record cache reads that failed and fell back to the server",
      setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)
  ),

  /**
   * Estimated number of entries in the record cache.
   */
  RECORD_CACHE_ENTRY_COUNT(
      "record_cache.entry_count", MetricType.ASYNC_GAUGE, MetricUnit.NUMBER,
      "Estimated number of entries in the record cache", setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME)
  ),

  /**
   * Estimated eviction weight of the record cache in bytes (keys, values and a per-entry allowance; not heap usage).
   */
  RECORD_CACHE_SIZE(
      "record_cache.size", MetricType.ASYNC_GAUGE, MetricUnit.BYTES, "Estimated weight of the record cache in bytes",
      setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME)
  );

  private final MetricEntity entity;

  FastClientMetricEntity(
      MetricType metricType,
      MetricUnit unit,
      String description,
      Set<VeniceMetricsDimensions> dimensions) {
    this.entity = new MetricEntity(this.name().toLowerCase(), metricType, unit, description, dimensions);
  }

  FastClientMetricEntity(
      String name,
      MetricType metricType,
      MetricUnit unit,
      String description,
      Set<VeniceMetricsDimensions> dimensions) {
    this.entity = new MetricEntity(name, metricType, unit, description, dimensions);
  }

  @Override
  public MetricEntity getMetricEntity() {
    return entity;
  }
}
