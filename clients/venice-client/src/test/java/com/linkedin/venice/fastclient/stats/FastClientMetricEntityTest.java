package com.linkedin.venice.fastclient.stats;

import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_FANOUT_TYPE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_METHOD;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_REJECTION_REASON;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STORE_NAME;
import static com.linkedin.venice.utils.Utils.setOf;
import static org.testng.Assert.assertEquals;

import com.linkedin.venice.client.stats.BasicClientStats;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.stats.metrics.MetricType;
import com.linkedin.venice.stats.metrics.MetricUnit;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityTestFixture;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityTestFixture.MetricEntityExpectation;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;


public class FastClientMetricEntityTest {
  @Test
  public void testMetricEntities() {
    new ModuleMetricEntityTestFixture<>(FastClientMetricEntity.class, expectedDefinitions()).assertAll();
  }

  /** "call_count", "call_time" and the key counts are intentionally shared by the thin-client enums. */
  @Test
  public void testFastClientMetricEntitiesCoverClientAndFastClientEnums() {
    ModuleMetricEntityTestFixture.assertNoDuplicateMetricNamesAcrossEnums(
        setOf("call_count", "call_time", "request.key_count", "response.key_count"),
        FastClientStats.getFastClientMetricEntityEnumClasses());
    Set<MetricEntity> expected = Collections.newSetFromMap(new IdentityHashMap<>());
    expected.addAll(BasicClientStats.CLIENT_METRIC_ENTITIES);
    for (FastClientMetricEntity entity: FastClientMetricEntity.values()) {
      expected.add(entity.getMetricEntity());
    }
    Set<MetricEntity> actual = Collections.newSetFromMap(new IdentityHashMap<>());
    actual.addAll(FastClientStats.FAST_CLIENT_METRIC_ENTITIES);
    assertEquals(actual, expected);
  }

  private static Map<FastClientMetricEntity, MetricEntityExpectation> expectedDefinitions() {
    Map<FastClientMetricEntity, MetricEntityExpectation> map = new HashMap<>();
    map.put(
        FastClientMetricEntity.RETRY_REQUEST_WIN_COUNT,
        new MetricEntityExpectation(
            "retry.request.win_count",
            MetricType.COUNTER,
            MetricUnit.NUMBER,
            "Count of retry requests which won",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    map.put(
        FastClientMetricEntity.METADATA_STALENESS_DURATION,
        new MetricEntityExpectation(
            "metadata.staleness_duration",
            MetricType.ASYNC_GAUGE,
            MetricUnit.MILLISECOND,
            "High watermark of metadata staleness in ms",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME)));
    map.put(
        FastClientMetricEntity.REQUEST_FANOUT_COUNT,
        new MetricEntityExpectation(
            "request.fanout_count",
            MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS,
            MetricUnit.NUMBER,
            "Fanout size for requests",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD, VENICE_REQUEST_FANOUT_TYPE)));
    map.put(
        FastClientMetricEntity.REQUEST_REJECTION_COUNT,
        new MetricEntityExpectation(
            "request.rejection_count",
            MetricType.COUNTER,
            MetricUnit.NUMBER,
            "Count of requests rejected by the client",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD, VENICE_REQUEST_REJECTION_REASON)));
    map.put(
        FastClientMetricEntity.REQUEST_REJECTION_RATIO,
        new MetricEntityExpectation(
            "request.rejection_ratio",
            MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS,
            MetricUnit.NUMBER,
            "Ratio of requests rejected by the client to total requests",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD, VENICE_REQUEST_REJECTION_REASON)));
    map.put(
        FastClientMetricEntity.RECORD_CACHE_HIT_COUNT,
        new MetricEntityExpectation(
            "record_cache.hit_count",
            MetricType.COUNTER,
            MetricUnit.NUMBER,
            "Count of keys served from the record cache",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    map.put(
        FastClientMetricEntity.RECORD_CACHE_HIT_CALL_TIME,
        new MetricEntityExpectation(
            "record_cache.hit.call_time",
            MetricType.HISTOGRAM,
            MetricUnit.MILLISECOND,
            "Latency of successful record cache lookups, including decompression and deserialization",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    map.put(
        FastClientMetricEntity.RECORD_CACHE_READ_FAILURE_COUNT,
        new MetricEntityExpectation(
            "record_cache.read_failure_count",
            MetricType.COUNTER,
            MetricUnit.NUMBER,
            "Count of record cache reads that failed and fell back to the server",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    map.put(
        FastClientMetricEntity.RECORD_CACHE_ENTRY_COUNT,
        new MetricEntityExpectation(
            "record_cache.entry_count",
            MetricType.ASYNC_GAUGE,
            MetricUnit.NUMBER,
            "Estimated number of entries in the record cache",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME)));
    map.put(
        FastClientMetricEntity.RECORD_CACHE_SIZE,
        new MetricEntityExpectation(
            "record_cache.size",
            MetricType.ASYNC_GAUGE,
            MetricUnit.BYTES,
            "Estimated weight of the record cache in bytes",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME)));
    return map;
  }
}
