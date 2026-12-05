package com.linkedin.venice.fastclient;

import static com.linkedin.venice.fastclient.meta.StoreMetadataFetchMode.SERVER_BASED_METADATA;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RECORD_CACHE_ENTRY_COUNT;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RECORD_CACHE_HIT_CALL_TIME;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RECORD_CACHE_HIT_COUNT;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RECORD_CACHE_READ_FAILURE_COUNT;
import static com.linkedin.venice.fastclient.stats.FastClientMetricEntity.RECORD_CACHE_SIZE;
import static com.linkedin.venice.utils.TestUtils.assertCommand;
import static com.linkedin.venice.utils.TestUtils.waitForNonDeterministicAssertion;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.github.benmanes.caffeine.cache.Ticker;
import com.linkedin.venice.client.store.AbstractAvroStoreClient;
import com.linkedin.venice.client.store.AvroGenericStoreClient;
import com.linkedin.venice.client.store.transport.D2TransportClient;
import com.linkedin.venice.client.store.transport.TransportClientResponse;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.fastclient.factory.ClientFactory;
import com.linkedin.venice.fastclient.meta.InstanceHealthMonitorConfig;
import com.linkedin.venice.fastclient.meta.RequestBasedMetadata;
import com.linkedin.venice.fastclient.stats.FastClientMetricEntity;
import com.linkedin.venice.fastclient.transport.InternalTransportClient;
import com.linkedin.venice.fastclient.transport.R2TransportClient;
import com.linkedin.venice.fastclient.utils.AbstractClientEndToEndSetup;
import com.linkedin.venice.fastclient.utils.ClientTestUtils;
import com.linkedin.venice.integration.utils.VeniceRouterWrapper;
import com.linkedin.venice.meta.CurrentVersionType;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.read.RequestType;
import com.linkedin.venice.read.protocol.request.router.MultiGetRouterRequestKeyV1;
import com.linkedin.venice.samza.VeniceSystemProducer;
import com.linkedin.venice.serializer.RecordDeserializer;
import com.linkedin.venice.serializer.SerializerDeserializerFactory;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.utils.EncodingUtils;
import com.linkedin.venice.utils.IntegrationTestPushUtils;
import com.linkedin.venice.utils.OpenTelemetryDataTestUtils;
import com.linkedin.venice.utils.Utils;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.ExponentialHistogramPointData;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.data.PointData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.tehuti.metrics.MetricsRepository;
import java.io.IOException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.testng.annotations.Test;


/**
 * End-to-end checks for the Fast Client record cache against a real cluster: hit/miss attribution on the wire,
 * byte-budget admission and eviction, hybrid entry age, nearline staleness, version swaps and long-tail retries.
 *
 * Each cached client is layered like {@link ClientFactory} builds it, except that a {@link RecordingTransportClient}
 * sits in front of the R2 transport (so tests can see which keys go to servers and hold one response) and a
 * controllable {@link Ticker} drives cache entry age. Long-tail retry is off unless a test needs it.
 */
public class FastClientRecordCacheIntegrationTest extends AbstractClientEndToEndSetup {
  private static final long CACHE_BUDGET_IN_BYTES = 1024 * 1024;
  private static final long HYBRID_ENTRY_AGE_IN_NS = TimeUnit.SECONDS.toNanos(120);
  /** Long enough that no periodic metadata refresh runs while a test executes. */
  private static final long NO_REFRESH_INTERVAL_IN_SECONDS = 3600;
  /** Long enough to fit a warm, write and stale-read round between two refreshes. */
  private static final long HYBRID_REFRESH_INTERVAL_IN_SECONDS = 20;
  private static final long REFRESH_WAIT_MS = TimeUnit.SECONDS.toMillis(2 * HYBRID_REFRESH_INTERVAL_IN_SECONDS);
  private static final int MAX_STALENESS_ROUNDS = 3;
  /** Well above a local read's latency, so only the held request is retried. */
  private static final int RETRY_THRESHOLD_IN_MICROS = (int) TimeUnit.MILLISECONDS.toMicros(500);
  private static final int KEY_COUNT = 10;
  private static final int NEARLINE_VALUE_BASE = 1000;
  private static final RecordDeserializer<MultiGetRouterRequestKeyV1> MULTI_GET_KEY_DESERIALIZER =
      SerializerDeserializerFactory.getAvroSpecificDeserializer(MultiGetRouterRequestKeyV1.class);

  @Test(timeOut = TIME_OUT)
  public void testCacheHitsAndMixedBatchGetRequestOnlyMissingKeys() throws Exception {
    try (CachedClient cached = startCachedClient(storeName, CACHE_BUDGET_IN_BYTES, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      assertEquals(cached.metadata.getCurrentVersionType(), CurrentVersionType.BATCH_ONLY);
      for (String key: keys(0, 2)) {
        assertValue(cached.get(key), valueOf(key));
        assertValue(cached.get(key), valueOf(key));
        assertEquals(cached.transport.getCount(key), 1, "A cache hit must not reach a server for " + key);
      }

      Set<String> batchKeys = new HashSet<>(keys(0, 4));
      assertBatchValues(cached.client.batchGet(batchKeys).get(), batchKeys);
      assertEquals(cached.transport.postedKeys(), new HashSet<>(keys(2, 4)), "Only misses should be requested");
      assertEquals(cached.transport.getCount(), 2, "batchGet must not issue single gets");

      int postsAfterFirstBatch = cached.transport.postCount();
      assertBatchValues(cached.client.batchGet(batchKeys).get(), batchKeys);
      assertEquals(cached.transport.postCount(), postsAfterFirstBatch, "A fully cached batchGet must not post");

      // batchGet responses fill the cache that single gets read from.
      assertValue(cached.get(keyPrefix + 2), 2);
      assertEquals(cached.transport.getCount(keyPrefix + 2), 0);

      // Single gets: the second read of key_0 and key_1, then key_2. Batch gets: key_0..key_1, then key_0..key_3.
      cached.assertReadMetrics(RequestType.SINGLE_GET, 3);
      cached.assertReadMetrics(RequestType.MULTI_GET_STREAMING, 6);
      assertEquals(cached.gauge(RECORD_CACHE_ENTRY_COUNT), 4);
    }
  }

  @Test(timeOut = TIME_OUT)
  public void testCacheAdmissionAndEvictionFollowConfiguredByteBudget() throws Exception {
    // key_10..key_19 serialize to the same length and their values to one byte, so every entry weighs the same.
    List<String> sameWeightKeys = keys(10, 20);
    String key = sameWeightKeys.get(0);
    long entryWeight;
    try (CachedClient cached = startCachedClient(storeName, CACHE_BUDGET_IN_BYTES, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      assertValue(cached.get(key), 10);
      assertEquals(cached.gauge(RECORD_CACHE_ENTRY_COUNT), 1);
      // Caffeine updates the weighted size during asynchronous maintenance, unlike the entry count.
      waitForNonDeterministicAssertion(10, TimeUnit.SECONDS, () -> assertTrue(cached.gauge(RECORD_CACHE_SIZE) > 0));
      entryWeight = cached.gauge(RECORD_CACHE_SIZE);
    }

    try (CachedClient cached = startCachedClient(storeName, entryWeight, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      assertValue(cached.get(key), 10);
      assertValue(cached.get(key), 10);
      assertEquals(cached.transport.getCount(key), 1, "An entry exactly at the budget must be served from cache");
      waitForNonDeterministicAssertion(
          10,
          TimeUnit.SECONDS,
          () -> assertEquals(cached.gauge(RECORD_CACHE_SIZE), entryWeight));
    }

    try (CachedClient cached = startCachedClient(storeName, entryWeight - 1, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      assertValue(cached.get(key), 10);
      assertValue(cached.get(key), 10);
      assertEquals(cached.transport.getCount(key), 2, "An entry over the budget must not be cached");
      assertEquals(cached.gauge(RECORD_CACHE_ENTRY_COUNT), 0);
    }

    long budget = 3 * entryWeight;
    try (CachedClient cached = startCachedClient(storeName, budget, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      for (String k: sameWeightKeys) {
        assertValue(cached.get(k), valueOf(k));
      }
      waitForNonDeterministicAssertion(10, TimeUnit.SECONDS, () -> {
        long entries = cached.gauge(RECORD_CACHE_ENTRY_COUNT);
        long weight = cached.gauge(RECORD_CACHE_SIZE);
        assertTrue(entries >= 1 && entries <= 3, "Entries after eviction: " + entries);
        assertEquals(weight, entries * entryWeight);
        assertTrue(weight <= budget, "Weight " + weight + " exceeds budget " + budget);
      });
    }

    try (CachedClient uncached = startCachedClient(storeName, 0, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      uncached.assertNoCacheMetrics();
      assertValue(uncached.get(key), 10);
      assertValue(uncached.get(key), 10);
      assertEquals(uncached.transport.getCount(key), 2, "A client without a budget must not cache");
      uncached.assertNoCacheMetrics();
    }
  }

  @Test(timeOut = 2 * TIME_OUT)
  public void testHybridCacheEntryExpiresExactlyAtTtl() throws Exception {
    String hybridStore = createStore(true);
    String key = keyPrefix + 0;
    AtomicLong nanos = new AtomicLong();
    try (
        CachedClient cached =
            startCachedClient(hybridStore, CACHE_BUDGET_IN_BYTES, NO_REFRESH_INTERVAL_IN_SECONDS, nanos::get);
        AvroGenericStoreClient<String, GenericRecord> control = startUncachedClient(hybridStore)) {
      assertEquals(cached.metadata.getCurrentVersionType(), CurrentVersionType.HYBRID);
      assertValue(cached.get(key), 1);
      assertValue(cached.get(key), 1);
      assertEquals(cached.transport.getCount(key), 1);

      writeNearline(hybridStore, Collections.singletonMap(key, NEARLINE_VALUE_BASE));
      waitForValue(control, key, NEARLINE_VALUE_BASE);

      nanos.set(HYBRID_ENTRY_AGE_IN_NS - 1);
      assertValue(cached.get(key), 1);
      assertEquals(cached.transport.getCount(key), 1, "An entry younger than the TTL must be served from cache");
      nanos.set(HYBRID_ENTRY_AGE_IN_NS);
      assertValue(cached.get(key), NEARLINE_VALUE_BASE);
      assertEquals(cached.transport.getCount(key), 2, "An entry at the TTL must be refetched");

      writeNearline(hybridStore, Collections.singletonMap(key, null));
      waitForValue(control, key, null);

      nanos.set(2 * HYBRID_ENTRY_AGE_IN_NS - 1);
      assertValue(cached.get(key), NEARLINE_VALUE_BASE);
      assertEquals(cached.transport.getCount(key), 2);
      nanos.set(2 * HYBRID_ENTRY_AGE_IN_NS);
      assertNull(cached.get(key));
      assertEquals(cached.transport.getCount(key), 3);
      assertNull(cached.get(key));
      assertEquals(cached.transport.getCount(key), 4, "A missing key must not be cached");
    }
  }

  @Test(timeOut = 2 * TIME_OUT)
  public void testLateOldVersionResponseDoesNotRepopulateCacheAfterVersionSwap() throws Exception {
    String batchStore = createStore(false);
    List<String> warmKeys = keys(0, 5);
    String lateKey = keyPrefix + (KEY_COUNT - 1);
    try (CachedClient cached = startCachedClient(batchStore, CACHE_BUDGET_IN_BYTES, 1, Ticker.disabledTicker())) {
      assertEquals(cached.metadata.getCurrentVersionType(), CurrentVersionType.BATCH_ONLY);
      int oldVersion = cached.metadata.getCurrentStoreVersion();
      for (String key: warmKeys) {
        assertValue(cached.get(key), 1);
        assertValue(cached.get(key), 1);
        assertEquals(cached.transport.getCount(key), 1);
      }

      CompletableFuture<Void> release = new CompletableFuture<>();
      HeldResponse held = cached.transport.holdNextGet(lateKey, release);
      CompletableFuture<GenericRecord> lateRead = cached.client.get(lateKey);
      held.serverResponded.get(TIME_OUT, TimeUnit.MILLISECONDS);
      assertEquals(cached.transport.getCount(lateKey, oldVersion), 1);

      // Metadata publishes the new version before running version-switch listeners, and listeners run in
      // registration order. This one runs after the client's cache-clearing listener, so once it fires the
      // invalidation is done and the held response really arrives late.
      CompletableFuture<Integer> switchedTo = new CompletableFuture<>();
      cached.metadata.registerVersionSwitchListener((previous, next) -> switchedTo.complete(next));
      int newVersion = pushVersion(batchStore, 2);
      assertEquals((int) switchedTo.get(30, TimeUnit.SECONDS), newVersion);
      assertEquals(cached.metadata.getCurrentStoreVersion(), newVersion);
      release.complete(null);
      assertValue(lateRead.get(TIME_OUT, TimeUnit.MILLISECONDS), 1);

      assertValue(cached.get(lateKey), 2);
      assertEquals(cached.transport.getCount(lateKey, newVersion), 1, "The late fill must not be served");
      assertValue(cached.get(lateKey), 2);
      assertEquals(cached.transport.getCount(lateKey, newVersion), 1);
      for (String key: warmKeys) {
        assertValue(cached.get(key), 2);
        assertValue(cached.get(key), 2);
        assertEquals(cached.transport.getCount(key, newVersion), 1, "Expected one new-version fetch for " + key);
      }
    }
  }

  @Test(timeOut = TIME_OUT)
  public void testRetryWinnerFillsCacheWhileOriginalSingleGetIsHeld() throws Exception {
    String key = keyPrefix + 30;
    try (CachedClient cached = startRetryingCachedClient()) {
      CompletableFuture<Void> release = new CompletableFuture<>();
      HeldResponse held = cached.transport.holdNextGet(key, release);
      // The original is still held, so a value here must come from the retry.
      assertValue(cached.client.get(key).get(10, TimeUnit.SECONDS), 30);
      assertEquals(cached.transport.getCount(key), 2, "Expected the original request and one retry");
      assertEquals(cached.gauge(RECORD_CACHE_ENTRY_COUNT), 1);

      held.serverResponded.get(TIME_OUT, TimeUnit.MILLISECONDS);
      release.complete(null);
      held.response.get(TIME_OUT, TimeUnit.MILLISECONDS);
      // The held response only reaches the transport future; the losing original is decoded afterwards on the
      // deserialization executor. Wait for both responses to be handled before checking what the cache kept.
      cached.deserialization.awaitCompleted(2);
      assertEquals(cached.deserialization.submitted(), 2);
      assertValue(cached.get(key), 30);
      assertEquals(cached.transport.getCount(key), 2, "The retry's value must be served from cache");
      assertEquals(cached.gauge(RECORD_CACHE_ENTRY_COUNT), 1);
      cached.assertReadMetrics(RequestType.SINGLE_GET, 1);
    }
  }

  @Test(timeOut = TIME_OUT)
  public void testRetryWinnerFillsCacheWhileOriginalBatchGetIsHeld() throws Exception {
    Set<String> batchKeys = new HashSet<>(keys(40, 44));
    try (CachedClient cached = startRetryingCachedClient()) {
      CompletableFuture<Void> release = new CompletableFuture<>();
      HeldResponse held = cached.transport.holdNextPost(release);
      // The original route is still held, so its keys must come from the retry.
      assertBatchValues(cached.client.batchGet(batchKeys).get(10, TimeUnit.SECONDS), batchKeys);
      assertFalse(held.keys.isEmpty());
      for (String key: held.keys) {
        assertEquals(cached.transport.postCount(key), 2, "Expected the original request and one retry for " + key);
      }
      assertEquals(cached.gauge(RECORD_CACHE_ENTRY_COUNT), batchKeys.size());

      held.serverResponded.get(TIME_OUT, TimeUnit.MILLISECONDS);
      release.complete(null);
      held.response.get(TIME_OUT, TimeUnit.MILLISECONDS);
      int posts = cached.transport.postCount();
      assertBatchValues(cached.client.batchGet(batchKeys).get(TIME_OUT, TimeUnit.MILLISECONDS), batchKeys);
      assertEquals(cached.transport.postCount(), posts, "The retry's values must be served from cache");
      for (String key: batchKeys) {
        assertValue(cached.get(key), valueOf(key));
      }
      assertEquals(cached.transport.getCount(), 0);
      assertEquals(cached.gauge(RECORD_CACHE_ENTRY_COUNT), batchKeys.size());
      cached.assertReadMetrics(RequestType.MULTI_GET_STREAMING, batchKeys.size());
      cached.assertReadMetrics(RequestType.SINGLE_GET, batchKeys.size());
    }
  }

  @Test(timeOut = 5 * TIME_OUT)
  public void testHybridNearlineUpdatesAndDeletesReplaceCachedValuesAfterRefresh() throws Exception {
    String hybridStore = createStore(true);
    List<String> allKeys = keys(0, KEY_COUNT);
    Map<String, Integer> expected = new HashMap<>();
    allKeys.forEach(key -> expected.put(key, 1));
    Set<String> nearlineKeys = new HashSet<>();

    try (
        CachedClient cached = startCachedClient(
            retryFreeConfig(hybridStore, CACHE_BUDGET_IN_BYTES, HYBRID_REFRESH_INTERVAL_IN_SECONDS),
            Ticker.disabledTicker(),
            new RefreshTrackingExecutor());
        AvroGenericStoreClient<String, GenericRecord> control = startUncachedClient(hybridStore)) {
      MonotonicReader reader = new MonotonicReader(cached);
      assertEquals(cached.metadata.getCurrentVersionType(), CurrentVersionType.HYBRID);
      // The ticker is frozen, so only a metadata refresh can drop an entry. A refresh that starts inside the stale
      // window proves nothing, so that round is repeated with newer values.
      int round = 1;
      while (!servesStaleValuesUntilNextRefresh(cached, control, reader, expected, nearlineKeys, round)) {
        assertTrue(
            ++round <= MAX_STALENESS_ROUNDS,
            "A metadata refresh started inside every stale window; refreshes succeeded at (ms) "
                + cached.refreshes.succeededAtMs);
      }

      int newVersion = pushVersion(hybridStore, 2);
      for (String key: allKeys) {
        if (!nearlineKeys.contains(key)) {
          expected.put(key, 2);
        }
      }
      waitForValues(control, expected);
      waitForNonDeterministicAssertion(
          2 * HYBRID_REFRESH_INTERVAL_IN_SECONDS,
          TimeUnit.SECONDS,
          () -> assertEquals(cached.metadata.getCurrentStoreVersion(), newVersion));
      for (String key: allKeys) {
        assertValue(reader.read(key), expected.get(key));
        assertEquals(cached.transport.getCount(key, newVersion), 1, "Expected a new-version fetch for " + key);
      }
      // Checked outside the retry loops above, which would otherwise hide a regression.
      assertTrue(reader.regressions.isEmpty(), "Cached values went backwards: " + reader.regressions);
    }
  }

  /**
   * One staleness round between two metadata refreshes. Right after a refresh, warm every live key, then write new
   * nearline values and a delete. Once an uncached client sees them, the cached client must still serve the old
   * values without contacting a server. After exactly one more refresh it must serve the new values and must not
   * serve the deleted key from cache.
   *
   * @return false if a refresh started inside the stale window, so the round must be repeated.
   */
  private boolean servesStaleValuesUntilNextRefresh(
      CachedClient cached,
      AvroGenericStoreClient<String, GenericRecord> control,
      MonotonicReader reader,
      Map<String, Integer> expected,
      Set<String> nearlineKeys,
      int round) throws Exception {
    RefreshTrackingExecutor refreshes = cached.refreshes;
    refreshes.awaitSucceeded(refreshes.succeeded() + 1);
    int boundary = refreshes.started();
    int succeeded = refreshes.succeeded();
    Map<String, Integer> old = new HashMap<>(expected);
    List<String> liveKeys =
        old.keySet().stream().filter(key -> old.get(key) != null).sorted().collect(Collectors.toList());
    Map<String, Integer> writes = new HashMap<>();
    keys(0, 3).forEach(key -> writes.put(key, round * NEARLINE_VALUE_BASE + valueOf(key)));
    String deletedKey = keyPrefix + (2 + round);
    writes.put(deletedKey, null);

    boolean warmed = withinRefreshPeriod(refreshes, boundary, () -> {
      for (String key: liveKeys) {
        assertValue(reader.read(key), old.get(key));
        int fetches = cached.transport.getCount(key);
        assertValue(reader.read(key), old.get(key));
        assertEquals(cached.transport.getCount(key), fetches, "Expected a cache hit for " + key);
      }
    });
    if (!warmed) {
      return false;
    }
    writeNearline(cached.store, writes);
    nearlineKeys.addAll(writes.keySet());
    expected.putAll(writes);
    waitForValues(control, expected);
    boolean servedStale = withinRefreshPeriod(refreshes, boundary, () -> {
      int fetches = cached.transport.getCount();
      for (String key: liveKeys) {
        assertValue(reader.read(key), old.get(key));
      }
      assertEquals(cached.transport.getCount(), fetches, "Before the next refresh, reads must be served from cache");
    });
    if (!servedStale) {
      return false;
    }

    // A failed refresh keeps the cache, so only the next successful one has to clear it.
    refreshes.awaitSucceeded(succeeded + 1);
    for (String key: liveKeys) {
      int fetches = cached.transport.getCount(key);
      assertValue(reader.read(key), expected.get(key));
      assertEquals(cached.transport.getCount(key), fetches + 1, "The next refresh must clear " + key);
    }
    int deletedKeyFetches = cached.transport.getCount(deletedKey);
    for (int i = 0; i < 5; i++) {
      assertNull(reader.read(deletedKey));
    }
    assertEquals(cached.transport.getCount(deletedKey), deletedKeyFetches + 5, "A deleted key must not be cached");
    assertEquals(
        refreshes.succeeded(),
        succeeded + 1,
        "Expected these reads to follow exactly one more successful refresh");
    return true;
  }

  /**
   * Runs {@code check} and reports whether it ran entirely before the next metadata refresh started. A failure that
   * coincides with a refresh is expected (the refresh clears the cache); any other failure is rethrown.
   */
  private static boolean withinRefreshPeriod(RefreshTrackingExecutor refreshes, int boundary, ThrowingRunnable check)
      throws Exception {
    try {
      check.run();
    } catch (AssertionError e) {
      if (refreshes.started() == boundary) {
        throw e;
      }
    }
    return refreshes.started() == boundary;
  }

  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  /**
   * Reads through the cached client and records any value older than one already observed for the key. Values only
   * grow in the hybrid test (batch 1, nearline 1000 * round + i, batch 2 on untouched keys), and a delete is the
   * newest write.
   */
  private static final class MonotonicReader {
    private final CachedClient cached;
    private final Map<String, Integer> newestSeen = new HashMap<>();
    private final List<String> regressions = new CopyOnWriteArrayList<>();

    private MonotonicReader(CachedClient cached) {
      this.cached = cached;
    }

    private GenericRecord read(String key) throws Exception {
      GenericRecord value = cached.get(key);
      int order = value == null ? Integer.MAX_VALUE : (Integer) value.get(VALUE_FIELD_NAME);
      Integer previous = newestSeen.get(key);
      if (previous != null && order < previous) {
        regressions.add(key + ": " + previous + " -> " + order);
      } else {
        newestSeen.put(key, order);
      }
      return value;
    }
  }

  private String createStore(boolean hybrid) {
    String newStoreName = Utils.getUniqueString("fc-record-cache");
    UpdateStoreQueryParams params =
        new UpdateStoreQueryParams().setReplicationFactor(1).setStorageNodeReadQuotaEnabled(true);
    if (hybrid) {
      params.setHybridRewindSeconds(TimeUnit.HOURS.toSeconds(1)).setHybridOffsetLagThreshold(10);
    }
    veniceCluster.useControllerClient(controllerClient -> {
      assertCommand(controllerClient.createNewStore(newStoreName, "owner", KEY_SCHEMA_STR, VALUE_SCHEMA_STR));
      assertCommand(controllerClient.updateStore(newStoreName, params));
    });
    pushVersion(newStoreName, 1);
    return newStoreName;
  }

  /** Push {@code value} for every key and wait until the new version is current. */
  private int pushVersion(String store, int value) {
    return veniceCluster.createVersion(
        store,
        KEY_SCHEMA_STR,
        VALUE_SCHEMA_STR,
        IntStream.range(0, KEY_COUNT)
            .mapToObj(i -> (Map.Entry) new AbstractMap.SimpleEntry<>(keyPrefix + i, record(value))));
  }

  /** Write each key's value to the real-time topic; a null value deletes the key. */
  private void writeNearline(String store, Map<String, Integer> writes) {
    VeniceSystemProducer producer =
        IntegrationTestPushUtils.getSamzaProducer(veniceCluster, store, Version.PushType.STREAM);
    try {
      writes.forEach((key, value) -> {
        if (value == null) {
          IntegrationTestPushUtils.sendStreamingDeleteRecord(producer, store, key);
        } else {
          IntegrationTestPushUtils.sendStreamingRecord(producer, store, key, record(value));
        }
      });
    } finally {
      producer.stop();
    }
  }

  private CachedClient startCachedClient(String store, long budgetInBytes, long refreshIntervalInSeconds) {
    return startCachedClient(store, budgetInBytes, refreshIntervalInSeconds, Ticker.disabledTicker());
  }

  private CachedClient startCachedClient(
      String store,
      long budgetInBytes,
      long refreshIntervalInSeconds,
      Ticker ticker) {
    return startCachedClient(retryFreeConfig(store, budgetInBytes, refreshIntervalInSeconds), ticker, null);
  }

  /** Long-tail retry stays at its default (enabled) with a threshold only the held request reaches. */
  private CachedClient startRetryingCachedClient() {
    ClientConfig.ClientConfigBuilder builder =
        cachedClientConfig(storeName, CACHE_BUDGET_IN_BYTES, NO_REFRESH_INTERVAL_IN_SECONDS)
            .setLongTailRetryThresholdForSingleGetInMicroSeconds(RETRY_THRESHOLD_IN_MICROS)
            .setLongTailRetryThresholdForBatchGetInMicroSeconds(RETRY_THRESHOLD_IN_MICROS)
            .setDeserializationExecutor(new CountingExecutor());
    return startCachedClient(builder, Ticker.disabledTicker(), null);
  }

  /**
   * Builds the client the way {@link ClientFactory} does (load control and dual read are off by default), but with a
   * recording transport, the given ticker and, optionally, a refresh executor that counts metadata refreshes and the
   * successful ones that cleared the cache.
   */
  private CachedClient startCachedClient(
      ClientConfig.ClientConfigBuilder builder,
      Ticker ticker,
      RefreshTrackingExecutor refreshes) {
    if (refreshes != null) {
      builder.setMetadataRefreshExecutor(refreshes);
    }
    ClientConfig config = builder.build();
    D2TransportClient d2TransportClient =
        new D2TransportClient(VeniceRouterWrapper.CLUSTER_DISCOVERY_D2_SERVICE_NAME, d2Client);
    CompletableFuture<Void> cacheConfigured = new CompletableFuture<>();
    RequestBasedMetadata metadata = new RequestBasedMetadata(config, d2TransportClient) {
      /** Metadata runs this callback, which configures or clears the cache, only after a refresh succeeds. */
      @Override
      public void setRefreshCallback(Runnable callback) {
        super.setRefreshCallback(() -> {
          callback.run();
          cacheConfigured.complete(null);
          if (refreshes != null) {
            refreshes.onRefreshSucceeded();
          }
        });
      }
    };
    RecordingTransportClient transport =
        new RecordingTransportClient(new R2TransportClient(r2Client), config.getStoreName());
    DispatchingAvroGenericStoreClient<String, GenericRecord> dispatchingClient =
        new DispatchingAvroGenericStoreClient<>(metadata, config, transport, ticker);
    InternalAvroStoreClient<String, GenericRecord> innerClient = dispatchingClient;
    if (config.isLongTailRetryEnabledForSingleGet() || config.isLongTailRetryEnabledForBatchGet()
        || config.isLongTailRetryEnabledForCompute()) {
      innerClient = new RetriableAvroGenericStoreClient<>(
          dispatchingClient,
          config,
          metadata.getInstanceHealthMonitor().getTimeoutProcessor(),
          metadata::getMultiKeyLongTailRetryThresholds);
    }
    AvroGenericStoreClient<String, GenericRecord> client = new StatsAvroGenericStoreClient<>(innerClient, config);
    client.start();
    CachedClient cached = new CachedClient(
        config.getStoreName(),
        veniceCluster.getClusterName(),
        client,
        metadata,
        transport,
        (VeniceMetricsRepository) config.getMetricsRepository(),
        (CountingExecutor) config.getDeserializationExecutor(),
        refreshes);
    if (config.isCacheEnabled()) {
      // If the first fetch fails, the retry on the refresh executor releases start() before it runs the callback.
      try {
        waitForNonDeterministicAssertion(
            10,
            TimeUnit.SECONDS,
            () -> assertTrue(cacheConfigured.isDone(), "The cache was not configured by a successful refresh"));
      } catch (AssertionError e) {
        cached.close();
        throw e;
      }
    }
    return cached;
  }

  private ClientConfig.ClientConfigBuilder retryFreeConfig(
      String store,
      long budgetInBytes,
      long refreshIntervalInSeconds) {
    return cachedClientConfig(store, budgetInBytes, refreshIntervalInSeconds).setLongTailRetryEnabledForSingleGet(false)
        .setLongTailRetryEnabledForBatchGet(false);
  }

  private ClientConfig.ClientConfigBuilder cachedClientConfig(
      String store,
      long budgetInBytes,
      long refreshIntervalInSeconds) {
    ClientConfig.ClientConfigBuilder builder = clientConfigBuilder(
        store,
        refreshIntervalInSeconds,
        ClientTestUtils.createFastClientOtelMetricsRepository(InMemoryMetricReader.create()))
        // Generous, so a response the test holds is not timed out by the client.
        .setInstanceHealthMonitorConfig(
            InstanceHealthMonitorConfig.builder().setRoutingRequestDefaultTimeoutMS(2 * TIME_OUT).build());
    if (budgetInBytes > 0) {
      builder.setMaxCacheSizeInBytes(budgetInBytes);
    }
    return builder;
  }

  private AvroGenericStoreClient<String, GenericRecord> startUncachedClient(String store) {
    return ClientFactory.getAndStartGenericStoreClient(clientConfigBuilder(store, 1, new MetricsRepository()).build());
  }

  private ClientConfig.ClientConfigBuilder clientConfigBuilder(
      String store,
      long refreshIntervalInSeconds,
      MetricsRepository metricsRepository) {
    return new ClientConfig.ClientConfigBuilder<>().setStoreName(store)
        .setR2Client(r2Client)
        .setD2Client(d2Client)
        .setClusterDiscoveryD2Service(VeniceRouterWrapper.CLUSTER_DISCOVERY_D2_SERVICE_NAME)
        .setStoreMetadataFetchMode(SERVER_BASED_METADATA)
        .setMetadataRefreshIntervalInSeconds(refreshIntervalInSeconds)
        .setMetricsRepository(metricsRepository);
  }

  private static void waitForValue(AvroGenericStoreClient<String, GenericRecord> client, String key, Integer value) {
    waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, () -> assertValue(client.get(key).get(), value));
  }

  private static void waitForValues(
      AvroGenericStoreClient<String, GenericRecord> client,
      Map<String, Integer> expected) {
    waitForNonDeterministicAssertion(60, TimeUnit.SECONDS, () -> {
      for (Map.Entry<String, Integer> entry: expected.entrySet()) {
        assertValue(client.get(entry.getKey()).get(), entry.getValue());
      }
    });
  }

  private static void assertValue(GenericRecord value, Integer expected) {
    if (expected == null) {
      assertNull(value);
    } else {
      assertNotNull(value);
      assertEquals(value.get(VALUE_FIELD_NAME), expected);
    }
  }

  private static void assertBatchValues(Map<String, GenericRecord> values, Set<String> keys) {
    assertEquals(values.keySet(), keys);
    values.forEach((key, value) -> assertValue(value, valueOf(key)));
  }

  private static GenericRecord record(int value) {
    GenericRecord record = new GenericData.Record(VALUE_SCHEMA);
    record.put(VALUE_FIELD_NAME, value);
    return record;
  }

  /** Keys {@code key_<from>} to {@code key_<to - 1>}. */
  private static List<String> keys(int from, int to) {
    return IntStream.range(from, to).mapToObj(i -> keyPrefix + i).collect(Collectors.toList());
  }

  /** The shared store holds {@code key_i -> i}. */
  private static int valueOf(String key) {
    return Integer.parseInt(key.substring(keyPrefix.length()));
  }

  private static final class CachedClient implements AutoCloseable {
    private final String store;
    private final String clusterName;
    private final AvroGenericStoreClient<String, GenericRecord> client;
    private final RequestBasedMetadata metadata;
    private final RecordingTransportClient transport;
    private final VeniceMetricsRepository metricsRepository;
    private final InMemoryMetricReader metricReader;
    private final CountingExecutor deserialization;
    private final RefreshTrackingExecutor refreshes;

    private CachedClient(
        String store,
        String clusterName,
        AvroGenericStoreClient<String, GenericRecord> client,
        RequestBasedMetadata metadata,
        RecordingTransportClient transport,
        VeniceMetricsRepository metricsRepository,
        CountingExecutor deserialization,
        RefreshTrackingExecutor refreshes) {
      this.store = store;
      this.clusterName = clusterName;
      this.client = client;
      this.metadata = metadata;
      this.transport = transport;
      this.metricsRepository = metricsRepository;
      this.metricReader =
          (InMemoryMetricReader) metricsRepository.getVeniceMetricsConfig().getOtelAdditionalMetricsReader();
      this.deserialization = deserialization;
      this.refreshes = refreshes;
    }

    private GenericRecord get(String key) throws Exception {
      return client.get(key).get(TIME_OUT, TimeUnit.MILLISECONDS);
    }

    /** The value of a record cache gauge, which must be a single series tagged with this store and cluster. */
    private long gauge(FastClientMetricEntity entity) {
      List<PointData> points = points(metricReader.collectAllMetrics(), entity);
      assertEquals(points.size(), 1, "Expected exactly one series of " + entity + ": " + points);
      assertEquals(points.get(0).getAttributes(), attributes(null), entity.name());
      return ((LongPointData) points.get(0)).getValue();
    }

    /** Exact hit count, one latency sample per hit and no read failures for one request method. */
    private void assertReadMetrics(RequestType requestType, long hits) {
      Collection<MetricData> metricsData = metricReader.collectAllMetrics();
      assertEquals(sum(metricsData, RECORD_CACHE_HIT_COUNT, requestType), hits, requestType + " hits");
      assertEquals(sum(metricsData, RECORD_CACHE_HIT_CALL_TIME, requestType), hits, requestType + " hit latencies");
      assertEquals(sum(metricsData, RECORD_CACHE_READ_FAILURE_COUNT, requestType), 0, requestType + " failures");
    }

    private void assertNoCacheMetrics() {
      Collection<MetricData> metricsData = metricReader.collectAllMetrics();
      for (FastClientMetricEntity entity: new FastClientMetricEntity[] { RECORD_CACHE_HIT_COUNT,
          RECORD_CACHE_HIT_CALL_TIME, RECORD_CACHE_READ_FAILURE_COUNT, RECORD_CACHE_ENTRY_COUNT, RECORD_CACHE_SIZE }) {
        assertEquals(points(metricsData, entity), Collections.emptyList(), entity.name());
      }
    }

    /** Counter value or histogram sample count; every series must carry this store, cluster and method. */
    private long sum(Collection<MetricData> metricsData, FastClientMetricEntity entity, RequestType requestType) {
      long total = 0;
      for (PointData point: points(metricsData, entity)) {
        if (!point.getAttributes().equals(attributes(requestType))) {
          continue;
        }
        total += point instanceof LongPointData
            ? ((LongPointData) point).getValue()
            : ((ExponentialHistogramPointData) point).getCount();
      }
      return total;
    }

    private Attributes attributes(RequestType requestType) {
      return new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(store)
          .setClusterName(clusterName)
          .setRequestType(requestType)
          .build();
    }

    private static List<PointData> points(Collection<MetricData> metricsData, FastClientMetricEntity entity) {
      return ClientTestUtils.getFastClientMetricPoints(metricsData, entity.getMetricEntity());
    }

    @Override
    public void close() {
      try {
        client.close();
      } finally {
        try {
          // The metadata does not shut down an executor it was given.
          if (refreshes != null) {
            refreshes.shutdownNow();
          }
        } finally {
          metricsRepository.close();
        }
      }
    }
  }

  /** Runs tasks on the default deserialization executor and counts the ones that have finished. */
  private static final class CountingExecutor implements Executor {
    private final Executor delegate = AbstractAvroStoreClient.getDefaultDeserializationExecutor();
    private final Object lock = new Object();
    private int submitted;
    private int completed;

    @Override
    public void execute(Runnable task) {
      synchronized (lock) {
        submitted++;
      }
      delegate.execute(() -> {
        try {
          task.run();
        } finally {
          synchronized (lock) {
            completed++;
            lock.notifyAll();
          }
        }
      });
    }

    private int submitted() {
      synchronized (lock) {
        return submitted;
      }
    }

    private void awaitCompleted(int count) throws InterruptedException {
      long deadline = System.currentTimeMillis() + TIME_OUT;
      synchronized (lock) {
        while (completed < count) {
          long remainingMs = deadline - System.currentTimeMillis();
          assertTrue(remainingMs > 0, "Timed out waiting for task " + count + "; " + completed + " completed");
          lock.wait(remainingMs);
        }
      }
    }
  }

  /**
   * A single-thread metadata refresh executor that counts the periodic refreshes that start on it, and the refreshes
   * (including the first one, which runs inside {@code start()}) that succeed. Metadata skips the cache-clearing
   * callback when a refresh fails, so a refresh counts as succeeded only after that callback has run.
   */
  private static final class RefreshTrackingExecutor extends ScheduledThreadPoolExecutor {
    private final Object lock = new Object();
    private final List<Long> succeededAtMs = new CopyOnWriteArrayList<>();
    private int started;
    private int succeeded;

    private RefreshTrackingExecutor() {
      super(1);
    }

    @Override
    protected void beforeExecute(Thread thread, Runnable task) {
      super.beforeExecute(thread, task);
      synchronized (lock) {
        started++;
      }
    }

    private void onRefreshSucceeded() {
      succeededAtMs.add(System.currentTimeMillis());
      synchronized (lock) {
        succeeded++;
        lock.notifyAll();
      }
    }

    private int started() {
      synchronized (lock) {
        return started;
      }
    }

    private int succeeded() {
      synchronized (lock) {
        return succeeded;
      }
    }

    private void awaitSucceeded(int count) throws InterruptedException {
      long deadline = System.currentTimeMillis() + REFRESH_WAIT_MS;
      synchronized (lock) {
        while (succeeded < count) {
          long remainingMs = deadline - System.currentTimeMillis();
          assertTrue(remainingMs > 0, "Timed out waiting for refresh " + count + "; " + succeeded + " succeeded");
          lock.wait(remainingMs);
        }
      }
    }
  }

  /** A response the transport holds back from the client until the test releases it. */
  private static final class HeldResponse {
    private final boolean post;
    private final String pathSuffix;
    private final CompletableFuture<Void> release;
    /** Completed once the server has returned a value for the held request; fails if the request did not. */
    private final CompletableFuture<Void> serverResponded = new CompletableFuture<>();
    /** Completed once the held value has been handed back to the client; fails if the request did not succeed. */
    private final CompletableFuture<Void> response = new CompletableFuture<>();
    private volatile List<String> keys = Collections.emptyList();

    private HeldResponse(boolean post, String pathSuffix, CompletableFuture<Void> release) {
      this.post = post;
      this.pathSuffix = pathSuffix;
      this.release = release;
    }

    private boolean matches(boolean isPost, String requestPath) {
      return post == isPost && (pathSuffix == null || requestPath.endsWith(pathSuffix));
    }

    /**
     * The client still gets the original outcome; a failed request is not held. A failure or missing value fails both
     * signals, so a test cannot pass through an error retry while believing it held a successful original.
     */
    private CompletableFuture<TransportClientResponse> hold(CompletableFuture<TransportClientResponse> serverResponse) {
      serverResponse.whenComplete((value, throwable) -> complete(serverResponded, value, throwable));
      CompletableFuture<TransportClientResponse> held =
          serverResponse.thenCompose(value -> release.thenApply(ignored -> value));
      held.whenComplete((value, throwable) -> complete(response, value, throwable));
      return held;
    }

    private static void complete(CompletableFuture<Void> signal, TransportClientResponse value, Throwable throwable) {
      if (throwable != null) {
        signal.completeExceptionally(throwable);
      } else if (value == null) {
        signal.completeExceptionally(new IllegalStateException("The held request returned no value"));
      } else {
        signal.complete(null);
      }
    }
  }

  /**
   * Forwards to the real R2 transport while recording every single-get path and the keys of every batch post. It
   * can also hold back one response until the test releases it, after the server has replied.
   */
  private final class RecordingTransportClient extends InternalTransportClient {
    private final R2TransportClient delegate;
    private final String store;
    private final List<String> getPaths = new CopyOnWriteArrayList<>();
    private final List<String> postedKeys = new CopyOnWriteArrayList<>();
    private final AtomicLong postCount = new AtomicLong();
    private final AtomicReference<HeldResponse> nextHold = new AtomicReference<>();

    private RecordingTransportClient(R2TransportClient delegate, String store) {
      this.delegate = delegate;
      this.store = store;
    }

    /** Holds the response to the next single get of {@code key}; later requests pass through. */
    private HeldResponse holdNextGet(String key, CompletableFuture<Void> release) {
      HeldResponse held = new HeldResponse(false, pathSuffix(key), release);
      nextHold.set(held);
      return held;
    }

    /** Holds the response to the next batch post; later requests pass through. */
    private HeldResponse holdNextPost(CompletableFuture<Void> release) {
      HeldResponse held = new HeldResponse(true, null, release);
      nextHold.set(held);
      return held;
    }

    @Override
    public CompletableFuture<TransportClientResponse> get(String requestPath, Map<String, String> headers) {
      getPaths.add(requestPath);
      return holdIfRequested(false, requestPath, Collections.emptyList(), delegate.get(requestPath, headers));
    }

    @Override
    public CompletableFuture<TransportClientResponse> post(
        String requestPath,
        Map<String, String> headers,
        byte[] requestBody) {
      postCount.incrementAndGet();
      List<String> keys = new ArrayList<>();
      for (MultiGetRouterRequestKeyV1 key: MULTI_GET_KEY_DESERIALIZER.deserializeObjects(requestBody)) {
        byte[] keyBytes = new byte[key.keyBytes.remaining()];
        key.keyBytes.duplicate().get(keyBytes);
        keys.add(keySerializer.deserialize(null, keyBytes).toString());
      }
      postedKeys.addAll(keys);
      return holdIfRequested(true, requestPath, keys, delegate.post(requestPath, headers, requestBody));
    }

    private CompletableFuture<TransportClientResponse> holdIfRequested(
        boolean isPost,
        String requestPath,
        List<String> keys,
        CompletableFuture<TransportClientResponse> serverResponse) {
      HeldResponse held = nextHold.get();
      if (held == null || !held.matches(isPost, requestPath) || !nextHold.compareAndSet(held, null)) {
        return serverResponse;
      }
      held.keys = keys;
      return held.hold(serverResponse);
    }

    private int getCount() {
      return getPaths.size();
    }

    private int getCount(String key) {
      String suffix = pathSuffix(key);
      return (int) getPaths.stream().filter(path -> path.endsWith(suffix)).count();
    }

    private int getCount(String key, int version) {
      String suffix = pathSuffix(key);
      String versionSegment = "/" + Version.composeKafkaTopic(store, version) + "/";
      return (int) getPaths.stream().filter(path -> path.endsWith(suffix) && path.contains(versionSegment)).count();
    }

    private int postCount() {
      return (int) postCount.get();
    }

    private int postCount(String key) {
      return Collections.frequency(postedKeys, key);
    }

    private Set<String> postedKeys() {
      return new HashSet<>(postedKeys);
    }

    private String pathSuffix(String key) {
      byte[] keyBytes = keySerializer.serialize(null, key);
      return "/" + EncodingUtils.base64EncodeToString(keyBytes) + AbstractAvroStoreClient.B64_FORMAT;
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }
}
