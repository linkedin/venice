package com.linkedin.venice.fastclient;

import static com.linkedin.venice.fastclient.meta.StoreMetadataFetchMode.SERVER_BASED_METADATA;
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
import com.linkedin.venice.fastclient.transport.InternalTransportClient;
import com.linkedin.venice.fastclient.transport.R2TransportClient;
import com.linkedin.venice.fastclient.utils.AbstractClientEndToEndSetup;
import com.linkedin.venice.integration.utils.VeniceRouterWrapper;
import com.linkedin.venice.meta.CurrentVersionType;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.read.protocol.request.router.MultiGetRouterRequestKeyV1;
import com.linkedin.venice.samza.VeniceSystemProducer;
import com.linkedin.venice.serializer.RecordDeserializer;
import com.linkedin.venice.serializer.SerializerDeserializerFactory;
import com.linkedin.venice.utils.DataProviderUtils;
import com.linkedin.venice.utils.EncodingUtils;
import com.linkedin.venice.utils.IntegrationTestPushUtils;
import com.linkedin.venice.utils.Utils;
import java.io.IOException;
import java.util.AbstractMap;
import java.util.ArrayList;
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
 * End-to-end checks for the Fast Client record cache against a real cluster: hits and misses on the wire, byte-budget
 * wiring, hybrid nearline staleness bounded by metadata refreshes, version swaps and long-tail retries. The exact
 * admission, eviction and expiry boundaries are covered by the unit tests in {@code FastClientRecordCacheTest}.
 *
 * Each cached client is layered like {@link ClientFactory} builds it, except that a {@link RecordingTransportClient}
 * sits in front of the R2 transport (so tests can see which keys go to servers and hold one response) and a
 * controllable {@link Ticker} drives cache entry age. Long-tail retry is off unless a test needs it.
 */
public class FastClientRecordCacheIntegrationTest extends AbstractClientEndToEndSetup {
  private static final long CACHE_BUDGET_IN_BYTES = 1024 * 1024;
  /**
   * An entry weighs its key and value bytes plus a fixed allowance of a few hundred bytes, so this budget holds only
   * a few of the ten keys the eviction check reads.
   */
  private static final long SMALL_CACHE_BUDGET_IN_BYTES = 1024;
  private static final long HYBRID_ENTRY_AGE_IN_NS = TimeUnit.SECONDS.toNanos(120);
  /** Long enough that no periodic metadata refresh runs while a test executes. */
  private static final long NO_REFRESH_INTERVAL_IN_SECONDS = 3600;
  /** Long enough to fit a warm, write and stale-read round between two refreshes. */
  private static final long HYBRID_REFRESH_INTERVAL_IN_SECONDS = 20;
  private static final long REFRESH_WAIT_MS = TimeUnit.SECONDS.toMillis(2 * HYBRID_REFRESH_INTERVAL_IN_SECONDS);
  /** How often a check that a metadata refresh can invalidate is repeated before the test gives up. */
  private static final int MAX_REFRESH_FREE_ATTEMPTS = 3;
  /** Well above a local read's latency, so only the held request is retried. */
  private static final int RETRY_THRESHOLD_IN_MICROS = (int) TimeUnit.MILLISECONDS.toMicros(500);
  private static final int KEY_COUNT = 10;
  private static final int NEARLINE_VALUE_BASE = 1000;
  private static final RecordDeserializer<MultiGetRouterRequestKeyV1> MULTI_GET_KEY_DESERIALIZER =
      SerializerDeserializerFactory.getAvroSpecificDeserializer(MultiGetRouterRequestKeyV1.class);

  @Test(timeOut = TIME_OUT)
  public void testCacheServesHitsAndBatchGetFetchesOnlyMissesWithinByteBudget() throws Exception {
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

      // Exactly key_0..key_3 are cached, so a wider batchGet must request only the two new keys.
      Set<String> widerBatchKeys = new HashSet<>(keys(0, 6));
      int postedKeysBefore = cached.transport.postedKeyCount();
      assertBatchValues(cached.client.batchGet(widerBatchKeys).get(), widerBatchKeys);
      assertEquals(cached.transport.postedKeysSince(postedKeysBefore), keys(4, 6));
      assertEquals(cached.transport.getCount(), 2, "batchGet must not issue single gets");
    }

    // A zero budget leaves the cache off, so every read reaches a server.
    try (CachedClient uncached = startCachedClient(storeName, 0, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      String key = keyPrefix + 0;
      assertValue(uncached.get(key), 0);
      assertValue(uncached.get(key), 0);
      assertEquals(uncached.transport.getCount(key), 2, "A client with a zero budget must not cache");
      Set<String> batchKeys = new HashSet<>(keys(0, 4));
      assertBatchValues(uncached.client.batchGet(batchKeys).get(), batchKeys);
      assertBatchValues(uncached.client.batchGet(batchKeys).get(), batchKeys);
      assertEquals(uncached.transport.postedKeyCount(), 2 * batchKeys.size(), "Every batchGet must post every key");
    }

    // A small budget holds only a few entries, so after ten reads a batchGet finds some keys cached and posts the rest.
    try (CachedClient small =
        startCachedClient(storeName, SMALL_CACHE_BUDGET_IN_BYTES, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      List<String> evictionKeys = keys(10, 20);
      for (String key: evictionKeys) {
        assertValue(small.get(key), valueOf(key));
      }
      // A batchGet looks up every key before it requests the misses, so the keys it does not post are exactly the
      // ones in the cache. Caffeine evicts during asynchronous maintenance, so give it time to catch up.
      Set<String> allKeys = new HashSet<>(evictionKeys);
      waitForNonDeterministicAssertion(10, TimeUnit.SECONDS, () -> {
        int postedKeysBefore = small.transport.postedKeyCount();
        assertBatchValues(small.client.batchGet(allKeys).get(), allKeys);
        int cachedEntries = allKeys.size() - small.transport.postedKeysSince(postedKeysBefore).size();
        assertTrue(cachedEntries >= 1 && cachedEntries < allKeys.size(), "Entries served from cache: " + cachedEntries);
      });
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

  /** Runs once with single gets and once with batchGet; the original request is held and the retry must win. */
  @Test(timeOut = TIME_OUT, dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testRetryWinnerFillsCacheWhileOriginalIsHeld(boolean batchGet) throws Exception {
    String singleGetKey = keyPrefix + 30;
    Set<String> keys = batchGet ? new HashSet<>(keys(40, 44)) : Collections.singleton(singleGetKey);
    try (CachedClient cached = startRetryingCachedClient()) {
      CompletableFuture<Void> release = new CompletableFuture<>();
      HeldResponse held =
          batchGet ? cached.transport.holdNextPost(release) : cached.transport.holdNextGet(singleGetKey, release);
      // The original is still held, so the values of its keys must come from the retry.
      assertBatchValues(read(cached, batchGet, keys), keys);
      assertFalse(held.keys.isEmpty());
      for (String key: held.keys) {
        assertEquals(cached.transport.requestCount(key), 2, "Expected the original request and one retry for " + key);
      }
      int requestsWhileHeld = cached.transport.requestCount();
      assertBatchValues(read(cached, batchGet, keys), keys);
      assertEquals(
          cached.transport.requestCount(),
          requestsWhileHeld,
          "The retry must fill the cache while the original is held");

      held.serverResponded.get(TIME_OUT, TimeUnit.MILLISECONDS);
      release.complete(null);
      // A batch response is decoded inside the transport future's handlers, which have run once it is delivered. A
      // single get decodes on the deserialization executor, so also wait for its queued task before checking the cache.
      held.delivered.get(TIME_OUT, TimeUnit.MILLISECONDS);
      cached.deserialization.awaitIdle();
      assertEquals(
          cached.deserialization.submitted(),
          batchGet ? 0 : 2,
          "Only single gets decode on the deserialization executor, once for the retry and once for the original");
      assertBatchValues(read(cached, batchGet, keys), keys);
      for (String key: keys) {
        assertValue(cached.get(key), valueOf(key));
      }
      assertEquals(cached.transport.requestCount(), requestsWhileHeld, "The retry's values must be served from cache");
    }
  }

  @Test(timeOut = 5 * TIME_OUT)
  public void testHybridNearlineUpdatesAndDeletesReplaceCachedValuesAfterRefresh() throws Exception {
    String hybridStore = createStore(true);
    List<String> allKeys = keys(0, KEY_COUNT);
    Map<String, Integer> expected = new HashMap<>();
    allKeys.forEach(key -> expected.put(key, 1));
    Set<String> nearlineKeys = new HashSet<>();
    AtomicLong nanos = new AtomicLong();

    try (
        CachedClient cached = startCachedClient(
            retryFreeConfig(hybridStore, CACHE_BUDGET_IN_BYTES, HYBRID_REFRESH_INTERVAL_IN_SECONDS),
            nanos::get,
            new RefreshTrackingExecutor());
        AvroGenericStoreClient<String, GenericRecord> control = startUncachedClient(hybridStore)) {
      MonotonicReader reader = new MonotonicReader(cached);
      assertEquals(cached.metadata.getCurrentVersionType(), CurrentVersionType.HYBRID);
      // The ticker stays still here, so only a metadata refresh can drop an entry. A refresh that starts inside the
      // stale window proves nothing, so that round is repeated with newer values.
      int round = 1;
      while (!servesStaleValuesUntilNextRefresh(cached, control, reader, expected, nearlineKeys, round)) {
        assertTrue(
            ++round <= MAX_REFRESH_FREE_ATTEMPTS,
            "A metadata refresh started inside every stale window; refreshes succeeded at (ms) "
                + cached.refreshes.succeededAtMs);
      }

      // Between refreshes, a hybrid entry still ages out: once the ticker passes the entry age, the key is refetched.
      String agedKey = keyPrefix + 0;
      int attempt = 1;
      while (!expiresByAge(cached, reader, nanos, agedKey, expected.get(agedKey))) {
        assertTrue(++attempt <= MAX_REFRESH_FREE_ATTEMPTS, "A metadata refresh started inside every entry age check");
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
   * Warms {@code key}, moves the ticker past the hybrid entry age and expects the next read to reach a server.
   *
   * @return false if a metadata refresh started during the check, since that refresh could have dropped the entry.
   */
  private static boolean expiresByAge(
      CachedClient cached,
      MonotonicReader reader,
      AtomicLong nanos,
      String key,
      int value) throws Exception {
    RefreshTrackingExecutor refreshes = cached.refreshes;
    return withinRefreshPeriod(refreshes, refreshes.awaitIdleBoundary(), () -> {
      assertValue(reader.read(key), value);
      int fetches = cached.transport.getCount(key);
      assertValue(reader.read(key), value);
      assertEquals(cached.transport.getCount(key), fetches, "Expected a cache hit for " + key);
      nanos.addAndGet(HYBRID_ENTRY_AGE_IN_NS);
      assertValue(reader.read(key), value);
      assertEquals(cached.transport.getCount(key), fetches + 1, "An entry past the hybrid entry age must be refetched");
    });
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
    int boundary = refreshes.awaitIdleBoundary();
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
    // Created before start() so a failed start (discovery, first metadata fetch or the wait below) still closes the
    // client's executors and the refresh executor; start() itself only closes the cache.
    CachedClient cached = new CachedClient(
        config.getStoreName(),
        client,
        metadata,
        transport,
        (CountingExecutor) config.getDeserializationExecutor(),
        refreshes);
    try {
      client.start();
      if (config.isCacheEnabled()) {
        // If the first fetch fails, the retry on the refresh executor releases start() before it runs the callback.
        waitForNonDeterministicAssertion(
            10,
            TimeUnit.SECONDS,
            () -> assertTrue(cacheConfigured.isDone(), "The cache was not configured by a successful refresh"));
      }
    } catch (RuntimeException | Error e) {
      try {
        cached.close();
      } catch (RuntimeException | Error closeFailure) {
        e.addSuppressed(closeFailure);
      }
      throw e;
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
    return clientConfigBuilder(store, refreshIntervalInSeconds).setMaxCacheSizeInBytes(budgetInBytes)
        // Generous, so a response the test holds is not timed out by the client.
        .setInstanceHealthMonitorConfig(
            InstanceHealthMonitorConfig.builder().setRoutingRequestDefaultTimeoutMS(2 * TIME_OUT).build());
  }

  private AvroGenericStoreClient<String, GenericRecord> startUncachedClient(String store) {
    return ClientFactory.getAndStartGenericStoreClient(clientConfigBuilder(store, 1).build());
  }

  private ClientConfig.ClientConfigBuilder clientConfigBuilder(String store, long refreshIntervalInSeconds) {
    return new ClientConfig.ClientConfigBuilder<>().setStoreName(store)
        .setR2Client(r2Client)
        .setD2Client(d2Client)
        .setClusterDiscoveryD2Service(VeniceRouterWrapper.CLUSTER_DISCOVERY_D2_SERVICE_NAME)
        .setStoreMetadataFetchMode(SERVER_BASED_METADATA)
        .setMetadataRefreshIntervalInSeconds(refreshIntervalInSeconds);
  }

  /** Reads {@code keys} with one batchGet, or with one single get per key. */
  private static Map<String, GenericRecord> read(CachedClient cached, boolean batchGet, Set<String> keys)
      throws Exception {
    if (batchGet) {
      return cached.client.batchGet(keys).get(10, TimeUnit.SECONDS);
    }
    Map<String, GenericRecord> values = new HashMap<>();
    for (String key: keys) {
      values.put(key, cached.client.get(key).get(10, TimeUnit.SECONDS));
    }
    return values;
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
    private final AvroGenericStoreClient<String, GenericRecord> client;
    private final RequestBasedMetadata metadata;
    private final RecordingTransportClient transport;
    private final CountingExecutor deserialization;
    private final RefreshTrackingExecutor refreshes;

    private CachedClient(
        String store,
        AvroGenericStoreClient<String, GenericRecord> client,
        RequestBasedMetadata metadata,
        RecordingTransportClient transport,
        CountingExecutor deserialization,
        RefreshTrackingExecutor refreshes) {
      this.store = store;
      this.client = client;
      this.metadata = metadata;
      this.transport = transport;
      this.deserialization = deserialization;
      this.refreshes = refreshes;
    }

    private GenericRecord get(String key) throws Exception {
      return client.get(key).get(TIME_OUT, TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
      try {
        client.close();
      } finally {
        // The metadata does not shut down an executor it was given.
        if (refreshes != null) {
          refreshes.shutdownNow();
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

    /** Waits until every task submitted so far has finished. */
    private void awaitIdle() throws InterruptedException {
      long deadline = System.currentTimeMillis() + TIME_OUT;
      synchronized (lock) {
        while (completed < submitted) {
          long remainingMs = deadline - System.currentTimeMillis();
          assertTrue(remainingMs > 0, "Timed out waiting for " + submitted + " tasks; " + completed + " completed");
          lock.wait(remainingMs);
        }
      }
    }
  }

  /**
   * A single-thread metadata refresh executor that counts the periodic refreshes that start and finish on it, and the
   * refreshes
   * (including the first one, which runs inside {@code start()}) that succeed. Metadata skips the cache-clearing
   * callback when a refresh fails, so a refresh counts as succeeded only after that callback has run.
   */
  private static final class RefreshTrackingExecutor extends ScheduledThreadPoolExecutor {
    private final Object lock = new Object();
    private final List<Long> succeededAtMs = new CopyOnWriteArrayList<>();
    private int started;
    private int finished;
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

    @Override
    protected void afterExecute(Runnable task, Throwable throwable) {
      super.afterExecute(task, throwable);
      synchronized (lock) {
        finished++;
        lock.notifyAll();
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

    /**
     * Waits until no refresh is running and returns the number started. A refresh that has started can still clear
     * the cache, so a check may use the count as its boundary only once every started refresh has finished.
     */
    private int awaitIdleBoundary() throws InterruptedException {
      long deadline = System.currentTimeMillis() + REFRESH_WAIT_MS;
      synchronized (lock) {
        while (finished < started) {
          long remainingMs = deadline - System.currentTimeMillis();
          assertTrue(remainingMs > 0, "Timed out waiting for refresh " + started + " to finish");
          lock.wait(remainingMs);
        }
        return started;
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

  /**
   * A response the transport holds back from the client until the test releases it. Only a request sent from the
   * thread that set up the hold can take it: client dispatch is synchronous, so that is the caller's original request,
   * while a long-tail retry is sent from the retry scheduler and always passes through.
   */
  private static final class HeldResponse {
    private final boolean post;
    private final String pathSuffix;
    private final CompletableFuture<Void> release;
    private final Thread owner = Thread.currentThread();
    /** Completed once the server has returned a value for the held request; fails if the request did not. */
    private final CompletableFuture<Void> serverResponded = new CompletableFuture<>();
    /**
     * Completed after the held value has been handed to the client and the client's non-async handlers on the
     * transport future have returned; fails if the request did not succeed.
     */
    private final CompletableFuture<Void> delivered = new CompletableFuture<>();
    private volatile List<String> keys = Collections.emptyList();

    private HeldResponse(boolean post, String pathSuffix, CompletableFuture<Void> release) {
      this.post = post;
      this.pathSuffix = pathSuffix;
      this.release = release;
    }

    private boolean matches(boolean isPost, String requestPath) {
      return Thread.currentThread() == owner && post == isPost
          && (pathSuffix == null || requestPath.endsWith(pathSuffix));
    }

    /**
     * The client still gets the original outcome; a failed request is not held. A failure or missing value fails both
     * signals, so a test cannot pass through an error retry while believing it held a successful original.
     */
    private CompletableFuture<TransportClientResponse> hold(CompletableFuture<TransportClientResponse> serverResponse) {
      CompletableFuture<TransportClientResponse> toClient = new CompletableFuture<>();
      serverResponse.whenComplete((value, throwable) -> {
        complete(serverResponded, value, throwable);
        CompletableFuture<Void> handOver = throwable == null ? release : CompletableFuture.completedFuture(null);
        handOver.thenRun(() -> {
          if (throwable != null) {
            toClient.completeExceptionally(throwable);
          } else {
            toClient.complete(value);
          }
          // Nothing else completes toClient, so its non-async dependents have run on this thread by now.
          complete(delivered, value, throwable);
        });
      });
      return toClient;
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

    /** Holds the response to the next single get of {@code key} sent from this thread; others pass through. */
    private HeldResponse holdNextGet(String key, CompletableFuture<Void> release) {
      HeldResponse held = new HeldResponse(false, pathSuffix(key), release);
      held.keys = Collections.singletonList(key);
      nextHold.set(held);
      return held;
    }

    /** Holds the response to the next batch post sent from this thread; others pass through. */
    private HeldResponse holdNextPost(CompletableFuture<Void> release) {
      HeldResponse held = new HeldResponse(true, null, release);
      nextHold.set(held);
      return held;
    }

    @Override
    public CompletableFuture<TransportClientResponse> get(String requestPath, Map<String, String> headers) {
      getPaths.add(requestPath);
      HeldResponse held = claimHold(false, requestPath);
      CompletableFuture<TransportClientResponse> serverResponse = delegate.get(requestPath, headers);
      return held == null ? serverResponse : held.hold(serverResponse);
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
      HeldResponse held = claimHold(true, requestPath);
      if (held != null) {
        held.keys = keys;
      }
      CompletableFuture<TransportClientResponse> serverResponse = delegate.post(requestPath, headers, requestBody);
      return held == null ? serverResponse : held.hold(serverResponse);
    }

    /** Claims the pending hold before the request is sent, so the claim does not depend on when the send returns. */
    private HeldResponse claimHold(boolean isPost, String requestPath) {
      HeldResponse held = nextHold.get();
      return held != null && held.matches(isPost, requestPath) && nextHold.compareAndSet(held, null) ? held : null;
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

    /** Requests that carried {@code key}: single gets plus batch posts. */
    private int requestCount(String key) {
      return getCount(key) + Collections.frequency(postedKeys, key);
    }

    private int requestCount() {
      return getCount() + postCount();
    }

    private Set<String> postedKeys() {
      return new HashSet<>(postedKeys);
    }

    /** Number of keys posted so far, counting a key once per post that carried it. */
    private int postedKeyCount() {
      return postedKeys.size();
    }

    /** Keys posted after the first {@code from} posted keys, sorted and with one entry per post that carried them. */
    private List<String> postedKeysSince(int from) {
      List<String> keys = new ArrayList<>(postedKeys.subList(from, postedKeys.size()));
      Collections.sort(keys);
      return keys;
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
