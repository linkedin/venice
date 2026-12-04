package com.linkedin.venice.fastclient;

import static com.linkedin.venice.fastclient.meta.StoreMetadataFetchMode.SERVER_BASED_METADATA;
import static com.linkedin.venice.utils.TestUtils.assertCommand;
import static com.linkedin.venice.utils.TestUtils.waitForNonDeterministicAssertion;
import static org.testng.Assert.assertEquals;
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
import com.linkedin.venice.utils.EncodingUtils;
import com.linkedin.venice.utils.IntegrationTestPushUtils;
import com.linkedin.venice.utils.Utils;
import io.tehuti.Metric;
import io.tehuti.metrics.MetricsRepository;
import java.io.IOException;
import java.util.AbstractMap;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.testng.annotations.Test;


/**
 * End-to-end checks for the Fast Client record cache against a real cluster: hit/miss attribution on the wire,
 * byte-budget admission and eviction, hybrid entry age, nearline staleness and version swaps.
 *
 * Each cached client is assembled from the same parts {@link ClientFactory} uses, except that a
 * {@link RecordingTransportClient} sits in front of the R2 transport (so tests can see which keys go to servers and
 * hold one response) and a controllable {@link Ticker} drives cache entry age.
 */
public class FastClientRecordCacheIntegrationTest extends AbstractClientEndToEndSetup {
  private static final long CACHE_BUDGET_IN_BYTES = 1024 * 1024;
  private static final long HYBRID_ENTRY_AGE_IN_NS = TimeUnit.SECONDS.toNanos(120);
  /** Long enough that no periodic metadata refresh runs while a test executes. */
  private static final long NO_REFRESH_INTERVAL_IN_SECONDS = 3600;
  private static final int KEY_COUNT = 10;
  private static final int NEARLINE_VALUE_BASE = 1000;
  private static final String WEIGHT_GAUGE = "cache_estimated_weight_in_bytes";
  private static final String ENTRY_COUNT_GAUGE = "cache_estimated_entry_count";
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
      waitForNonDeterministicAssertion(10, TimeUnit.SECONDS, () -> assertEquals(cached.gauge(ENTRY_COUNT_GAUGE), 1.0));
      entryWeight = cached.gauge(WEIGHT_GAUGE).longValue();
      assertTrue(entryWeight > 0);
    }

    try (CachedClient cached = startCachedClient(storeName, entryWeight, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      assertValue(cached.get(key), 10);
      assertValue(cached.get(key), 10);
      assertEquals(cached.transport.getCount(key), 1, "An entry exactly at the budget must be served from cache");
      assertEquals(cached.gauge(WEIGHT_GAUGE).longValue(), entryWeight);
    }

    try (CachedClient cached = startCachedClient(storeName, entryWeight - 1, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      assertValue(cached.get(key), 10);
      assertValue(cached.get(key), 10);
      assertEquals(cached.transport.getCount(key), 2, "An entry over the budget must not be cached");
      assertEquals(cached.gauge(ENTRY_COUNT_GAUGE), 0.0);
    }

    long budget = 3 * entryWeight;
    try (CachedClient cached = startCachedClient(storeName, budget, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      for (String k: sameWeightKeys) {
        assertValue(cached.get(k), valueOf(k));
      }
      waitForNonDeterministicAssertion(10, TimeUnit.SECONDS, () -> {
        long entries = cached.gauge(ENTRY_COUNT_GAUGE).longValue();
        long weight = cached.gauge(WEIGHT_GAUGE).longValue();
        assertTrue(entries >= 1 && entries <= 3, "Entries after eviction: " + entries);
        assertEquals(weight, entries * entryWeight);
        assertTrue(weight <= budget, "Weight " + weight + " exceeds budget " + budget);
      });
    }

    try (CachedClient uncached = startCachedClient(storeName, 0, NO_REFRESH_INTERVAL_IN_SECONDS)) {
      assertNull(uncached.metricsRepository.getMetric(gaugeName(storeName, WEIGHT_GAUGE)));
      assertValue(uncached.get(key), 10);
      assertValue(uncached.get(key), 10);
      assertEquals(uncached.transport.getCount(key), 2, "A client without a budget must not cache");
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
      CompletableFuture<Void> serverResponded = cached.transport.holdNextGet(lateKey, release);
      CompletableFuture<GenericRecord> lateRead = cached.client.get(lateKey);
      serverResponded.get(TIME_OUT, TimeUnit.MILLISECONDS);
      assertEquals(cached.transport.getCount(lateKey, oldVersion), 1);

      int newVersion = pushVersion(batchStore, 2);
      waitForNonDeterministicAssertion(
          30,
          TimeUnit.SECONDS,
          () -> assertEquals(cached.metadata.getCurrentStoreVersion(), newVersion));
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

  @Test(timeOut = 3 * TIME_OUT)
  public void testHybridNearlineUpdatesAndDeletesReplaceCachedValuesAfterRefresh() throws Exception {
    String hybridStore = createStore(true);
    List<String> allKeys = keys(0, KEY_COUNT);
    List<String> updatedKeys = keys(0, 3);
    String deletedKey = keyPrefix + 3;
    Map<String, Integer> expected = new HashMap<>();
    allKeys.forEach(key -> expected.put(key, 1));

    try (CachedClient cached = startCachedClient(hybridStore, CACHE_BUDGET_IN_BYTES, 1, Ticker.disabledTicker());
        AvroGenericStoreClient<String, GenericRecord> control = startUncachedClient(hybridStore)) {
      MonotonicReader reader = new MonotonicReader(cached);
      assertEquals(cached.metadata.getCurrentVersionType(), CurrentVersionType.HYBRID);
      // Each refresh clears a hybrid cache, so retry until two reads land between the same pair of refreshes.
      for (String key: keys(0, 4)) {
        waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, () -> {
          assertValue(reader.read(key), 1);
          int fetches = cached.transport.getCount(key);
          assertValue(reader.read(key), 1);
          assertEquals(cached.transport.getCount(key), fetches, "Expected a cache hit for " + key);
        });
      }

      Map<String, Integer> nearlineWrites = new HashMap<>();
      updatedKeys.forEach(key -> nearlineWrites.put(key, NEARLINE_VALUE_BASE + valueOf(key)));
      nearlineWrites.put(deletedKey, null);
      writeNearline(hybridStore, nearlineWrites);
      expected.putAll(nearlineWrites);
      waitForValues(control, expected);

      // Staleness is bounded by the next metadata refresh (1s here); the ticker is frozen, so age never expires.
      waitForNonDeterministicAssertion(10, TimeUnit.SECONDS, () -> {
        for (String key: allKeys) {
          assertValue(reader.read(key), expected.get(key));
        }
      });
      int deletedKeyFetches = cached.transport.getCount(deletedKey);
      for (int i = 0; i < 5; i++) {
        assertNull(reader.read(deletedKey));
      }
      assertEquals(cached.transport.getCount(deletedKey), deletedKeyFetches + 5, "A deleted key must not be cached");

      int newVersion = pushVersion(hybridStore, 2);
      for (String key: allKeys) {
        if (!nearlineWrites.containsKey(key)) {
          expected.put(key, 2);
        }
      }
      waitForValues(control, expected);
      waitForNonDeterministicAssertion(
          30,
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
   * Reads through the cached client and records any value older than one already observed for the key. Values only
   * grow in the hybrid test (batch 1, nearline 1000+, batch 2 on untouched keys), and a delete is the newest write.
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
    MetricsRepository metricsRepository = new MetricsRepository();
    ClientConfig.ClientConfigBuilder builder = clientConfigBuilder(store, refreshIntervalInSeconds, metricsRepository)
        // Generous, so a response the test holds is not timed out by the client.
        .setInstanceHealthMonitorConfig(
            InstanceHealthMonitorConfig.builder().setRoutingRequestDefaultTimeoutMS(2 * TIME_OUT).build());
    if (budgetInBytes > 0) {
      builder.setMaxCacheSizeInBytes(budgetInBytes);
    }
    ClientConfig config = builder.build();
    RequestBasedMetadata metadata = new RequestBasedMetadata(
        config,
        new D2TransportClient(VeniceRouterWrapper.CLUSTER_DISCOVERY_D2_SERVICE_NAME, d2Client));
    RecordingTransportClient transport = new RecordingTransportClient(new R2TransportClient(r2Client), store);
    AvroGenericStoreClient<String, GenericRecord> client = new StatsAvroGenericStoreClient<>(
        new DispatchingAvroGenericStoreClient<String, GenericRecord>(metadata, config, transport, ticker),
        config);
    client.start();
    return new CachedClient(store, client, metadata, transport, metricsRepository);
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

  private static String gaugeName(String store, String gauge) {
    return "." + store + "--" + gauge + ".Gauge";
  }

  private static final class CachedClient implements AutoCloseable {
    private final String store;
    private final AvroGenericStoreClient<String, GenericRecord> client;
    private final RequestBasedMetadata metadata;
    private final RecordingTransportClient transport;
    private final MetricsRepository metricsRepository;

    private CachedClient(
        String store,
        AvroGenericStoreClient<String, GenericRecord> client,
        RequestBasedMetadata metadata,
        RecordingTransportClient transport,
        MetricsRepository metricsRepository) {
      this.store = store;
      this.client = client;
      this.metadata = metadata;
      this.transport = transport;
      this.metricsRepository = metricsRepository;
    }

    private GenericRecord get(String key) throws Exception {
      return client.get(key).get(TIME_OUT, TimeUnit.MILLISECONDS);
    }

    private Double gauge(String gauge) {
      Metric metric = metricsRepository.getMetric(gaugeName(store, gauge));
      assertNotNull(metric, "Missing gauge " + gauge);
      return metric.value();
    }

    @Override
    public void close() {
      client.close();
    }
  }

  /**
   * Forwards to the real R2 transport while recording every single-get path and the keys of every batch post. It
   * can also hold back one single-get response until the test releases it, after the server has replied.
   */
  private final class RecordingTransportClient extends InternalTransportClient {
    private final R2TransportClient delegate;
    private final String store;
    private final List<String> getPaths = new CopyOnWriteArrayList<>();
    private final List<String> postedKeys = new CopyOnWriteArrayList<>();
    private final AtomicLong postCount = new AtomicLong();
    private volatile String heldPathSuffix;
    private volatile CompletableFuture<Void> release;
    private volatile CompletableFuture<Void> serverResponded;

    private RecordingTransportClient(R2TransportClient delegate, String store) {
      this.delegate = delegate;
      this.store = store;
    }

    /** @return a future completed once the server has answered the held request. */
    private CompletableFuture<Void> holdNextGet(String key, CompletableFuture<Void> releaseSignal) {
      serverResponded = new CompletableFuture<>();
      release = releaseSignal;
      heldPathSuffix = pathSuffix(key);
      return serverResponded;
    }

    @Override
    public CompletableFuture<TransportClientResponse> get(String requestPath, Map<String, String> headers) {
      getPaths.add(requestPath);
      CompletableFuture<TransportClientResponse> response = delegate.get(requestPath, headers);
      String suffix = heldPathSuffix;
      if (suffix == null || !requestPath.endsWith(suffix)) {
        return response;
      }
      heldPathSuffix = null;
      CompletableFuture<Void> responded = serverResponded;
      CompletableFuture<Void> releaseSignal = release;
      return response.whenComplete((ignored, throwable) -> responded.complete(null))
          .thenCompose(value -> releaseSignal.thenApply(ignored -> value));
    }

    @Override
    public CompletableFuture<TransportClientResponse> post(
        String requestPath,
        Map<String, String> headers,
        byte[] requestBody) {
      postCount.incrementAndGet();
      for (MultiGetRouterRequestKeyV1 key: MULTI_GET_KEY_DESERIALIZER.deserializeObjects(requestBody)) {
        byte[] keyBytes = new byte[key.keyBytes.remaining()];
        key.keyBytes.duplicate().get(keyBytes);
        postedKeys.add(keySerializer.deserialize(null, keyBytes).toString());
      }
      return delegate.post(requestPath, headers, requestBody);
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
