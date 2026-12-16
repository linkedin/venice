package com.linkedin.davinci.stats;

import static com.linkedin.venice.stats.VeniceMetricsConfig.VENICE_META_STORE_METRICS_ENABLED;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;

import com.linkedin.davinci.config.VeniceServerConfig;
import com.linkedin.davinci.kafka.consumer.StoreIngestionTask;
import com.linkedin.davinci.store.StorageEngine;
import com.linkedin.davinci.store.StorageEngineStats;
import com.linkedin.davinci.store.rocksdb.RocksDBStorageEngineStats;
import com.linkedin.venice.meta.ReadOnlyStoreRepository;
import com.linkedin.venice.stats.LongAdderRateGauge;
import com.linkedin.venice.stats.VeniceMetricsConfig;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.tehuti.MockTehutiReporter;
import com.linkedin.venice.utils.InMemoryLogAppender;
import com.linkedin.venice.utils.TestMockTime;
import com.linkedin.venice.utils.Time;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.metrics.MetricsRepositoryUtils;
import io.tehuti.TehutiException;
import io.tehuti.metrics.MetricsRepository;
import it.unimi.dsi.fastutil.ints.Int2ObjectMaps;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.testng.annotations.AfterTest;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.Test;


public class AggHostLevelIngestionStatsTest {
  private AggHostLevelIngestionStats aggStats;
  private HostLevelIngestionStats fooStats;
  private HostLevelIngestionStats barStats;
  private Map<String, StoreIngestionTask> sitMap;
  private StoreIngestionTask fooSIT;
  private StoreIngestionTask barSIT;
  private StorageEngine fooSE;
  private StorageEngine barSE;
  private StorageEngineStats fooSET;
  private StorageEngineStats barSET;
  private MetricsRepository metricsRepository;
  private MockTehutiReporter reporter;

  private static final String STORE_FOO = Utils.getUniqueString("store_foo");
  private static final String STORE_BAR = Utils.getUniqueString("store_bar");
  private static final long STORE_FOO_DISK_USAGE = 10;
  private static final long STORE_BAR_DISK_USAGE = 15;
  private static final long STORE_FOO_RMD_DISK_USAGE = 1;
  private static final long STORE_BAR_RMD_DISK_USAGE = 2;

  @BeforeTest
  public void setUp() {
    TestMockTime time = new TestMockTime();
    /*
     * Use the factory's `(Time)` overload so the repository gets its own dedicated
     * AsyncGaugeExecutor. A plain `new MetricsRepository(time)` shares Tehuti's static
     * default executor; calling `metricsRepository.close()` in @AfterTest would then
     * shut that singleton down for every other test in the JVM, breaking AsyncGauge
     * measurements (returning 0) for any subsequent test that depends on it.
     */
    metricsRepository = MetricsRepositoryUtils.createSingleThreadedMetricsRepository(time);
    this.reporter = new MockTehutiReporter();
    metricsRepository.addReporter(reporter);
    VeniceServerConfig mockVeniceServerConfig = mock(VeniceServerConfig.class);
    doReturn(Int2ObjectMaps.emptyMap()).when(mockVeniceServerConfig).getKafkaClusterIdToAliasMap();
    fooSIT = mock(StoreIngestionTask.class);
    barSIT = mock(StoreIngestionTask.class);
    fooSE = mock(StorageEngine.class);
    barSE = mock(StorageEngine.class);
    fooSET = mock(StorageEngineStats.class);
    barSET = mock(StorageEngineStats.class);
    doReturn(fooSE).when(fooSIT).getStorageEngine();
    doReturn(barSE).when(barSIT).getStorageEngine();
    doReturn(fooSET).when(fooSE).getStats();
    doReturn(barSET).when(barSE).getStats();
    doReturn(STORE_FOO_DISK_USAGE).when(fooSET).getStoreSizeInBytes();
    doReturn(STORE_FOO_DISK_USAGE).when(fooSET).getCachedStoreSizeInBytes();
    doReturn(STORE_BAR_DISK_USAGE).when(barSET).getStoreSizeInBytes();
    doReturn(STORE_BAR_DISK_USAGE).when(barSET).getCachedStoreSizeInBytes();
    doReturn(STORE_FOO_RMD_DISK_USAGE).when(fooSET).getRMDSizeInBytes();
    doReturn(STORE_FOO_RMD_DISK_USAGE).when(fooSET).getCachedRMDSizeInBytes();
    doReturn(STORE_BAR_RMD_DISK_USAGE).when(barSET).getRMDSizeInBytes();
    doReturn(STORE_BAR_RMD_DISK_USAGE).when(barSET).getCachedRMDSizeInBytes();
    sitMap = new HashMap<>();
    sitMap.put(STORE_FOO, fooSIT);
    sitMap.put(STORE_BAR, barSIT);

    aggStats = new AggHostLevelIngestionStats(
        metricsRepository,
        mockVeniceServerConfig,
        sitMap,
        mock(ReadOnlyStoreRepository.class),
        true,
        time);
    fooStats = aggStats.getStoreStats(STORE_FOO);
    barStats = aggStats.getStoreStats(STORE_BAR);

    fooStats.recordStorageQuotaUsed(0.6);
    fooStats.recordStorageQuotaUsed(1);
    fooStats.recordTotalBytesReadFromKafkaAsUncompressedSize(100);
    barStats.recordTotalBytesReadFromKafkaAsUncompressedSize(200);
    fooStats.recordTotalRecordsConsumed();
    barStats.recordTotalRecordsConsumed();
    fooStats.recordTotalBytesConsumed(10);
    fooStats.recordTotalBytesConsumed(30);
    time.addMilliseconds(LongAdderRateGauge.RATE_GAUGE_CACHE_DURATION_IN_SECONDS * Time.MS_PER_SECOND);
  }

  @AfterTest
  public void cleanUp() {
    if (metricsRepository != null) {
      metricsRepository.close();
    }
  }

  @Test
  public void testHostDiskTotalsReadCacheAfterMetaStoreRefresh() throws IOException {
    VeniceMetricsConfig config = new VeniceMetricsConfig.Builder().setServiceName("venice-server")
        .setTehutiMetricConfig(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig())
        .extractAndSetServerRouterConfigs(Map.of(VENICE_META_STORE_METRICS_ENABLED, "false"))
        .build();
    VeniceServerConfig serverConfig = mock(VeniceServerConfig.class);
    doReturn(Int2ObjectMaps.emptyMap()).when(serverConfig).getKafkaClusterIdToAliasMap();
    String metaStore = "venice_system_store_meta_store_example";
    Path storeFile = Files.createTempFile("meta-store-disk-usage", ".db");
    StorageEngineStats metaEngineStats = spy(new RocksDBStorageEngineStats(storeFile.toString(), () -> 20L, () -> 0L));
    StorageEngineStats regularEngineStats = mock(StorageEngineStats.class);
    doReturn(30L).when(regularEngineStats).getCachedStoreSizeInBytes();
    doReturn(4L).when(regularEngineStats).getCachedRMDSizeInBytes();
    String unavailableStore = Utils.getUniqueString("venice_system_store_meta_store_unavailable");
    StorageEngineStats unavailableEngineStats = mock(StorageEngineStats.class);
    doThrow(new IllegalStateException("Store size unavailable")).when(unavailableEngineStats).getStoreSizeInBytes();
    Map<String, StoreIngestionTask> tasks = new LinkedHashMap<>();
    List<String> unavailableTopics = List.of(unavailableStore + "_v1", unavailableStore + "_v2");
    for (String topic: unavailableTopics) {
      tasks.put(topic, taskWithStats(unavailableStore, unavailableEngineStats));
    }
    tasks.put(metaStore, taskWithStats(metaStore, metaEngineStats));
    tasks.put("regular", taskWithStats("regular", regularEngineStats));
    Logger logger = (Logger) LogManager.getLogger(AggHostLevelIngestionStats.class);
    InMemoryLogAppender appender = new InMemoryLogAppender.Builder().build();
    appender.start();
    logger.addAppender(appender);
    try (VeniceMetricsRepository repo = new VeniceMetricsRepository(config)) {
      Files.write(storeFile, new byte[100]);
      AggHostLevelIngestionStats stats = new AggHostLevelIngestionStats(
          repo,
          serverConfig,
          tasks,
          mock(ReadOnlyStoreRepository.class),
          true,
          new TestMockTime());
      stats.getStoreStats(metaStore);
      assertNull(repo.getMetric("." + metaStore + "--disk_usage_in_bytes.Gauge"));
      assertNull(repo.getMetric("." + metaStore + "--rmd_disk_usage_in_bytes.Gauge"));
      stats.refreshSuppressedStoreDiskUsage();
      stats.refreshSuppressedStoreDiskUsage();
      for (String topic: unavailableTopics) {
        assertEquals(
            appender.getLogs().stream().filter(log -> log.equals("Could not refresh disk usage for " + topic)).count(),
            1L);
      }
      assertEquals(repo.getMetric(".total--disk_usage_in_bytes.Gauge").value(), 130d);
      assertEquals(repo.getMetric(".total--rmd_disk_usage_in_bytes.Gauge").value(), 24d);
      verify(unavailableEngineStats, times(4)).getStoreSizeInBytes();
      verify(metaEngineStats, times(2)).getStoreSizeInBytes();
      verify(metaEngineStats, times(2)).getRMDSizeInBytes();
      verify(regularEngineStats, never()).getStoreSizeInBytes();
      verify(regularEngineStats, never()).getRMDSizeInBytes();
    } finally {
      logger.removeAppender(appender);
      appender.stop();
      Files.delete(storeFile);
    }
  }

  private static StoreIngestionTask taskWithStats(String name, StorageEngineStats stats) {
    StorageEngine engine = mock(StorageEngine.class);
    doReturn(stats).when(engine).getStats();
    StoreIngestionTask task = mock(StoreIngestionTask.class);
    doReturn(name).when(task).getStoreName();
    doReturn(engine).when(task).getStorageEngine();
    return task;
  }

  @Test
  public void testMetrics() {
    // The quota usage metric should show the latest value
    assertEquals(reporter.query("." + STORE_FOO + "--storage_quota_used.Gauge").value(), 1.0);
    assertEquals(
        reporter.query(".total--bytes_read_from_kafka_as_uncompressed_size.Rate").value(),
        300d / LongAdderRateGauge.RATE_GAUGE_CACHE_DURATION_IN_SECONDS);

    assertEquals(
        reporter.query(".total--records_consumed.Rate").value(),
        2d / LongAdderRateGauge.RATE_GAUGE_CACHE_DURATION_IN_SECONDS);
    assertThrows(TehutiException.class, () -> reporter.query("." + STORE_FOO + "--records_consumed.Rate"));
    assertThrows(TehutiException.class, () -> reporter.query("." + STORE_BAR + "--records_consumed.Rate"));

    assertEquals(
        reporter.query(".total--bytes_consumed.Rate").value(),
        40d / LongAdderRateGauge.RATE_GAUGE_CACHE_DURATION_IN_SECONDS);
    assertThrows(TehutiException.class, () -> reporter.query("." + STORE_FOO + "--bytes_consumed.Rate"));
    assertThrows(TehutiException.class, () -> reporter.query("." + STORE_BAR + "--bytes_consumed.Rate"));

    int fooSITgetStorageEngine = 0;
    int barSITgetStorageEngine = 0;
    int fooSEgetStats = 0;
    int barSEgetStats = 0;
    int fooSETgetRMDSizeInBytes = 0;
    int barSETgetRMDSizeInBytes = 0;
    int fooSETgetCachedRMDSizeInBytes = 0;
    int barSETgetCachedRMDSizeInBytes = 0;
    int fooSETgetStoreSizeInBytes = 0;
    int barSETgetStoreSizeInBytes = 0;
    int fooSETgetCachedStoreSizeInBytes = 0;
    int barSETgetCachedStoreSizeInBytes = 0;
    assertCallCounts(
        fooSITgetStorageEngine,
        barSITgetStorageEngine,
        fooSEgetStats,
        barSEgetStats,
        fooSETgetRMDSizeInBytes,
        barSETgetRMDSizeInBytes,
        fooSETgetCachedRMDSizeInBytes,
        barSETgetCachedRMDSizeInBytes,
        fooSETgetStoreSizeInBytes,
        barSETgetStoreSizeInBytes,
        fooSETgetCachedStoreSizeInBytes,
        barSETgetCachedStoreSizeInBytes);

    assertEquals(
        reporter.query("." + STORE_FOO + "--disk_usage_in_bytes.Gauge").value(),
        (double) STORE_FOO_DISK_USAGE);

    assertCallCounts(
        ++fooSITgetStorageEngine,
        barSITgetStorageEngine,
        ++fooSEgetStats,
        barSEgetStats,
        fooSETgetRMDSizeInBytes,
        barSETgetRMDSizeInBytes,
        fooSETgetCachedRMDSizeInBytes,
        barSETgetCachedRMDSizeInBytes,
        ++fooSETgetStoreSizeInBytes,
        barSETgetStoreSizeInBytes,
        fooSETgetCachedStoreSizeInBytes,
        barSETgetCachedStoreSizeInBytes);

    assertEquals(
        reporter.query(".total--disk_usage_in_bytes.Gauge").value(),
        (double) (STORE_FOO_DISK_USAGE + STORE_BAR_DISK_USAGE));

    assertCallCounts(
        ++fooSITgetStorageEngine,
        ++barSITgetStorageEngine,
        ++fooSEgetStats,
        ++barSEgetStats,
        fooSETgetRMDSizeInBytes,
        barSETgetRMDSizeInBytes,
        fooSETgetCachedRMDSizeInBytes,
        barSETgetCachedRMDSizeInBytes,
        fooSETgetStoreSizeInBytes,
        barSETgetStoreSizeInBytes,
        ++fooSETgetCachedStoreSizeInBytes,
        ++barSETgetCachedStoreSizeInBytes);

    assertEquals(
        reporter.query("." + STORE_BAR + "--rmd_disk_usage_in_bytes.Gauge").value(),
        (double) STORE_BAR_RMD_DISK_USAGE);

    assertCallCounts(
        fooSITgetStorageEngine,
        ++barSITgetStorageEngine,
        fooSEgetStats,
        ++barSEgetStats,
        fooSETgetRMDSizeInBytes,
        ++barSETgetRMDSizeInBytes,
        fooSETgetCachedRMDSizeInBytes,
        barSETgetCachedRMDSizeInBytes,
        fooSETgetStoreSizeInBytes,
        barSETgetStoreSizeInBytes,
        fooSETgetCachedStoreSizeInBytes,
        barSETgetCachedStoreSizeInBytes);

    assertEquals(
        reporter.query(".total--rmd_disk_usage_in_bytes.Gauge").value(),
        (double) (STORE_FOO_RMD_DISK_USAGE + STORE_BAR_RMD_DISK_USAGE));

    assertCallCounts(
        ++fooSITgetStorageEngine,
        ++barSITgetStorageEngine,
        ++fooSEgetStats,
        ++barSEgetStats,
        fooSETgetRMDSizeInBytes,
        barSETgetRMDSizeInBytes,
        ++fooSETgetCachedRMDSizeInBytes,
        ++barSETgetCachedRMDSizeInBytes,
        fooSETgetStoreSizeInBytes,
        barSETgetStoreSizeInBytes,
        fooSETgetCachedStoreSizeInBytes,
        barSETgetCachedStoreSizeInBytes);

    assertCallCounts(
        fooSITgetStorageEngine,
        barSITgetStorageEngine,
        fooSEgetStats,
        barSEgetStats,
        fooSETgetRMDSizeInBytes,
        barSETgetRMDSizeInBytes,
        fooSETgetCachedRMDSizeInBytes,
        barSETgetCachedRMDSizeInBytes,
        fooSETgetStoreSizeInBytes,
        barSETgetStoreSizeInBytes,
        fooSETgetCachedStoreSizeInBytes,
        barSETgetCachedStoreSizeInBytes);

    assertCallCounts(
        fooSITgetStorageEngine,
        barSITgetStorageEngine,
        fooSEgetStats,
        barSEgetStats,
        fooSETgetRMDSizeInBytes,
        barSETgetRMDSizeInBytes,
        fooSETgetCachedRMDSizeInBytes,
        barSETgetCachedRMDSizeInBytes,
        fooSETgetStoreSizeInBytes,
        barSETgetStoreSizeInBytes,
        fooSETgetCachedStoreSizeInBytes,
        barSETgetCachedStoreSizeInBytes);

    assertCallCounts(
        fooSITgetStorageEngine,
        barSITgetStorageEngine,
        fooSEgetStats,
        barSEgetStats,
        fooSETgetRMDSizeInBytes,
        barSETgetRMDSizeInBytes,
        fooSETgetCachedRMDSizeInBytes,
        barSETgetCachedRMDSizeInBytes,
        fooSETgetStoreSizeInBytes,
        barSETgetStoreSizeInBytes,
        fooSETgetCachedStoreSizeInBytes,
        barSETgetCachedStoreSizeInBytes);

    aggStats.handleStoreDeleted(STORE_BAR);
    assertNull(metricsRepository.getMetric("." + STORE_BAR + "--kafka_poll_result_num.Total"));
  }

  @Test
  public void testActiveKeyCountMetricsAbsentWhenDisabled() {
    // setUp()'s VeniceServerConfig mock returns false for isAnyActiveKeyCountTrackingEnabled by default.
    assertNull(
        metricsRepository.getMetric("." + STORE_FOO + "--active_key_count.Gauge"),
        "Per-store active_key_count gauge should not exist when active-key-count tracking is disabled");
    assertNull(
        metricsRepository.getMetric(".total--active_key_count.Gauge"),
        "Total active_key_count gauge should not exist when active-key-count tracking is disabled");
    assertNull(
        metricsRepository.getMetric(".total--active_key_count_invalidation.Rate"),
        "active_key_count_invalidation rate should not exist when active-key-count tracking is disabled");

    // Recorder must stay a safe no-op so producers can call it unconditionally.
    fooStats.recordActiveKeyCountInvalidation();
  }

  @Test
  public void testActiveKeyCountMetricsRegisteredWhenEnabled() {
    /*
     * Do NOT close localRepo: closing shuts down the JVM-static DEFAULT_ASYNC_GAUGE_EXECUTOR and
     * breaks every subsequent AsyncGauge in this JVM.
     */
    TestMockTime time = new TestMockTime();
    MetricsRepository localRepo = new MetricsRepository(time);
    VeniceServerConfig enabledConfig = mock(VeniceServerConfig.class);
    doReturn(Int2ObjectMaps.emptyMap()).when(enabledConfig).getKafkaClusterIdToAliasMap();
    doReturn(true).when(enabledConfig).isAnyActiveKeyCountTrackingEnabled();
    StoreIngestionTask localFooSIT = mock(StoreIngestionTask.class);
    doReturn(42L).when(localFooSIT).getActiveKeyCount();
    Map<String, StoreIngestionTask> taskMap = new HashMap<>();
    taskMap.put(STORE_FOO, localFooSIT);
    AggHostLevelIngestionStats enabledAggStats = new AggHostLevelIngestionStats(
        localRepo,
        enabledConfig,
        taskMap,
        mock(ReadOnlyStoreRepository.class),
        true,
        time);
    HostLevelIngestionStats fooHostStats = enabledAggStats.getStoreStats(STORE_FOO);

    // Per-store gauge: should report the SIT's getActiveKeyCount() (42).
    assertEquals(localRepo.getMetric("." + STORE_FOO + "--active_key_count.Gauge").value(), 42.0);
    // Total gauge: aggregates all tracked SITs (just 42 here).
    assertEquals(localRepo.getMetric(".total--active_key_count.Gauge").value(), 42.0);

    // Invalidation rate: record once, advance past the rate-cache window, assert the rate reflects it.
    fooHostStats.recordActiveKeyCountInvalidation();
    time.addMilliseconds(LongAdderRateGauge.RATE_GAUGE_CACHE_DURATION_IN_SECONDS * Time.MS_PER_SECOND);
    assertEquals(
        localRepo.getMetric(".total--active_key_count_invalidation.Rate").value(),
        1d / LongAdderRateGauge.RATE_GAUGE_CACHE_DURATION_IN_SECONDS,
        "Invalidation rate must reflect the one recording");
  }

  private void assertCallCounts(
      int fooSITgetStorageEngine,
      int barSITgetStorageEngine,
      int fooSEgetStats,
      int barSEgetStats,
      int fooSETgetRMDSizeInBytes,
      int barSETgetRMDSizeInBytes,
      int fooSETgetCachedRMDSizeInBytes,
      int barSETgetCachedRMDSizeInBytes,
      int fooSETgetStoreSizeInBytes,
      int barSETgetStoreSizeInBytes,
      int fooSETgetCachedStoreSizeInBytes,
      int barSETgetCachedStoreSizeInBytes) {
    verify(fooSIT, times(fooSITgetStorageEngine)).getStorageEngine();
    verify(barSIT, times(barSITgetStorageEngine)).getStorageEngine();
    verify(fooSE, times(fooSEgetStats)).getStats();
    verify(barSE, times(barSEgetStats)).getStats();
    verify(fooSET, times(fooSETgetRMDSizeInBytes)).getRMDSizeInBytes();
    verify(barSET, times(barSETgetRMDSizeInBytes)).getRMDSizeInBytes();
    verify(fooSET, times(fooSETgetCachedRMDSizeInBytes)).getCachedRMDSizeInBytes();
    verify(barSET, times(barSETgetCachedRMDSizeInBytes)).getCachedRMDSizeInBytes();
    verify(fooSET, times(fooSETgetStoreSizeInBytes)).getStoreSizeInBytes();
    verify(barSET, times(barSETgetStoreSizeInBytes)).getStoreSizeInBytes();
    verify(fooSET, times(fooSETgetCachedStoreSizeInBytes)).getCachedStoreSizeInBytes();
    verify(barSET, times(barSETgetCachedStoreSizeInBytes)).getCachedStoreSizeInBytes();
  }
}
