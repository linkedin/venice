package com.linkedin.davinci.stats;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;

import com.linkedin.venice.meta.ReadOnlyStoreRepository;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionStatus;
import com.linkedin.venice.utils.metrics.MetricsRepositoryUtils;
import io.tehuti.Metric;
import io.tehuti.metrics.MetricsRepository;
import io.tehuti.metrics.stats.AsyncGauge;
import java.util.Arrays;
import java.util.Collections;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;


/** If enabled, {@code <store>_future} metrics exist only while the store has a future version. */
public class VeniceVersionedStatsReporterTest {
  private static final String STORE_NAME = "testStore";

  private MetricsRepository metricsRepository;
  private ReadOnlyStoreRepository storeRepository;

  static class CountStats {
    long count;
  }

  /** Registers sensors in the three ways real reporters do. */
  static class CountStatsReporter extends AbstractVeniceStatsReporter<CountStats> {
    CountStatsReporter(MetricsRepository metricsRepository, String storeName, String clusterName) {
      super(metricsRepository, storeName);
      // Like HeartbeatStatReporter.
      registerSensor(gauge("constructor_count"));
    }

    @Override
    protected void registerStats() {
      registerSensor(gauge("count"));
    }

    @Override
    protected void registerConditionalStats() {
      // Like IngestionStatsReporter's A/A sensors, which need the linked stats.
      if (getStats() != null) {
        registerSensor(gauge("conditional_count"));
      }
    }

    private AsyncGauge gauge(String name) {
      return new AsyncGauge((ignored, ignored2) -> {
        CountStats stats = getRoleStats() != null ? getRoleStats() : getStats();
        return stats == null ? -1 : stats.count;
      }, name);
    }
  }

  static class CountAggStats extends AbstractVeniceAggVersionedStats<CountStats, CountStatsReporter> {
    CountAggStats(MetricsRepository metricsRepository, ReadOnlyStoreRepository repo) {
      super(metricsRepository, repo, CountStats::new, CountStatsReporter::new, true, true, true);
    }

    void record(int version) {
      recordVersionedRoleAndTotalStat(STORE_NAME, version, stats -> stats.count++);
    }
  }

  @BeforeMethod
  public void setUp() {
    metricsRepository = MetricsRepositoryUtils.createSingleThreadedMetricsRepository();
    storeRepository = mock(ReadOnlyStoreRepository.class);
    when(storeRepository.getAllStores()).thenReturn(Collections.emptyList());
  }

  @AfterMethod
  public void tearDown() {
    metricsRepository.close();
  }

  private static Version version(int number, VersionStatus status) {
    Version version = mock(Version.class);
    when(version.getNumber()).thenReturn(number);
    when(version.getStatus()).thenReturn(status);
    return version;
  }

  private static Store store(int currentVersion, Version... versions) {
    Store store = mock(Store.class);
    when(store.getName()).thenReturn(STORE_NAME);
    when(store.getCurrentVersion()).thenReturn(currentVersion);
    when(store.getVersions()).thenReturn(Arrays.asList(versions));
    return store;
  }

  private Metric metric(String suffix) {
    return metricsRepository.getMetric("." + STORE_NAME + suffix + ".Gauge");
  }

  private void assertNoFutureMetrics() {
    assertNull(metric("_future--count"));
    assertNull(metric("_future--constructor_count"));
    assertNull(metric("_future--conditional_count"));
  }

  @Test
  public void testFutureMetricsRegisteredOnlyWhileFutureVersionExists() {
    CountAggStats aggStats = new CountAggStats(metricsRepository, storeRepository);
    aggStats.handleStoreCreated(store(1, version(1, VersionStatus.ONLINE)));
    assertNoFutureMetrics();
    assertNotNull(metric("_current--count"));
    assertNotNull(metric("_total--count"));

    aggStats.handleStoreChanged(store(1, version(1, VersionStatus.ONLINE), version(2, VersionStatus.STARTED)));
    aggStats.record(2);
    assertEquals(metric("_future--count").value(), 1.0);
    assertEquals(metric("_future--constructor_count").value(), 1.0);

    // Swap to v2.
    aggStats.handleStoreChanged(store(2, version(1, VersionStatus.ONLINE), version(2, VersionStatus.ONLINE)));
    assertNoFutureMetrics();
    assertNotNull(metric("_current--count"));

    // Hybrid stats registered while there is no future version are applied to the next one.
    aggStats.registerConditionalStats(STORE_NAME);
    assertNotNull(metric("_current--conditional_count"));
    aggStats.handleStoreChanged(
        store(
            2,
            version(1, VersionStatus.ONLINE),
            version(2, VersionStatus.ONLINE),
            version(3, VersionStatus.STARTED)));
    aggStats.record(3);
    // Reads the future role stats, which still hold v2's pre-swap record, rather than v3's own stats.
    assertEquals(metric("_future--count").value(), 2.0);
    assertEquals(metric("_future--conditional_count").value(), 2.0);
  }

  @Test
  public void testUnregisteredReporterDoesNotRegisterFutureMetricsAgain() {
    VeniceVersionedStatsReporter<CountStats, CountStatsReporter> reporter =
        new VeniceVersionedStatsReporter<>(metricsRepository, STORE_NAME, CountStatsReporter::new, true);
    // The store is deleted, then a version change for it arrives late.
    reporter.unregisterStats();
    reporter.setFutureStats(2, new CountStats());
    assertNoFutureMetrics();
  }
}
