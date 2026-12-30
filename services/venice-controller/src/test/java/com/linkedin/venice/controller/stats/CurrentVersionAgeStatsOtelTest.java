package com.linkedin.venice.controller.stats;

import static com.linkedin.venice.controller.VeniceController.CONTROLLER_SERVICE_METRIC_ENTITIES;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STORE_NAME;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.meta.ReadOnlyStoreRepository;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.stats.VeniceMetricsConfig;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.utils.OpenTelemetryDataTestUtils;
import com.linkedin.venice.utils.Time;
import com.linkedin.venice.utils.metrics.MetricsRepositoryUtils;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.tehuti.metrics.MetricsRepository;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;


public class CurrentVersionAgeStatsOtelTest {
  private static final String TEST_METRIC_PREFIX = "controller";
  private static final String TEST_CLUSTER_NAME = "test-cluster";
  private static final String METRIC_NAME =
      CurrentVersionAgeStats.CurrentVersionAgeOtelMetricEntity.STORE_CURRENT_VERSION_AGE.getMetricName();
  private static final long NOW_MS = TimeUnit.DAYS.toMillis(1000);

  private InMemoryMetricReader inMemoryMetricReader;
  private VeniceMetricsRepository metricsRepository;
  private ReadOnlyStoreRepository storeRepository;
  private CurrentVersionAgeStats stats;

  @BeforeMethod
  public void setUp() {
    inMemoryMetricReader = InMemoryMetricReader.create();
    metricsRepository = new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setMetricPrefix(TEST_METRIC_PREFIX)
            .setMetricEntities(CONTROLLER_SERVICE_METRIC_ENTITIES)
            .setEmitOtelMetrics(true)
            .setOtelAdditionalMetricsReader(inMemoryMetricReader)
            .setTehutiMetricConfig(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig())
            .build());
    storeRepository = mock(ReadOnlyStoreRepository.class);
    Time time = mock(Time.class);
    when(time.getMilliseconds()).thenReturn(NOW_MS);
    stats = new CurrentVersionAgeStats(metricsRepository, TEST_CLUSTER_NAME, storeRepository, time);
  }

  @AfterMethod
  public void tearDown() {
    stats.close();
    metricsRepository.close();
  }

  @Test
  public void testAgeIsComputedFromCurrentVersionNotOldestVersion() {
    long currentVersionAgeMs = TimeUnit.DAYS.toMillis(10);
    Store store = mockStore("store_a", 2);
    Version oldVersion = mockVersion(NOW_MS - TimeUnit.DAYS.toMillis(100));
    Version currentVersion = mockVersion(NOW_MS - currentVersionAgeMs);
    doReturn(oldVersion).when(store).getVersion(1);
    doReturn(currentVersion).when(store).getVersion(2);
    when(storeRepository.getAllStores()).thenReturn(Collections.singletonList(store));

    assertEquals(getAge("store_a").getValue(), currentVersionAgeMs);
  }

  @Test
  public void testCreatedTimeInFutureIsClampedToZero() {
    Store store = mockStore("store_a", 1);
    doReturn(mockVersion(NOW_MS + TimeUnit.MINUTES.toMillis(5))).when(store).getVersion(1);
    when(storeRepository.getAllStores()).thenReturn(Collections.singletonList(store));

    assertEquals(getAge("store_a").getValue(), 0L);
  }

  @Test
  public void testStoresWithoutReportableCurrentVersionAreSkipped() {
    Store reportedStore = mockStore("reported_store", 1);
    doReturn(mockVersion(NOW_MS - 1000)).when(reportedStore).getVersion(1);
    Store noCurrentVersionStore = mockStore("no_current_version_store", Store.NON_EXISTING_VERSION);
    // Metadata inconsistency: current version points to a version missing from the version list.
    Store missingVersionStore = mockStore("missing_version_store", 3);
    String systemStoreName = VeniceSystemStoreType.META_STORE.getSystemStoreName("reported_store");
    Store systemStore = mockStore(systemStoreName, 1);
    when(systemStore.isSystemStore()).thenReturn(true);
    doReturn(mockVersion(NOW_MS - 1000)).when(systemStore).getVersion(1);
    when(storeRepository.getAllStores())
        .thenReturn(Arrays.asList(reportedStore, noCurrentVersionStore, missingVersionStore, systemStore));

    Collection<MetricData> metrics = inMemoryMetricReader.collectAllMetrics();
    assertNotNull(getAge(metrics, "reported_store"));
    assertNull(getAge(metrics, "no_current_version_store"));
    assertNull(getAge(metrics, "missing_version_store"));
    assertNull(getAge(metrics, systemStoreName));
  }

  @Test
  public void testDeletedStoreIsNoLongerReported() {
    Store storeA = mockStore("store_a", 1);
    doReturn(mockVersion(NOW_MS - 1000)).when(storeA).getVersion(1);
    Store storeB = mockStore("store_b", 1);
    doReturn(mockVersion(NOW_MS - 2000)).when(storeB).getVersion(1);
    when(storeRepository.getAllStores()).thenReturn(Arrays.asList(storeA, storeB))
        .thenReturn(Collections.singletonList(storeA));

    Collection<MetricData> beforeDeletion = inMemoryMetricReader.collectAllMetrics();
    assertNotNull(getAge(beforeDeletion, "store_a"));
    assertNotNull(getAge(beforeDeletion, "store_b"));

    Collection<MetricData> afterDeletion = inMemoryMetricReader.collectAllMetrics();
    assertNotNull(getAge(afterDeletion, "store_a"));
    assertNull(getAge(afterDeletion, "store_b"));
  }

  @Test
  public void testFailingStoreDoesNotSuppressOtherStores() {
    Store failingStore = mockStore("failing_store", 1);
    when(failingStore.getVersion(1)).thenThrow(new RuntimeException("boom"));
    Store healthyStore = mockStore("healthy_store", 1);
    doReturn(mockVersion(NOW_MS - 1000)).when(healthyStore).getVersion(1);
    when(storeRepository.getAllStores()).thenReturn(Arrays.asList(failingStore, healthyStore));

    Collection<MetricData> metrics = inMemoryMetricReader.collectAllMetrics();
    assertNull(getAge(metrics, "failing_store"));
    assertEquals(getAge(metrics, "healthy_store").getValue(), 1000L);
  }

  @Test
  public void testRepositoryFailureEmitsNothing() {
    when(storeRepository.getAllStores()).thenThrow(new RuntimeException("repository unavailable"));

    assertNull(getAge(inMemoryMetricReader.collectAllMetrics(), "store_a"));
  }

  @Test
  public void testCloseStopsEmission() {
    Store store = mockStore("store_a", 1);
    doReturn(mockVersion(NOW_MS - 1000)).when(store).getVersion(1);
    when(storeRepository.getAllStores()).thenReturn(Collections.singletonList(store));
    assertNotNull(getAge("store_a"));

    stats.close();

    assertNull(getAge(inMemoryMetricReader.collectAllMetrics(), "store_a"));
  }

  @Test
  public void testNoNpeWhenOtelDisabled() {
    VeniceMetricsRepository disabledRepo = new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setMetricPrefix(TEST_METRIC_PREFIX).setEmitOtelMetrics(false).build());
    MetricsRepository plainRepo = MetricsRepositoryUtils.createSingleThreadedMetricsRepository();
    try {
      new CurrentVersionAgeStats(disabledRepo, TEST_CLUSTER_NAME, storeRepository, mock(Time.class)).close();
      new CurrentVersionAgeStats(plainRepo, TEST_CLUSTER_NAME, storeRepository, mock(Time.class)).close();
    } finally {
      disabledRepo.close();
      plainRepo.close();
    }
  }

  private static Store mockStore(String storeName, int currentVersion) {
    Store store = mock(Store.class);
    when(store.getName()).thenReturn(storeName);
    when(store.getCurrentVersion()).thenReturn(currentVersion);
    return store;
  }

  private static Version mockVersion(long createdTime) {
    Version version = mock(Version.class);
    when(version.getCreatedTime()).thenReturn(createdTime);
    return version;
  }

  private LongPointData getAge(String storeName) {
    LongPointData point = getAge(inMemoryMetricReader.collectAllMetrics(), storeName);
    assertNotNull(point, "Expected a data point for store: " + storeName);
    return point;
  }

  private static LongPointData getAge(Collection<MetricData> metrics, String storeName) {
    return OpenTelemetryDataTestUtils
        .getLongPointDataFromGaugeIfPresent(metrics, METRIC_NAME, TEST_METRIC_PREFIX, storeAttributes(storeName));
  }

  private static Attributes storeAttributes(String storeName) {
    return Attributes.builder()
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), TEST_CLUSTER_NAME)
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), storeName)
        .build();
  }
}
