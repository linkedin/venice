package com.linkedin.venice.stats;

import static com.linkedin.venice.stats.VeniceMetricsConfig.VENICE_META_STORE_METRICS_ENABLED;
import static io.tehuti.metrics.stats.AsyncGauge.DEFAULT_ASYNC_GAUGE_EXECUTOR;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.stats.metrics.MetricType;
import com.linkedin.venice.stats.metrics.MetricUnit;
import com.linkedin.venice.utils.DataProviderUtils;
import com.linkedin.venice.utils.metrics.MetricsRepositoryUtils;
import io.tehuti.metrics.MetricConfig;
import io.tehuti.metrics.Sensor;
import io.tehuti.metrics.stats.AsyncGauge;
import io.tehuti.metrics.stats.Count;
import io.tehuti.metrics.stats.Gauge;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.mockito.Mockito;
import org.testng.annotations.Test;


public class VeniceMetricsRepositoryTest {
  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testMetaStoreTehutiSkipsRegistrationWithoutChangingAggregateAccounting(boolean reportMetaStore) {
    VeniceMetricsConfig config = new VeniceMetricsConfig.Builder().setServiceName("VeniceServer")
        .extractAndSetServerRouterConfigs(
            reportMetaStore ? Collections.emptyMap() : Map.of(VENICE_META_STORE_METRICS_ENABLED, "false"))
        .build();
    try (VeniceMetricsRepository repository = new VeniceMetricsRepository(config)) {
      Sensor total = new AbstractVeniceStats(repository, "total").registerSensor("requests", new Count());
      AbstractVeniceStats metaStats =
          new AbstractVeniceStats(repository, "venice_system_store_meta_store_example_current");
      metaStats.registerSensor("requests", new Sensor[] { total }, new Count()).record();
      metaStats.registerSensorAttributeGauge("items", "value", new AsyncGauge(new Gauge(1), "items"));
      String request = metaStats.getSensorFullName("requests");
      String items = metaStats.getSensorFullName("items");
      String totalMetric = total.name() + ".Count";
      assertEquals(
          repository.metrics().keySet(),
          reportMetaStore ? Set.of(totalMetric, request + ".Count", items + ".value") : Set.of(totalMetric));
      if (reportMetaStore) {
        assertEquals(repository.getMetric(request + ".Count").value(), 1.0);
      } else {
        assertNull(repository.getSensor(request));
        assertNull(repository.getSensor(items));
      }
      metaStats.unregisterAllSensors();
      assertEquals(repository.metrics().keySet(), Set.of(totalMetric));
      assertEquals(repository.getMetric(totalMetric).value(), 1.0);
    }
  }

  @Test
  public void testD2DiscoveryUsesCanonicalStoreNameForOptOut() {
    VeniceMetricsConfig config = new VeniceMetricsConfig.Builder().setServiceName("venice-router")
        .setTehutiMetricConfig(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig())
        .extractAndSetServerRouterConfigs(Map.of(VENICE_META_STORE_METRICS_ENABLED, "false"))
        .build();
    try (VeniceMetricsRepository repository = new VeniceMetricsRepository(config)) {
      D2Stats metaStats = new D2Stats(repository, "venice_system_store_meta_store_example");
      D2Stats regularStats = new D2Stats(repository, "example");
      metaStats.recordStoreDiscoverySuccess();
      metaStats.recordStoreDiscoveryFailure();
      regularStats.recordStoreDiscoverySuccess();
      regularStats.recordStoreDiscoveryFailure();
      String success = ".d2_store_discovery--example-success_request_count.Count";
      String failure = ".d2_store_discovery--example-failure_request_count.Count";
      assertEquals(repository.metrics().keySet(), Set.of(success, failure));
      assertEquals(repository.getMetric(success).value(), 1d);
      assertEquals(repository.getMetric(failure).value(), 1d);
    }
  }

  @Test
  public void testDefaultConstructor() {
    VeniceMetricsRepository repository = new VeniceMetricsRepository();
    assertNotNull(repository.getVeniceMetricsConfig(), "VeniceMetricsConfig should not be null.");
    assertFalse(repository.getVeniceMetricsConfig().emitOtelMetrics());
    assertNull(
        repository.getOpenTelemetryMetricsRepository(),
        "OpenTelemetryMetricsRepository should be null if not enabled explicitly");
    repository.close();
  }

  @Test
  public void testConstructorWithMetricConfig() {
    VeniceMetricsConfig metricsConfig = new VeniceMetricsConfig.Builder().build();
    VeniceMetricsRepository repository = new VeniceMetricsRepository(metricsConfig);
    assertFalse(metricsConfig.emitOtelMetrics());

    assertEquals(
        repository.getVeniceMetricsConfig(),
        metricsConfig,
        "VeniceMetricsConfig should match the provided config.");
    assertNull(
        repository.getOpenTelemetryMetricsRepository(),
        "OpenTelemetryMetricsRepository should be null if not enabled explicitly");
    repository.close();
  }

  @Test
  public void testConstructorWithMetricConfigAndOtelEnabled() {
    Collection<MetricEntity> metricEntities = new ArrayList<>();
    Set<VeniceMetricsDimensions> dimensionsSet = new HashSet<>();
    dimensionsSet.add(VeniceMetricsDimensions.VENICE_REQUEST_METHOD); // dummy
    metricEntities.add(
        new MetricEntity(
            "test_metric",
            MetricType.HISTOGRAM,
            MetricUnit.MILLISECOND,
            "Test description",
            dimensionsSet));
    VeniceMetricsConfig metricsConfig =
        new VeniceMetricsConfig.Builder().setEmitOtelMetrics(true).setMetricEntities(metricEntities).build();
    VeniceMetricsRepository repository = new VeniceMetricsRepository(metricsConfig);

    assertEquals(
        repository.getVeniceMetricsConfig(),
        metricsConfig,
        "VeniceMetricsConfig should match the provided config.");
    assertTrue(metricsConfig.emitOtelMetrics());
    assertNotNull(
        repository.getOpenTelemetryMetricsRepository(),
        "OpenTelemetryMetricsRepository should not be null if enabled explicitly");
    repository.close();
  }

  @Test
  public void testConstructorWithAllParameters() {
    VeniceMetricsConfig metricsConfig = new VeniceMetricsConfig.Builder().build();
    VeniceOpenTelemetryMetricsRepository openTelemetryMetricsRepository =
        new VeniceOpenTelemetryMetricsRepository(metricsConfig);
    VeniceMetricsRepository repository = new VeniceMetricsRepository(metricsConfig, openTelemetryMetricsRepository);

    assertEquals(
        repository.getVeniceMetricsConfig(),
        metricsConfig,
        "VeniceMetricsConfig should match the provided config.");
    assertEquals(
        repository.getOpenTelemetryMetricsRepository(),
        openTelemetryMetricsRepository,
        "OpenTelemetryMetricsRepository should match the provided instance.");
    repository.close();
  }

  @Test
  public void testCloseMethod() {
    VeniceMetricsConfig mockConfig = Mockito.mock(VeniceMetricsConfig.class);
    VeniceOpenTelemetryMetricsRepository mockOpenTelemetryRepository =
        Mockito.mock(VeniceOpenTelemetryMetricsRepository.class);
    Mockito.when(mockConfig.getTehutiMetricConfig()).thenReturn(new MetricConfig());

    VeniceMetricsRepository repository = new VeniceMetricsRepository(mockConfig, mockOpenTelemetryRepository);
    repository.close();

    // Verify that close methods are called
    Mockito.verify(mockOpenTelemetryRepository).close();
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testGetVeniceMetricsRepositoryWithSingleThreadedConfig(boolean useSingleThreadedMetricsRepository) {
    VeniceMetricsRepository repository = VeniceMetricsRepository.getVeniceMetricsRepository(
        "test_service",
        "test_prefix",
        Collections.emptyList(),
        Collections.emptyMap(),
        useSingleThreadedMetricsRepository);

    assertNotNull(repository, "Repository should not be null");
    assertNotNull(repository.getVeniceMetricsConfig(), "VeniceMetricsConfig should not be null");

    MetricConfig tehutiConfig = repository.getVeniceMetricsConfig().getTehutiMetricConfig();
    assertNotNull(tehutiConfig, "TehutiMetricConfig should not be null");

    assertEquals(
        tehutiConfig.getAsyncGaugeExecutor().equals(DEFAULT_ASYNC_GAUGE_EXECUTOR),
        !useSingleThreadedMetricsRepository);
    repository.close();
  }
}
