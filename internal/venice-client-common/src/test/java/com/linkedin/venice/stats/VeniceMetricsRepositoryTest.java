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
import io.tehuti.Metric;
import io.tehuti.metrics.MetricConfig;
import io.tehuti.metrics.MetricsReporter;
import io.tehuti.metrics.Sensor;
import io.tehuti.metrics.TehutiMetric;
import io.tehuti.metrics.stats.Count;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.annotations.Test;


public class VeniceMetricsRepositoryTest {
  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testMetaStoreTehutiMetricsAreFilteredWithoutChangingAggregateAccounting(boolean reportMetaStore) {
    VeniceMetricsConfig config =
        new VeniceMetricsConfig.Builder()
            .extractAndSetOtelConfigs(
                reportMetaStore ? Collections.emptyMap() : Map.of(VENICE_META_STORE_METRICS_ENABLED, "false"))
            .build();
    try (VeniceMetricsRepository repository = new VeniceMetricsRepository(config)) {
      MetricsReporter earlyReporter = Mockito.mock(MetricsReporter.class);
      repository.addReporter(earlyReporter);
      Sensor total = new AbstractVeniceStats(repository, "total").registerSensor("requests", new Count());
      Sensor metadata = new AbstractVeniceStats(repository, "venice_system_store_meta_store_example_current")
          .registerSensor("requests", new Sensor[] { total }, new Count());
      Sensor regular = new AbstractVeniceStats(repository, "example").registerSensor("requests", new Count());
      Sensor pushStatus = new AbstractVeniceStats(repository, "venice_system_store_davinci_push_status_store_example")
          .registerSensor("requests", new Count());
      String metaMetric = metadata.name() + ".Count";
      Set<String> expected =
          new HashSet<>(List.of(total.name() + ".Count", regular.name() + ".Count", pushStatus.name() + ".Count"));
      if (reportMetaStore) {
        expected.add(metaMetric);
      }

      metadata.record();
      assertEquals(repository.getMetric(metaMetric).value(), 1.0);
      assertEquals(repository.getMetric(total.name() + ".Count").value(), 1.0);
      assertEquals(repository.metrics().keySet(), expected);

      ArgumentCaptor<TehutiMetric> registrations = ArgumentCaptor.forClass(TehutiMetric.class);
      Mockito.verify(earlyReporter, Mockito.times(expected.size())).addMetric(registrations.capture());
      assertEquals(registrations.getAllValues().stream().map(Metric::name).collect(Collectors.toSet()), expected);

      MetricsReporter lateReporter = Mockito.mock(MetricsReporter.class);
      repository.addReporter(lateReporter);
      Mockito.verify(lateReporter)
          .init(
              Mockito
                  .argThat(metrics -> metrics.stream().map(Metric::name).collect(Collectors.toSet()).equals(expected)));
      repository.removeSensor(metadata.name());
      repository.removeSensor(regular.name());
      Mockito.verify(lateReporter, Mockito.times(reportMetaStore ? 1 : 0))
          .removeMetric(Mockito.argThat(metric -> metaMetric.equals(metric.name())));
      Mockito.verify(lateReporter)
          .removeMetric(Mockito.argThat(metric -> (regular.name() + ".Count").equals(metric.name())));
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
