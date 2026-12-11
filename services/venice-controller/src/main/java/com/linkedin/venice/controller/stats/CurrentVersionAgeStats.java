package com.linkedin.venice.controller.stats;

import static com.linkedin.venice.controller.stats.ControllerStatsDimensionUtils.dimensionMapBuilder;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STORE_NAME;
import static com.linkedin.venice.utils.Utils.setOf;

import com.linkedin.venice.meta.ReadOnlyStoreRepository;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.stats.OpenTelemetryMetricsSetup;
import com.linkedin.venice.stats.VeniceOpenTelemetryMetricsRepository;
import com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.stats.metrics.MetricType;
import com.linkedin.venice.stats.metrics.MetricUnit;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityInterface;
import com.linkedin.venice.utils.Time;
import io.opentelemetry.api.metrics.ObservableLongMeasurement;
import io.tehuti.metrics.MetricsRepository;
import java.io.Closeable;
import java.util.List;
import java.util.Map;
import java.util.Set;


/**
 * Reports, per user store, how long ago the store's current version was created. The value is computed from the
 * cluster's store metadata on every OTel collection cycle, so deleted stores and stores without a current version
 * simply stop being emitted.
 *
 * <p>Instances must only be alive while this controller leads the cluster and must be {@link #close() closed} on
 * leadership loss; otherwise the registered callback keeps emitting from a stale repository.
 */
public class CurrentVersionAgeStats implements Closeable {
  private static final MetricEntity CURRENT_VERSION_AGE_METRIC =
      CurrentVersionAgeOtelMetricEntity.STORE_CURRENT_VERSION_AGE.getMetricEntity();

  private final ReadOnlyStoreRepository storeRepository;
  private final Time time;
  private final VeniceOpenTelemetryMetricsRepository otelRepository;
  private final Map<VeniceMetricsDimensions, String> baseDimensionsMap;
  private final Object otelInstrument;

  public CurrentVersionAgeStats(
      MetricsRepository metricsRepository,
      String clusterName,
      ReadOnlyStoreRepository storeRepository,
      Time time) {
    this.storeRepository = storeRepository;
    this.time = time;
    OpenTelemetryMetricsSetup.OpenTelemetryMetricsSetupInfo otelData =
        OpenTelemetryMetricsSetup.builder(metricsRepository).setClusterName(clusterName).build();
    this.otelRepository = otelData.getOtelRepository();
    this.baseDimensionsMap = otelData.getBaseDimensionsMap();
    this.otelInstrument = otelData.emitOpenTelemetryMetrics()
        ? otelRepository.registerObservableLongGauge(CURRENT_VERSION_AGE_METRIC, this::reportCurrentVersionAges)
        : null;
  }

  private void reportCurrentVersionAges(ObservableLongMeasurement measurement) {
    List<Store> stores;
    try {
      stores = storeRepository.getAllStores();
    } catch (Exception e) {
      otelRepository.recordFailureMetric(CURRENT_VERSION_AGE_METRIC, e);
      return;
    }
    long nowMs = time.getMilliseconds();
    for (Store store: stores) {
      // Isolate per-store failures so one bad store doesn't drop the data points of the remaining stores.
      try {
        if (store.isSystemStore()) {
          continue;
        }
        int currentVersionNumber = store.getCurrentVersion();
        if (currentVersionNumber == Store.NON_EXISTING_VERSION) {
          continue;
        }
        Version currentVersion = store.getVersion(currentVersionNumber);
        if (currentVersion == null) {
          continue;
        }
        long ageMs = Math.max(0, nowMs - currentVersion.getCreatedTime());
        measurement.record(
            ageMs,
            otelRepository.createAttributes(
                CURRENT_VERSION_AGE_METRIC,
                baseDimensionsMap,
                dimensionMapBuilder().store(store.getName()).build()));
      } catch (Exception e) {
        otelRepository.recordFailureMetric(CURRENT_VERSION_AGE_METRIC, e);
      }
    }
  }

  @Override
  public void close() {
    if (otelRepository != null) {
      otelRepository.closeObservableInstrument(CURRENT_VERSION_AGE_METRIC, otelInstrument);
    }
  }

  public enum CurrentVersionAgeOtelMetricEntity implements ModuleMetricEntityInterface {
    /** Age of each user store's current version, emitted only by the cluster's leader child controller */
    STORE_CURRENT_VERSION_AGE(
        "store.current_version.age", MetricType.ASYNC_GAUGE, MetricUnit.MILLISECOND,
        "Time elapsed since the store's current version was created", setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME)
    );

    private final MetricEntity metricEntity;

    CurrentVersionAgeOtelMetricEntity(
        String metricName,
        MetricType metricType,
        MetricUnit unit,
        String description,
        Set<VeniceMetricsDimensions> dimensionsList) {
      this.metricEntity = new MetricEntity(metricName, metricType, unit, description, dimensionsList);
    }

    @Override
    public MetricEntity getMetricEntity() {
      return metricEntity;
    }
  }
}
