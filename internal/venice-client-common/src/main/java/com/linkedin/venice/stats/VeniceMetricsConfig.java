package com.linkedin.venice.stats;

import static com.linkedin.venice.VeniceConstants.META_STORE_NAME_PREFIX;
import static com.linkedin.venice.stats.VeniceOpenTelemetryMetricNamingFormat.SNAKE_CASE;
import static io.opentelemetry.sdk.metrics.InstrumentType.GAUGE;

import com.google.common.annotations.VisibleForTesting;
import com.linkedin.venice.stats.metrics.MetricEntity;
import io.opentelemetry.exporter.otlp.internal.OtlpConfigUtil;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.export.AggregationTemporalitySelector;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.MetricReader;
import io.tehuti.metrics.MetricConfig;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * Configuration for metrics emitted by Venice: Holds OpenTelemetry as well as Tehuti configs <br>
 *
 * Configs starting with "otel.venice." are venice specific configs for OpenTelemetry metrics <br>
 * other configs starting with "otel.exporter." are generic OpenTelemetry exporter configs but
 * are parsed in this class and used setters to configure otel exporter.
 */
public class VeniceMetricsConfig {
  private static final Logger LOGGER = LogManager.getLogger(VeniceMetricsConfig.class);
  private static final String USER_META_STORE_PREFIX = META_STORE_NAME_PREFIX + "_";

  /**
   * Config to enable OpenTelemetry metrics
   */
  public static final String OTEL_VENICE_METRICS_ENABLED = "otel.venice.metrics.enabled";

  /**
   * Config to enable Tehuti metrics
   */
  public static final String TEHUTI_VENICE_METRICS_ENABLED = "tehuti.venice.metrics.enabled";

  /** Server and router switch for dedicated metrics across all per-user meta stores (default: true). */
  public static final String VENICE_META_STORE_METRICS_ENABLED = "venice.meta.store.metrics.enabled";

  /**
   * Configuration to reuse the {@link io.opentelemetry.api.OpenTelemetry} instance
   * already initialized by the application or other libraries and registered as
   * {@link io.opentelemetry.api.GlobalOpenTelemetry}, instead of creating a new one.
   *
   * This is especially useful in clients where a single application may use
   * multiple Venice client libraries. Without this setting, each library would
   * initialize its own OpenTelemetry instance, leading to redundant initialization
   * and increased resource usage.
   */
  public static final String OTEL_VENICE_USE_OPENTELEMETRY_INITIALIZED_BY_APPLICATION =
      "otel.venice.use.opentelemetry.initialized.by.application";

  /**
   * Config to set the metric prefix for OpenTelemetry metrics
   */
  public static final String OTEL_VENICE_METRICS_PREFIX = "otel.venice.metrics.prefix";

  /**
   * Configuration to define a custom description for all Histogram metrics.
   *
   * This option is particularly relevant when
   * {@link #OTEL_VENICE_USE_OPENTELEMETRY_INITIALIZED_BY_APPLICATION} is enabled,
   * restricting direct configuration of OpenTelemetry via Venice code and application
   * code overrides can rely on something else like the description here without
   * introducing new setters or APIs. When set to a non-empty string, if neeeded,
   * this description could be used by application-level code overrides to control
   * Histogram behavior (e.g., exponential vs. explicit aggregation) as done in
   * {@link VeniceOpenTelemetryMetricsRepository#setExponentialHistogramAggregation}
   *
   * If null or unset, this configuration has no effect.
   */
  public static final String OTEL_VENICE_METRICS_CUSTOM_DESCRIPTION_FOR_HISTOGRAM =
      "otel.venice.metrics.custom.description.for.histogram";

  /**
   * Config to set the naming format for OpenTelemetry metrics
   * {@link VeniceOpenTelemetryMetricNamingFormat}
   */
  public static final String OTEL_VENICE_METRICS_NAMING_FORMAT = "otel.venice.metrics.naming.format";

  /**
   * Export opentelemetry metrics to a log exporter
   * {@link VeniceOpenTelemetryMetricsRepository.LogBasedMetricExporter}
   */
  public static final String OTEL_VENICE_METRICS_EXPORT_TO_LOG = "otel.venice.metrics.export.to.log";

  /**
   * Export opentelemetry metrics to {@link #OTEL_EXPORTER_OTLP_METRICS_ENDPOINT}
   * over {@link #OTEL_EXPORTER_OTLP_METRICS_PROTOCOL}
   */
  public static final String OTEL_VENICE_METRICS_EXPORT_TO_ENDPOINT = "otel.venice.metrics.export.to.endpoint";

  /**
   * Export interval in seconds for OpenTelemetry metrics
   */
  public static final String OTEL_VENICE_METRICS_EXPORT_INTERVAL_IN_SECONDS =
      "otel.venice.metrics.export.interval.in.seconds";

  /**
   * Config Map to add custom dimensions to the metrics: Can be used for system dimensions
   * amongst other custom dimensions <br>
   * These will be emitted along with all the metrics emitted.
   *
   *
   * custom dimensions are passed as key=value pairs separated by '='
   * Multiple headers are separated by ','
   * For example: "custom_dimension_one=value1,custom_dimension_two=value2,custom_dimension_three=value3"
   */
  public static final String OTEL_VENICE_METRICS_CUSTOM_DIMENSIONS_MAP = "otel.venice.metrics.custom.dimensions.map";

  /**
   * Protocol over which the metrics are exported to {@link #OTEL_EXPORTER_OTLP_METRICS_ENDPOINT} <br>
   * 1. {@link OtlpConfigUtil#PROTOCOL_HTTP_PROTOBUF}  => "http/protobuf" <br>
   * 2. {@link OtlpConfigUtil#PROTOCOL_GRPC}  => "grpc"
   */
  public static final String OTEL_EXPORTER_OTLP_METRICS_PROTOCOL = "otel.exporter.otlp.metrics.protocol";

  /**
   * The Endpoint to which the metrics are exported
   */
  public static final String OTEL_EXPORTER_OTLP_METRICS_ENDPOINT = "otel.exporter.otlp.metrics.endpoint";

  /**
   * Additional headers to pass while creating OpenTelemetry exporter
   */
  public static final String OTEL_EXPORTER_OTLP_METRICS_HEADERS = "otel.exporter.otlp.metrics.headers";

  /**
   * Aggregation Temporality selector to export only the delta or cumulate or different
   */
  public static final String OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE =
      "otel.exporter.otlp.metrics.temporality.preference";

  /**
   * Make Synchronous Gauge instruments export the last recorded value even if the instrument is not
   * recorded in the current collection interval.
   * - If true, it will export the last recorded value even if the instrument is not recorded in the current collection interval.
   * - If false, it will use the default behavior of the selected {@link #otelAggregationTemporalitySelector}, which is
   *   {@link AggregationTemporalitySelector#deltaPreferred()} by default.
   */
  public static final String OTEL_VENICE_EXPORT_LAST_RECORDED_VALUE_FOR_SYNCHRONOUS_GAUGE =
      "otel.venice.export.last.recorded.value.for.synchronous.gauge";

  /**
   * Default histogram aggregation to be used for all histograms: Select one of the below <br>
   * 1. base2_exponential_bucket_histogram <br>
   * 2. explicit_bucket_histogram
   */
  public static final String OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION =
      "otel.exporter.otlp.metrics.default.histogram.aggregation";

  /**
   * Max scale for base2_exponential_bucket_histogram
   */
  public static final String OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION_MAX_SCALE =
      "otel.exporter.otlp.metrics.default.histogram.aggregation.max.scale";

  /**
   * Max buckets for base2_exponential_bucket_histogram
   */
  public static final String OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION_MAX_BUCKETS =
      "otel.exporter.otlp.metrics.default.histogram.aggregation.max.buckets";

  /**
   * Used for logging
   */
  private final String serviceName;
  /**
   * Used for creating the name space for the metrics.
   * For instance: if metricPrefix is router and the metric name is call_count, the metric
   * name will be venice.router.call_count
   */
  private final String metricPrefix;
  /**
   * List of all the metrics emitted by the service: Currently used to set Exponential Histogram view
   * for instruments of type {@link com.linkedin.venice.stats.metrics.MetricType#HISTOGRAM}
   */
  private final Collection<MetricEntity> metricEntities;
  /** reusing tehuti's MetricConfig */
  private final MetricConfig tehutiMetricConfig;

  /** Below are the configs for OpenTelemetry metrics */

  /** Feature flag to use OpenTelemetry instrumentation for metrics or not */
  private final boolean emitOTelMetrics;

  /** Feature flag to emit Tehuti metrics or not */
  private final boolean emitTehutiMetrics;

  private final boolean emitMetaStoreMetrics;

  /**
   * Feature flag to use OpenTelemetry initialized by the application or not.
   * If true, it will use the GlobalOpenTelemetry instance. It could be initialized
   *          by the application or by some other library
   * If false, it will initialize its own OpenTelemetry instance.
   */
  private final boolean useOpenTelemetryInitializedByApplication;

  /** custom description for all Histogram metrics */
  private final String otelCustomDescriptionForHistogramMetrics;

  /** extra configs for OpenTelemetry. Supports 2 exporter currently <br>
   * 1. {@link MetricExporter} for exporting to Http/Grpc endpoint. More details are supported via configs,
   *    check {@link Builder#extractAndSetOtelConfigs} and {@link VeniceOpenTelemetryMetricsRepository#getOtlpHttpMetricExporter}<br>
   * 2. {@link VeniceOpenTelemetryMetricsRepository.LogBasedMetricExporter} for debug purposes
   */
  private final boolean exportOtelMetricsToEndpoint;
  private final int exportOtelMetricsIntervalInSeconds;
  private final boolean exportOtelMetricsToLog;

  /** Custom dimensions */
  private final Map<String, String> otelCustomDimensionsMap;

  /**
   * protocol for OpenTelemetry exporter. supports
   * 1. {@link OtlpConfigUtil#PROTOCOL_HTTP_PROTOBUF}  => "http/protobuf"
   * 2. {@link OtlpConfigUtil#PROTOCOL_GRPC}  => "grpc"
   */
  private final String otelExportProtocol;

  /** endpoint to export OpenTelemetry Metrics to */
  private final String otelEndpoint;

  /** Headers to be passed while creating OpenTelemetry exporter */
  private final Map<String, String> otelHeaders;

  /** Metric naming conventions for OpenTelemetry metrics */
  private final VeniceOpenTelemetryMetricNamingFormat metricNamingFormat;

  /**
   * Whether to export the last recorded value for synchronous Gauge instruments.
   */
  private final boolean exportLastRecordedValueForSynchronousGauge;

  /** Aggregation Temporality selector to export only the delta or cumulate or different */
  private final AggregationTemporalitySelector otelAggregationTemporalitySelector;

  /** Default histogram aggregation to be used for all histograms: exponential or explicit bucket histogram */
  private final boolean useOtelExponentialHistogram;
  private final int otelExponentialHistogramMaxScale;
  private final int otelExponentialHistogramMaxBuckets;

  /** Additional MetricsReader to be used for OpenTelemetry metrics */
  private MetricReader otelAdditionalMetricsReader;

  private VeniceMetricsConfig(Builder builder) {
    this.serviceName = builder.serviceName;
    this.metricPrefix = builder.metricPrefix;
    this.metricEntities = builder.metricEntities;
    this.emitOTelMetrics = builder.emitOtelMetrics;
    this.emitTehutiMetrics = builder.emitTehutiMetrics;
    this.emitMetaStoreMetrics = builder.resolveMetaStoreMetricsEnabled();
    this.useOpenTelemetryInitializedByApplication = builder.useOpenTelemetryInitializedByApplication;
    this.otelCustomDescriptionForHistogramMetrics = builder.otelCustomDescriptionForHistogramMetrics;
    this.exportOtelMetricsToEndpoint = builder.exportOtelMetricsToEndpoint;
    this.exportOtelMetricsIntervalInSeconds = builder.exportOtelMetricsIntervalInSeconds;
    this.otelCustomDimensionsMap = builder.otelCustomDimensionsMap;
    this.otelExportProtocol = builder.otelExportProtocol;
    this.otelEndpoint = builder.otelEndpoint;
    this.otelHeaders = builder.otelHeaders;
    this.exportOtelMetricsToLog = builder.exportOtelMetricsToLog;
    this.metricNamingFormat = builder.metricNamingFormat;
    this.exportLastRecordedValueForSynchronousGauge = builder.exportLastRecordedValueForSynchronousGauge;
    this.otelAggregationTemporalitySelector = builder.otelAggregationTemporalitySelector;
    this.useOtelExponentialHistogram = builder.useOtelExponentialHistogram;
    this.otelExponentialHistogramMaxScale = builder.otelExponentialHistogramMaxScale;
    this.otelExponentialHistogramMaxBuckets = builder.otelExponentialHistogramMaxBuckets;
    this.otelAdditionalMetricsReader = builder.otelAdditionalMetricsReader;
    this.tehutiMetricConfig = builder.tehutiMetricConfig;
  }

  public static class Builder {
    private String serviceName = "default_service";
    private String metricPrefix = null;
    private Collection<MetricEntity> metricEntities = new ArrayList<>();
    private boolean emitOtelMetrics = false;
    private boolean emitTehutiMetrics = true;
    private String metaStoreMetricsSetting;
    private boolean useOpenTelemetryInitializedByApplication = false;
    private String otelCustomDescriptionForHistogramMetrics = null;
    private boolean exportOtelMetricsToEndpoint = false;
    private int exportOtelMetricsIntervalInSeconds = 60;
    private Map<String, String> otelCustomDimensionsMap = new HashMap<>();
    private String otelExportProtocol = OtlpConfigUtil.PROTOCOL_HTTP_PROTOBUF;
    private String otelEndpoint = null;
    Map<String, String> otelHeaders = new HashMap<>();
    private boolean exportOtelMetricsToLog = false;
    private VeniceOpenTelemetryMetricNamingFormat metricNamingFormat = SNAKE_CASE;
    private boolean exportLastRecordedValueForSynchronousGauge = true;
    private AggregationTemporalitySelector otelAggregationTemporalitySelector =
        AggregationTemporalitySelector.deltaPreferred();
    private boolean useOtelExponentialHistogram = true;
    private int otelExponentialHistogramMaxScale = 5;
    private int otelExponentialHistogramMaxBuckets = 370;
    private MetricReader otelAdditionalMetricsReader = null;
    private MetricConfig tehutiMetricConfig = null;

    public Builder setServiceName(String serviceName) {
      this.serviceName = serviceName;
      return this;
    }

    public Builder setMetricPrefix(String metricPrefix) {
      this.metricPrefix = metricPrefix;
      return this;
    }

    public Builder setMetricEntities(Collection<MetricEntity> metricEntities) {
      this.metricEntities = metricEntities;
      return this;
    }

    public Builder setEmitOtelMetrics(boolean emitOtelMetrics) {
      this.emitOtelMetrics = emitOtelMetrics;
      return this;
    }

    public Builder emitTehutiMetrics(boolean emitTehutiMetrics) {
      this.emitTehutiMetrics = emitTehutiMetrics;
      return this;
    }

    public Builder setUseOpenTelemetryInitializedByApplication(boolean useOpenTelemetryInitializedByApplication) {
      this.useOpenTelemetryInitializedByApplication = useOpenTelemetryInitializedByApplication;
      return this;
    }

    public Builder setOtelCustomDescriptionForHistogramMetrics(String otelCustomDescriptionForHistogramMetrics) {
      this.otelCustomDescriptionForHistogramMetrics = otelCustomDescriptionForHistogramMetrics;
      return this;
    }

    public Builder setExportOtelMetricsToEndpoint(boolean exportOtelMetricsToEndpoint) {
      this.exportOtelMetricsToEndpoint = exportOtelMetricsToEndpoint;
      return this;
    }

    public Builder setExportOtelMetricsIntervalInSeconds(int exportOtelMetricsIntervalInSeconds) {
      this.exportOtelMetricsIntervalInSeconds = exportOtelMetricsIntervalInSeconds;
      return this;
    }

    public Builder setOtelExportProtocol(String otelExportProtocol) {
      this.otelExportProtocol = otelExportProtocol;
      return this;
    }

    public Builder setOtelEndpoint(String otelEndpoint) {
      this.otelEndpoint = otelEndpoint;
      return this;
    }

    public Builder setExportOtelMetricsToLog(boolean exportOtelMetricsToLog) {
      this.exportOtelMetricsToLog = exportOtelMetricsToLog;
      return this;
    }

    public Builder setMetricNamingFormat(VeniceOpenTelemetryMetricNamingFormat metricNamingFormat) {
      this.metricNamingFormat = metricNamingFormat;
      return this;
    }

    public Builder setMetricNamingFormat(String metricNamingFormat) {
      this.metricNamingFormat =
          VeniceOpenTelemetryMetricNamingFormat.valueOf(metricNamingFormat.toUpperCase(Locale.ROOT));
      return this;
    }

    public Builder setExportLastRecordedValueForSynchronousGauge(boolean exportLastRecordedValueForSynchronousGauge) {
      this.exportLastRecordedValueForSynchronousGauge = exportLastRecordedValueForSynchronousGauge;
      return this;
    }

    public Builder setOtelAggregationTemporalitySelector(
        AggregationTemporalitySelector otelAggregationTemporalitySelector) {
      this.otelAggregationTemporalitySelector = otelAggregationTemporalitySelector;
      return this;
    }

    public Builder setUseOtelExponentialHistogram(boolean useOtelExponentialHistogram) {
      this.useOtelExponentialHistogram = useOtelExponentialHistogram;
      return this;
    }

    public Builder setOtelExponentialHistogramMaxScale(int otelExponentialHistogramMaxScale) {
      this.otelExponentialHistogramMaxScale = otelExponentialHistogramMaxScale;
      return this;
    }

    public Builder setOtelExponentialHistogramMaxBuckets(int otelExponentialHistogramMaxBuckets) {
      this.otelExponentialHistogramMaxBuckets = otelExponentialHistogramMaxBuckets;
      return this;
    }

    public Builder setOtelAdditionalMetricsReader(MetricReader otelAdditionalMetricsReader) {
      this.otelAdditionalMetricsReader = otelAdditionalMetricsReader;
      return this;
    }

    public Builder setOtelHeaders(Map<String, String> otelHeaders) {
      this.otelHeaders = otelHeaders;
      return this;
    }

    /**
     * Extract and set otel configs
     */
    public Builder extractAndSetOtelConfigs(Map<String, String> configs) {
      String configValue;
      if ((configValue = configs.get(OTEL_VENICE_METRICS_ENABLED)) != null) {
        setEmitOtelMetrics(Boolean.parseBoolean(configValue));
      }

      if ((configValue = configs.get(TEHUTI_VENICE_METRICS_ENABLED)) != null) {
        emitTehutiMetrics(Boolean.parseBoolean(configValue));
      }

      if ((configValue = configs.get(VENICE_META_STORE_METRICS_ENABLED)) != null) {
        metaStoreMetricsSetting = configValue;
      }

      if (!emitOtelMetrics) {
        // Early return if OpenTelemetry metrics are disabled
        return this;
      }

      if ((configValue = configs.get(OTEL_VENICE_METRICS_PREFIX)) != null) {
        setMetricPrefix(configValue);
      }

      if ((configValue = configs.get(OTEL_VENICE_USE_OPENTELEMETRY_INITIALIZED_BY_APPLICATION)) != null) {
        setUseOpenTelemetryInitializedByApplication(Boolean.parseBoolean(configValue));
      }

      if ((configValue = configs.get(OTEL_VENICE_METRICS_CUSTOM_DESCRIPTION_FOR_HISTOGRAM)) != null) {
        setOtelCustomDescriptionForHistogramMetrics(configValue);
      }

      if ((configValue = configs.get(OTEL_VENICE_METRICS_EXPORT_TO_LOG)) != null) {
        setExportOtelMetricsToLog(Boolean.parseBoolean(configValue));
      }

      if ((configValue = configs.get(OTEL_VENICE_METRICS_EXPORT_TO_ENDPOINT)) != null) {
        setExportOtelMetricsToEndpoint(Boolean.parseBoolean(configValue));
      }

      if ((configValue = configs.get(OTEL_VENICE_METRICS_EXPORT_INTERVAL_IN_SECONDS)) != null) {
        setExportOtelMetricsIntervalInSeconds(Integer.parseInt(configValue));
      }

      /**
       * custom dimensions are passed as key=value pairs separated by '=' <br>
       * Multiple dimensions are separated by ','
       */
      if ((configValue = configs.get(OTEL_VENICE_METRICS_CUSTOM_DIMENSIONS_MAP)) != null) {
        String[] dimensions = configValue.split(",");
        for (String dimension: dimensions) {
          String[] keyValue = dimension.split("=");
          if (keyValue.length != 2) {
            throw new IllegalArgumentException("Invalid custom dimensions: " + configValue);
          }
          otelCustomDimensionsMap.put(keyValue[0], keyValue[1]);
        }
      }

      if ((configValue = configs.get(OTEL_EXPORTER_OTLP_METRICS_PROTOCOL)) != null) {
        setOtelExportProtocol(configValue);
      }

      if ((configValue = configs.get(OTEL_VENICE_METRICS_NAMING_FORMAT)) != null) {
        setMetricNamingFormat(VeniceOpenTelemetryMetricNamingFormat.valueOf(configValue.toUpperCase(Locale.ROOT)));
      }

      if ((configValue = configs.get(OTEL_EXPORTER_OTLP_METRICS_ENDPOINT)) != null) {
        // validate endpoint: TODO
        setOtelEndpoint(configValue);
      }

      /**
       * Headers are passed as key=value pairs separated by '='
       * Multiple headers are separated by ','
       *
       * Currently supporting 1 header
       */
      if ((configValue = configs.get(OTEL_EXPORTER_OTLP_METRICS_HEADERS)) != null) {
        String[] headers = configValue.split("=");
        otelHeaders.put(headers[0], headers[1]);
      }

      if ((configValue = configs.get(OTEL_VENICE_EXPORT_LAST_RECORDED_VALUE_FOR_SYNCHRONOUS_GAUGE)) != null) {
        setExportLastRecordedValueForSynchronousGauge(Boolean.parseBoolean(configValue));
      }

      if ((configValue = configs.get(OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE)) != null) {
        switch (configValue.toLowerCase(Locale.ROOT)) {
          case "cumulative":
            setOtelAggregationTemporalitySelector(AggregationTemporalitySelector.alwaysCumulative());
            break;
          case "delta":
            setOtelAggregationTemporalitySelector(AggregationTemporalitySelector.deltaPreferred());
            break;
          case "lowmemory":
            setOtelAggregationTemporalitySelector(AggregationTemporalitySelector.lowMemory());
            break;
          default:
            throw new IllegalArgumentException("Unrecognized aggregation temporality: " + configValue);
        }
      }

      if ((configValue = configs.get(OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION)) != null) {
        switch (configValue.toLowerCase(Locale.ROOT)) {
          case "base2_exponential_bucket_histogram":
            setUseOtelExponentialHistogram(true);
            String maxScaleValue = configs.get(OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION_MAX_SCALE);
            setOtelExponentialHistogramMaxScale(Integer.parseInt(maxScaleValue));
            String maxBucketValue = configs.get(OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION_MAX_BUCKETS);
            setOtelExponentialHistogramMaxBuckets(Integer.parseInt(maxBucketValue));
            break;

          case "explicit_bucket_histogram":
            setUseOtelExponentialHistogram(false);
            break;

          default:
            throw new IllegalArgumentException("Unrecognized default histogram aggregation: " + configValue);
        }
      }

      // todo: add more configs
      // "otel.exporter.otlp.metrics.compression"
      // "otel.exporter.otlp.metrics.timeout"
      return this;
    }

    public Builder setTehutiMetricConfig(MetricConfig tehutiMetricConfig) {
      this.tehutiMetricConfig = tehutiMetricConfig;
      return this;
    }

    private boolean resolveMetaStoreMetricsEnabled() {
      if (metaStoreMetricsSetting == null
          || (!"venice-server".equals(serviceName) && !"venice-router".equals(serviceName))) {
        return true;
      }
      String value = metaStoreMetricsSetting.trim();
      if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
        throw new IllegalArgumentException(VENICE_META_STORE_METRICS_ENABLED + " must be true or false");
      }
      return Boolean.parseBoolean(value);
    }

    // Validate required fields before building
    private void checkAndSetDefaults() {
      if (tehutiMetricConfig == null) {
        setTehutiMetricConfig(new MetricConfig());
      }

      if (metricPrefix == null) {
        LOGGER.warn("metricPrefix is not set. Defaulting to empty string");
        setMetricPrefix("");
      }

      if (emitOtelMetrics) {
        if (exportOtelMetricsToEndpoint) {
          if (otelEndpoint == null) {
            throw new IllegalArgumentException("endpoint is required to configure OpenTelemetry metrics export");
          }
        } else {
          LOGGER.warn("OpenTelemetry metrics are enabled but no endpoint is configured to export metrics");
        }
      } else {
        LOGGER.warn("OpenTelemetry metrics are disabled");
      }

      if (exportLastRecordedValueForSynchronousGauge) {
        // Override the configured temporality selector to ensure synchronous gauges export last recorded value
        otelAggregationTemporalitySelector =
            getTemporalitySelector(exportLastRecordedValueForSynchronousGauge, otelAggregationTemporalitySelector);
      }
    }

    public VeniceMetricsConfig build() {
      checkAndSetDefaults();
      return new VeniceMetricsConfig(this);
    }
  }

  // all getters
  public String getServiceName() {
    return this.serviceName;
  }

  public String getMetricPrefix() {
    return this.metricPrefix;
  }

  public Collection<MetricEntity> getMetricEntities() {
    return this.metricEntities;
  }

  public boolean emitOtelMetrics() {
    return emitOTelMetrics;
  }

  public boolean emitTehutiMetrics() {
    return emitTehutiMetrics;
  }

  public boolean emitMetaStoreMetrics() {
    return emitMetaStoreMetrics;
  }

  boolean isStoreMetricsSuppressed(String resource) {
    // Tehuti adds a leading dot to the store (or store-version) namespace.
    return !emitMetaStoreMetrics && resource != null
        && resource.startsWith(USER_META_STORE_PREFIX, resource.startsWith(".") ? 1 : 0);
  }

  public boolean useOpenTelemetryInitializedByApplication() {
    return useOpenTelemetryInitializedByApplication;
  }

  public String getOtelCustomDescriptionForHistogramMetrics() {
    return otelCustomDescriptionForHistogramMetrics;
  }

  public boolean exportOtelMetricsToEndpoint() {
    return exportOtelMetricsToEndpoint;
  }

  public int getExportOtelMetricsIntervalInSeconds() {
    return exportOtelMetricsIntervalInSeconds;
  }

  public Map<String, String> getOtelCustomDimensionsMap() {
    return otelCustomDimensionsMap;
  }

  public String getOtelExportProtocol() {
    return otelExportProtocol;
  }

  public String getOtelEndpoint() {
    return otelEndpoint;
  }

  public boolean exportOtelMetricsToLog() {
    return exportOtelMetricsToLog;
  }

  public Map<String, String> getOtelHeaders() {
    return otelHeaders;
  }

  public VeniceOpenTelemetryMetricNamingFormat getMetricNamingFormat() {
    return metricNamingFormat;
  }

  public boolean exportLastRecordedValueForSynchronousGauge() {
    return exportLastRecordedValueForSynchronousGauge;
  }

  public AggregationTemporalitySelector getOtelAggregationTemporalitySelector() {
    return otelAggregationTemporalitySelector;
  }

  public boolean useOtelExponentialHistogram() {
    return useOtelExponentialHistogram;
  }

  public int getOtelExponentialHistogramMaxScale() {
    return otelExponentialHistogramMaxScale;
  }

  public int getOtelExponentialHistogramMaxBuckets() {
    return otelExponentialHistogramMaxBuckets;
  }

  public MetricReader getOtelAdditionalMetricsReader() {
    return otelAdditionalMetricsReader;
  }

  public MetricConfig getTehutiMetricConfig() {
    return tehutiMetricConfig;
  }

  @Override
  public String toString() {
    return "VeniceMetricsConfig{" + "serviceName='" + serviceName + '\'' + ", metricPrefix='" + metricPrefix + '\''
        + ", emitOTelMetrics=" + emitOTelMetrics + ", emitTehutiMetrics=" + emitTehutiMetrics
        + ", useOpenTelemetryInitializedByApplication=" + useOpenTelemetryInitializedByApplication
        + ", otelCustomDescriptionForHistogramMetrics='" + otelCustomDescriptionForHistogramMetrics + '\''
        + ", exportOtelMetricsToEndpoint=" + exportOtelMetricsToEndpoint + ", exportOtelMetricsIntervalInSeconds="
        + exportOtelMetricsIntervalInSeconds + ", otelCustomDimensionsMap=" + otelCustomDimensionsMap
        + ", otelExportProtocol='" + otelExportProtocol + '\'' + ", otelEndpoint='" + otelEndpoint + '\''
        + ", otelHeaders=" + otelHeaders + ", exportOtelMetricsToLog=" + exportOtelMetricsToLog
        + ", metricNamingFormat=" + metricNamingFormat + ", exportLastRecordedValueForSynchronousGauge="
        + exportLastRecordedValueForSynchronousGauge + ", otelAggregationTemporalitySelector="
        + otelAggregationTemporalitySelector + ", useOtelExponentialHistogram=" + useOtelExponentialHistogram
        + ", otelExponentialHistogramMaxScale=" + otelExponentialHistogramMaxScale
        + ", otelExponentialHistogramMaxBuckets=" + otelExponentialHistogramMaxBuckets + ", tehutiMetricConfig="
        + tehutiMetricConfig + ", emitMetaStoreMetrics=" + emitMetaStoreMetrics + '}';
  }

  /**
   * Custom AggregationTemporalitySelector which enforces that if the instrument type is
   * GAUGE and {@link #exportLastRecordedValueForSynchronousGauge} is true,
   * it returns CUMULATIVE for GAUGE type instruments.
   * This is to support Synchronous GAUGE exporting the last set value even when
   * it is not set during the last export interval
   * Check https://github.com/open-telemetry/opentelemetry-java/pull/7634 for more details
   */
  public static AggregationTemporalitySelector getTemporalitySelector(
      boolean exportLastRecordedValueForSynchronousGauge,
      AggregationTemporalitySelector configuredTemporalitySelector) {
    return instrumentType -> {
      if (exportLastRecordedValueForSynchronousGauge && instrumentType == GAUGE) {
        return AggregationTemporality.CUMULATIVE;
      }
      return configuredTemporalitySelector.getAggregationTemporality(instrumentType);
    };
  }

  @VisibleForTesting
  public void setOtelAdditionalMetricsReader(MetricReader otelAdditionalMetricsReader) {
    this.otelAdditionalMetricsReader = otelAdditionalMetricsReader;
  }
}
