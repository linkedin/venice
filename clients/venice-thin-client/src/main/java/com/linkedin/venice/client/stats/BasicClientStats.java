package com.linkedin.venice.client.stats;

import static com.linkedin.venice.stats.dimensions.HttpResponseStatusCodeCategory.getVeniceHttpResponseStatusCodeCategory;
import static com.linkedin.venice.stats.dimensions.HttpResponseStatusEnum.transformIntToHttpResponseStatusEnum;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.HTTP_RESPONSE_STATUS_CODE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.HTTP_RESPONSE_STATUS_CODE_CATEGORY;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_KEY_COUNT_BUCKET;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_METHOD;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_RESPONSE_STATUS_CODE_CATEGORY;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STORE_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceResponseStatusCategory.FAIL;
import static com.linkedin.venice.stats.dimensions.VeniceResponseStatusCategory.SUCCESS;
import static com.linkedin.venice.stats.metrics.ModuleMetricEntityInterface.getUniqueMetricEntities;
import static com.linkedin.venice.utils.CollectionUtils.setOf;
import static org.apache.hc.core5.http.HttpStatus.SC_NOT_FOUND;
import static org.apache.hc.core5.http.HttpStatus.SC_OK;

import com.linkedin.venice.client.exceptions.VeniceClientHttpException;
import com.linkedin.venice.client.store.ClientConfig;
import com.linkedin.venice.read.RequestType;
import com.linkedin.venice.stats.AbstractVeniceHttpStats;
import com.linkedin.venice.stats.ClientType;
import com.linkedin.venice.stats.OpenTelemetryMetricsSetup;
import com.linkedin.venice.stats.TehutiUtils;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.stats.VeniceOpenTelemetryMetricsRepository;
import com.linkedin.venice.stats.dimensions.HttpResponseStatusCodeCategory;
import com.linkedin.venice.stats.dimensions.HttpResponseStatusEnum;
import com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions;
import com.linkedin.venice.stats.dimensions.VeniceRequestKeyCountBucket;
import com.linkedin.venice.stats.dimensions.VeniceResponseStatusCategory;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.stats.metrics.MetricEntityStateBase;
import com.linkedin.venice.stats.metrics.MetricEntityStateFourEnums;
import com.linkedin.venice.stats.metrics.MetricEntityStateOneEnum;
import com.linkedin.venice.stats.metrics.MetricEntityStateThreeEnums;
import com.linkedin.venice.stats.metrics.MetricType;
import com.linkedin.venice.stats.metrics.MetricUnit;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityInterface;
import com.linkedin.venice.stats.metrics.TehutiMetricNameEnum;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.tehuti.metrics.MetricsRepository;
import io.tehuti.metrics.Sensor;
import io.tehuti.metrics.stats.Avg;
import io.tehuti.metrics.stats.Max;
import io.tehuti.metrics.stats.OccurrenceRate;
import io.tehuti.metrics.stats.Rate;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.OverridingMethodsMustInvokeSuper;
import org.apache.http.HttpStatus;
import org.apache.logging.log4j.Logger;


/**
 * This class offers some base metrics for clients currently used
 * by thin, fast and DaVinci clients.
 */
public class BasicClientStats extends AbstractVeniceHttpStats {
  /**
   * Returns the enum classes that compose {@link #CLIENT_METRIC_ENTITIES}. This is the single
   * source of truth used by both production aggregation and tests.
   */
  public static List<Class<? extends ModuleMetricEntityInterface>> getMetricEntityEnumClasses() {
    return Arrays.asList(BasicClientMetricEntity.class, ClientMetricEntity.class);
  }

  public static final Collection<MetricEntity> CLIENT_METRIC_ENTITIES =
      getUniqueMetricEntities(getMetricEntityEnumClasses());

  private static final String SYSTEM_STORE_NAME_PREFIX = "venice_system_store_";

  private static final MetricsRepository dummySystemStoreMetricRepo = new MetricsRepository();

  protected volatile Map<VeniceMetricsDimensions, String> baseDimensionsMap;
  protected volatile Attributes baseAttributes;

  private final Sensor requestSensor; // will be a derived metric in otel: healthy + unhealthy

  private volatile MetricEntityStateThreeEnums<HttpResponseStatusEnum, HttpResponseStatusCodeCategory, VeniceResponseStatusCategory> healthyRequestMetric;
  private volatile MetricEntityStateThreeEnums<HttpResponseStatusEnum, HttpResponseStatusCodeCategory, VeniceResponseStatusCategory> unhealthyRequestMetric;
  private volatile MetricEntityStateFourEnums<HttpResponseStatusEnum, HttpResponseStatusCodeCategory, VeniceResponseStatusCategory, VeniceRequestKeyCountBucket> healthyLatencyMetric;
  private volatile MetricEntityStateFourEnums<HttpResponseStatusEnum, HttpResponseStatusCodeCategory, VeniceResponseStatusCategory, VeniceRequestKeyCountBucket> unhealthyLatencyMetric;
  private volatile MetricEntityStateOneEnum<VeniceResponseStatusCategory> healthyRequestMetricForDavinciClient;
  private volatile MetricEntityStateOneEnum<VeniceResponseStatusCategory> unhealthyRequestMetricForDavinciClient;
  private volatile MetricEntityStateOneEnum<VeniceResponseStatusCategory> healthyLatencyMetricForDavinciClient;
  private volatile MetricEntityStateOneEnum<VeniceResponseStatusCategory> unhealthyLatencyMetricForDavinciClient;
  private volatile MetricEntityStateBase requestKeyCount;
  private volatile MetricEntityStateBase successResponseKeyCount;
  private volatile String currentClusterName;

  private final Sensor successRequestRatioSensor;
  private final Sensor successRequestKeyRatioSensor;
  private final Rate requestRate = new OccurrenceRate();
  private final Rate healthyRequestRate = new OccurrenceRate();
  private final Rate requestKeyCountRate = new Rate();
  private final Rate successRequestKeyCountRate = new Rate();
  protected final VeniceOpenTelemetryMetricsRepository otelRepository;
  private final boolean emitOpenTelemetryMetrics;
  protected final ClientType clientType;

  public static BasicClientStats getClientStats(
      MetricsRepository metricsRepository,
      String storeName,
      RequestType requestType,
      ClientConfig clientConfig,
      ClientType clientType) {
    String prefix = clientConfig == null ? null : clientConfig.getStatsPrefix();
    String metricName = prefix == null || prefix.isEmpty() ? storeName : prefix + "." + storeName;
    return new BasicClientStats(metricsRepository, metricName, storeName, requestType, clientType);
  }

  protected BasicClientStats(
      MetricsRepository metricsRepository,
      String storeName,
      RequestType requestType,
      ClientType clientType) {
    this(metricsRepository, storeName, storeName, requestType, clientType);
  }

  protected BasicClientStats(
      MetricsRepository metricsRepository,
      String metricName,
      String storeName,
      RequestType requestType,
      ClientType clientType) {
    super(
        metricName.startsWith(SYSTEM_STORE_NAME_PREFIX) ? dummySystemStoreMetricRepo : metricsRepository,
        metricName,
        requestType,
        VeniceMetricsRepository.isStoreMetricsSuppressed(metricsRepository, storeName));

    this.clientType = clientType;

    OpenTelemetryMetricsSetup.OpenTelemetryMetricsSetupInfo otelData =
        OpenTelemetryMetricsSetup.builder(metricsRepository)
            .isTotalStats(isTotalStats())
            .setOtelEnabledOverride(!isStoreMetricsSuppressed())
            // set all base dimensions for this stats class and build
            .setStoreName(metricName)
            .setRequestType(requestType)
            // DVC reads are local; omit cluster so DVC-only entities don't need to declare clusterName dim.
            .setClusterName(
                ClientType.isDavinciClient(clientType) ? null : OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
            .build();

    this.emitOpenTelemetryMetrics = otelData.emitOpenTelemetryMetrics();
    this.otelRepository = otelData.getOtelRepository();
    this.baseDimensionsMap = otelData.getBaseDimensionsMap();
    this.baseAttributes = otelData.getBaseAttributes();
    this.currentClusterName = OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME;

    // QPS
    // requestSensor will be a derived metric in OTel
    requestSensor = registerSensor("request", requestRate);
    buildBasicClientOtelStats();

    // successRequestRatioSensor will be a derived metric in OTel
    successRequestRatioSensor =
        registerSensor(new TehutiUtils.SimpleRatioStat(healthyRequestRate, requestRate, "success_request_ratio"));

    successRequestKeyRatioSensor = registerSensor(
        new TehutiUtils.SimpleRatioStat(successRequestKeyCountRate, requestKeyCountRate, "success_request_key_ratio"));
  }

  /**
   * Builds (or rebuilds) the OTel metric state wrappers from the current values of
   * {@link #baseDimensionsMap} and {@link #baseAttributes}. Called from the constructor with
   * the initial snapshot, and from {@link #rebuildOtelStats()} after the snapshot has been
   * updated.
   */
  private void buildBasicClientOtelStats() {
    if (ClientType.isDavinciClient(clientType)) {
      healthyRequestMetricForDavinciClient = MetricEntityStateOneEnum.create(
          BasicClientMetricEntity.CALL_COUNT_DVC.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensor(sensorName, stats),
          BasicClientTehutiMetricName.HEALTHY_REQUEST,
          Collections.singletonList(healthyRequestRate),
          baseDimensionsMap,
          VeniceResponseStatusCategory.class);
      unhealthyRequestMetricForDavinciClient = MetricEntityStateOneEnum.create(
          BasicClientMetricEntity.CALL_COUNT_DVC.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensor(sensorName, stats),
          BasicClientTehutiMetricName.UNHEALTHY_REQUEST,
          Collections.singletonList(new OccurrenceRate()),
          baseDimensionsMap,
          VeniceResponseStatusCategory.class);

      // latency
      healthyLatencyMetricForDavinciClient = MetricEntityStateOneEnum.create(
          BasicClientMetricEntity.CALL_TIME_DVC.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensorWithDetailedPercentiles(sensorName, stats),
          BasicClientTehutiMetricName.HEALTHY_REQUEST_LATENCY,
          Arrays.asList(
              new Avg(),
              TehutiUtils.getPercentileStatForNetworkLatency(
                  getName(),
                  getFullMetricName(BasicClientTehutiMetricName.HEALTHY_REQUEST_LATENCY.getMetricName()))),
          baseDimensionsMap,
          VeniceResponseStatusCategory.class);
      unhealthyLatencyMetricForDavinciClient = MetricEntityStateOneEnum.create(
          BasicClientMetricEntity.CALL_TIME_DVC.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensorWithDetailedPercentiles(sensorName, stats),
          BasicClientTehutiMetricName.UNHEALTHY_REQUEST_LATENCY,
          Arrays.asList(
              new Avg(),
              TehutiUtils.getPercentileStatForNetworkLatency(
                  getName(),
                  getFullMetricName(BasicClientTehutiMetricName.UNHEALTHY_REQUEST_LATENCY.getMetricName()))),
          baseDimensionsMap,
          VeniceResponseStatusCategory.class);

      healthyRequestMetric = null;
      unhealthyRequestMetric = null;
      healthyLatencyMetric = null;
      unhealthyLatencyMetric = null;

      requestKeyCount = MetricEntityStateBase.create(
          BasicClientMetricEntity.REQUEST_KEY_COUNT_DVC.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensor(sensorName, stats),
          BasicClientTehutiMetricName.REQUEST_KEY_COUNT,
          Arrays.asList(requestKeyCountRate, new Avg(), new Max()),
          baseDimensionsMap,
          baseAttributes);
      successResponseKeyCount = MetricEntityStateBase.create(
          BasicClientMetricEntity.RESPONSE_KEY_COUNT_DVC.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensor(sensorName, stats),
          BasicClientTehutiMetricName.SUCCESS_REQUEST_KEY_COUNT,
          Arrays.asList(successRequestKeyCountRate, new Avg(), new Max()),
          baseDimensionsMap,
          baseAttributes);
    } else {
      healthyRequestMetric = MetricEntityStateThreeEnums.create(
          BasicClientMetricEntity.CALL_COUNT.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensor(sensorName, stats),
          BasicClientTehutiMetricName.HEALTHY_REQUEST,
          Collections.singletonList(healthyRequestRate),
          baseDimensionsMap,
          HttpResponseStatusEnum.class,
          HttpResponseStatusCodeCategory.class,
          VeniceResponseStatusCategory.class);
      unhealthyRequestMetric = MetricEntityStateThreeEnums.create(
          BasicClientMetricEntity.CALL_COUNT.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensor(sensorName, stats),
          BasicClientTehutiMetricName.UNHEALTHY_REQUEST,
          Collections.singletonList(new OccurrenceRate()),
          baseDimensionsMap,
          HttpResponseStatusEnum.class,
          HttpResponseStatusCodeCategory.class,
          VeniceResponseStatusCategory.class);
      // latency
      healthyLatencyMetric = MetricEntityStateFourEnums.create(
          BasicClientMetricEntity.CALL_TIME.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensorWithDetailedPercentiles(sensorName, stats),
          BasicClientTehutiMetricName.HEALTHY_REQUEST_LATENCY,
          Arrays.asList(
              new Avg(),
              TehutiUtils.getPercentileStatForNetworkLatency(
                  getName(),
                  getFullMetricName(BasicClientTehutiMetricName.HEALTHY_REQUEST_LATENCY.getMetricName()))),
          baseDimensionsMap,
          HttpResponseStatusEnum.class,
          HttpResponseStatusCodeCategory.class,
          VeniceResponseStatusCategory.class,
          VeniceRequestKeyCountBucket.class);
      unhealthyLatencyMetric = MetricEntityStateFourEnums.create(
          BasicClientMetricEntity.CALL_TIME.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensorWithDetailedPercentiles(sensorName, stats),
          BasicClientTehutiMetricName.UNHEALTHY_REQUEST_LATENCY,
          Arrays.asList(
              new Avg(),
              TehutiUtils.getPercentileStatForNetworkLatency(
                  getName(),
                  getFullMetricName(BasicClientTehutiMetricName.UNHEALTHY_REQUEST_LATENCY.getMetricName()))),
          baseDimensionsMap,
          HttpResponseStatusEnum.class,
          HttpResponseStatusCodeCategory.class,
          VeniceResponseStatusCategory.class,
          VeniceRequestKeyCountBucket.class);
      healthyRequestMetricForDavinciClient = null;
      unhealthyRequestMetricForDavinciClient = null;
      healthyLatencyMetricForDavinciClient = null;
      unhealthyLatencyMetricForDavinciClient = null;

      requestKeyCount = MetricEntityStateBase.create(
          BasicClientMetricEntity.REQUEST_KEY_COUNT.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensor(sensorName, stats),
          BasicClientTehutiMetricName.REQUEST_KEY_COUNT,
          Arrays.asList(requestKeyCountRate, new Avg(), new Max()),
          baseDimensionsMap,
          baseAttributes);
      successResponseKeyCount = MetricEntityStateBase.create(
          BasicClientMetricEntity.RESPONSE_KEY_COUNT.getMetricEntity(),
          otelRepository,
          (sensorName, stats) -> registerSensor(sensorName, stats),
          BasicClientTehutiMetricName.SUCCESS_REQUEST_KEY_COUNT,
          Arrays.asList(successRequestKeyCountRate, new Avg(), new Max()),
          baseDimensionsMap,
          baseAttributes);
    }
  }

  /**
   * Updates {@link #baseDimensionsMap} and {@link #baseAttributes} to carry the new cluster name
   * and rebuilds the OTel metric-state wrappers via {@link #rebuildOtelStats()}. Synchronized to
   * serialize concurrent updates from multiple migration triggers.
   */
  public synchronized void onClusterNameUpdated(String newClusterName) {
    if (!emitOpenTelemetryMetrics) {
      return; // No OTel state to rebuild; currentClusterName is only meaningful as the dedup key.
    }
    if (ClientType.isDavinciClient(clientType)) {
      return;
    }
    if (newClusterName == null || newClusterName.isEmpty()) {
      return;
    }
    if (Objects.equals(newClusterName, currentClusterName)) {
      return;
    }
    Map<VeniceMetricsDimensions, String> newBaseDimensionsMap = new HashMap<>(baseDimensionsMap);
    newBaseDimensionsMap.put(VENICE_CLUSTER_NAME, newClusterName);
    AttributeKey<String> clusterAttrKey = AttributeKey.stringKey(otelRepository.getDimensionName(VENICE_CLUSTER_NAME));
    Attributes newBaseAttributes = baseAttributes.toBuilder().put(clusterAttrKey, newClusterName).build();

    this.baseDimensionsMap = newBaseDimensionsMap;
    this.baseAttributes = newBaseAttributes;
    rebuildOtelStats();
    this.currentClusterName = newClusterName;
  }

  /**
   * Fans a cluster-name update out to a collection of stats.
   */
  public static void fanOutClusterNameUpdate(
      Iterable<? extends BasicClientStats> targets,
      String newClusterName,
      Logger logger) {
    if (newClusterName == null || newClusterName.isEmpty()) {
      return;
    }
    for (BasicClientStats stats: targets) {
      try {
        stats.onClusterNameUpdated(newClusterName);
      } catch (Exception e) {
        logger.error("BasicClientStats.onClusterNameUpdated threw for newClusterName={}", newClusterName, e);
      }
    }
  }

  /**
   * Rebuilds the {@link com.linkedin.venice.stats.metrics.MetricEntityState}-backed wrappers
   * whenever {@link #baseDimensionsMap} or {@link #baseAttributes} have been updated, so
   * subsequent emissions reflect the new dimension values.
   */
  @OverridingMethodsMustInvokeSuper
  protected void rebuildOtelStats() {
    buildBasicClientOtelStats();
  }

  private void recordRequest() {
    requestSensor.record();
  }

  /**
   * Records healthy request metrics, bucketing the {@code call_time} OTel metric by the
   * originally-requested key count (not the successful count).
   */
  public void emitHealthyRequestMetricsNonDavinciClient(double latency, int successfulKeyCount, int requestedKeyCount) {
    emitRequestMetricsNonDavinciClient(
        latency,
        getHealthyRequestHttpStatus(successfulKeyCount),
        requestedKeyCount,
        SUCCESS,
        healthyRequestMetric,
        healthyLatencyMetric);
  }

  public void emitUnhealthyRequestMetricsNonDavinciClient(double latency, int httpStatus, int requestedKeyCount) {
    emitRequestMetricsNonDavinciClient(
        latency,
        httpStatus,
        requestedKeyCount,
        FAIL,
        unhealthyRequestMetric,
        unhealthyLatencyMetric);
  }

  public void emitUnhealthyRequestMetricsNonDavinciClient(double latency, Throwable throwable, int requestedKeyCount) {
    emitUnhealthyRequestMetricsNonDavinciClient(latency, getUnhealthyRequestHttpStatus(throwable), requestedKeyCount);
  }

  private void emitRequestMetricsNonDavinciClient(
      double latency,
      int httpStatus,
      int requestedKeyCount,
      VeniceResponseStatusCategory veniceCategory,
      MetricEntityStateThreeEnums<HttpResponseStatusEnum, HttpResponseStatusCodeCategory, VeniceResponseStatusCategory> countMetric,
      MetricEntityStateFourEnums<HttpResponseStatusEnum, HttpResponseStatusCodeCategory, VeniceResponseStatusCategory, VeniceRequestKeyCountBucket> latencyMetric) {
    if (clientType.equals(ClientType.DAVINCI_CLIENT)) {
      return;
    }
    recordRequest();
    HttpResponseStatusEnum statusEnum = transformIntToHttpResponseStatusEnum(httpStatus);
    HttpResponseStatusCodeCategory httpCategory = getVeniceHttpResponseStatusCodeCategory(httpStatus);
    countMetric.record(1, statusEnum, httpCategory, veniceCategory);
    latencyMetric.record(
        latency,
        statusEnum,
        httpCategory,
        veniceCategory,
        VeniceRequestKeyCountBucket.fromKeyCount(requestedKeyCount));
  }

  public void emitHealthyRequestMetricsForDavinciClient(double latency) {
    if (clientType.equals(ClientType.DAVINCI_CLIENT)) {
      recordRequest();
      healthyRequestMetricForDavinciClient.record(1, SUCCESS);
      healthyLatencyMetricForDavinciClient.record(latency, SUCCESS);
    }
  }

  public void emitUnhealthyRequestMetricsForDavinciClient(double latency) {
    if (clientType.equals(ClientType.DAVINCI_CLIENT)) {
      recordRequest();
      unhealthyRequestMetricForDavinciClient.record(1, FAIL);
      unhealthyLatencyMetricForDavinciClient.record(latency, FAIL);
    }
  }

  public void recordRequestKeyCount(int keyCount) {
    requestKeyCount.record(keyCount);
  }

  public void recordResponseKeyCount(int keyCount) {
    successResponseKeyCount.record(keyCount);
  }

  protected final Rate getRequestRate() {
    return requestRate;
  }

  protected final Rate getSuccessRequestKeyCountRate() {
    return successRequestKeyCountRate;
  }

  /**
   * Get the HTTP status code for healthy requests based on the number of successful keys
   * as both null and valid values are considered healthy in Venice.
   *
   * @param numSuccessfulKeys
   * @return {@link HttpStatus}
   */
  public static int getHealthyRequestHttpStatus(int numSuccessfulKeys) {
    return numSuccessfulKeys > 0 ? SC_OK : SC_NOT_FOUND;
  }

  /**
   * Get the number of successful keys from the value.
   * @param value
   * @return The number of successful keys.
   */
  public static int getSuccessfulKeyCount(Object value) {
    if (value instanceof Map) {
      return ((Map) value).size();
    }
    return (value != null) ? 1 : 0;
  }

  /**
   * Get the HTTP status code for unhealthy requests based on the throwable.
   *
   * @param throwable
   * @return {@link HttpStatus}
   */
  public static int getUnhealthyRequestHttpStatus(Throwable throwable) {
    if (throwable instanceof VeniceClientHttpException) {
      VeniceClientHttpException httpException = (VeniceClientHttpException) throwable;
      return httpException.getHttpStatus();
    } else {
      return HttpStatus.SC_INTERNAL_SERVER_ERROR;
    }
  }

  protected Attributes getBaseAttributes() {
    return baseAttributes;
  }

  protected boolean emitOpenTelemetryMetrics() {
    return emitOpenTelemetryMetrics;
  }

  /**
   * Metric names for tehuti metrics used in this class.
   */
  public enum BasicClientTehutiMetricName implements TehutiMetricNameEnum {
    HEALTHY_REQUEST, UNHEALTHY_REQUEST, HEALTHY_REQUEST_LATENCY, UNHEALTHY_REQUEST_LATENCY, REQUEST_KEY_COUNT,
    SUCCESS_REQUEST_KEY_COUNT
  }

  public enum BasicClientMetricEntity implements ModuleMetricEntityInterface {
    /**
     * Count of all requests during response handling along with response codes
     */
    CALL_COUNT(
        MetricType.COUNTER, MetricUnit.NUMBER,
        "Count of all requests during response handling along with response codes",
        setOf(
            VENICE_STORE_NAME,
            VENICE_CLUSTER_NAME,
            VENICE_REQUEST_METHOD,
            HTTP_RESPONSE_STATUS_CODE,
            HTTP_RESPONSE_STATUS_CODE_CATEGORY,
            VENICE_RESPONSE_STATUS_CODE_CATEGORY)
    ),
    /**
     * Latency based on all responses
     */
    CALL_TIME(
        MetricType.HISTOGRAM, MetricUnit.MILLISECOND, "Latency based on all responses",
        setOf(
            VENICE_STORE_NAME,
            VENICE_CLUSTER_NAME,
            VENICE_REQUEST_METHOD,
            HTTP_RESPONSE_STATUS_CODE,
            HTTP_RESPONSE_STATUS_CODE_CATEGORY,
            VENICE_RESPONSE_STATUS_CODE_CATEGORY,
            VENICE_REQUEST_KEY_COUNT_BUCKET)
    ),
    /**
     * Count of keys for venice client request and response.
     */
    REQUEST_KEY_COUNT(
        "request.key_count", MetricType.HISTOGRAM, MetricUnit.NUMBER, "Count of keys for venice client request",
        setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)
    ),

    RESPONSE_KEY_COUNT(
        "response.key_count", MetricType.HISTOGRAM, MetricUnit.NUMBER, "Count of keys for venice client response",
        setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)
    ),
    /**
     * Count of all DaVinci requests: as DaVinci is local reads, we do not track HTTP response codes
     * or the Venice cluster (DaVinci has no Venice cluster routing target).
     * Keeps the same metric name {@code call_count} across all clients for consistency.
     */
    CALL_COUNT_DVC(
        CALL_COUNT.name().toLowerCase(), MetricType.COUNTER, MetricUnit.NUMBER, "Count of all DaVinci Client requests",
        setOf(VENICE_STORE_NAME, VENICE_REQUEST_METHOD, VENICE_RESPONSE_STATUS_CODE_CATEGORY)
    ),
    /**
     * Latency for all DaVinci Client responses. Same dimension rationale as {@link #CALL_COUNT_DVC}.
     */
    CALL_TIME_DVC(
        CALL_TIME.name().toLowerCase(), MetricType.HISTOGRAM, MetricUnit.MILLISECOND,
        "Latency for all DaVinci Client responses",
        setOf(VENICE_STORE_NAME, VENICE_REQUEST_METHOD, VENICE_RESPONSE_STATUS_CODE_CATEGORY)
    ),
    /**
     * Count of keys for DaVinci client request: same metric name as {@link #REQUEST_KEY_COUNT}
     * but without the cluster dimension, since DaVinci reads are local.
     */
    REQUEST_KEY_COUNT_DVC(
        "request.key_count", MetricType.HISTOGRAM, MetricUnit.NUMBER, "Count of keys for DaVinci client request",
        setOf(VENICE_STORE_NAME, VENICE_REQUEST_METHOD)
    ),
    /**
     * Count of keys for DaVinci client response: same metric name as {@link #RESPONSE_KEY_COUNT}
     * but without the cluster dimension, since DaVinci reads are local.
     */
    RESPONSE_KEY_COUNT_DVC(
        "response.key_count", MetricType.HISTOGRAM, MetricUnit.NUMBER, "Count of keys for DaVinci client response",
        setOf(VENICE_STORE_NAME, VENICE_REQUEST_METHOD)
    );

    private final MetricEntity metricEntity;

    BasicClientMetricEntity(
        MetricType metricType,
        MetricUnit unit,
        String description,
        Set<VeniceMetricsDimensions> dimensions) {
      this.metricEntity = new MetricEntity(this.name().toLowerCase(), metricType, unit, description, dimensions);
    }

    BasicClientMetricEntity(
        String metricName,
        MetricType metricType,
        MetricUnit unit,
        String description,
        Set<VeniceMetricsDimensions> dimensions) {
      this.metricEntity = new MetricEntity(metricName, metricType, unit, description, dimensions);
    }

    @Override
    public MetricEntity getMetricEntity() {
      return metricEntity;
    }
  }
}
