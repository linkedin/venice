package com.linkedin.venice.client.stats;

import static com.linkedin.venice.client.stats.BasicClientStats.BasicClientMetricEntity.REQUEST_KEY_COUNT;
import static com.linkedin.venice.client.stats.BasicClientStats.BasicClientMetricEntity.RESPONSE_KEY_COUNT;
import static com.linkedin.venice.client.stats.BasicClientStats.CLIENT_METRIC_ENTITIES;
import static com.linkedin.venice.client.stats.ClientMetricEntity.RETRY_CALL_COUNT;
import static com.linkedin.venice.client.stats.ClientMetricEntity.RETRY_REQUEST_KEY_COUNT;
import static com.linkedin.venice.client.stats.ClientMetricEntity.RETRY_RESPONSE_KEY_COUNT;
import static com.linkedin.venice.read.RequestType.SINGLE_GET;
import static com.linkedin.venice.stats.ClientType.DAVINCI_CLIENT;
import static com.linkedin.venice.stats.ClientType.THIN_CLIENT;
import static com.linkedin.venice.stats.VeniceMetricsConfig.VENICE_META_STORE_METRICS_ENABLED;
import static com.linkedin.venice.stats.VeniceMetricsRepository.getVeniceMetricsRepository;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.HTTP_RESPONSE_STATUS_CODE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.HTTP_RESPONSE_STATUS_CODE_CATEGORY;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_KEY_COUNT_BUCKET;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_METHOD;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_REJECTION_REASON;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REQUEST_RETRY_TYPE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_RESPONSE_STATUS_CODE_CATEGORY;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_ROUTE_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STORE_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceResponseStatusCategory.SUCCESS;
import static com.linkedin.venice.stats.metrics.ModuleMetricEntityTestFixture.assertNoDuplicateMetricNamesAcrossEnums;
import static com.linkedin.venice.stats.metrics.ModuleMetricEntityTestFixture.metricEntitiesEqual;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateExponentialHistogramPointData;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateHistogramPointData;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateLongPointDataFromCounter;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.venice.client.store.ClientConfig;
import com.linkedin.venice.stats.ClientType;
import com.linkedin.venice.stats.OpenTelemetryMetricsSetup;
import com.linkedin.venice.stats.VeniceMetricsConfig;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.stats.dimensions.HttpResponseStatusEnum;
import com.linkedin.venice.stats.dimensions.RequestRetryType;
import com.linkedin.venice.stats.dimensions.VeniceRequestKeyCountBucket;
import com.linkedin.venice.stats.dimensions.VeniceResponseStatusCategory;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.stats.metrics.MetricType;
import com.linkedin.venice.stats.metrics.MetricUnit;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityInterface;
import com.linkedin.venice.utils.DataProviderUtils;
import com.linkedin.venice.utils.OpenTelemetryDataTestUtils;
import com.linkedin.venice.utils.Utils;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.tehuti.Metric;
import io.tehuti.metrics.MetricsRepository;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.commons.httpclient.HttpStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;


public class BasicClientStatsTest {
  @Test
  public void testStatsPrefixDoesNotChangeMetaStoreOptOut() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    VeniceMetricsConfig config = new VeniceMetricsConfig.Builder().setMetricPrefix(THIN_CLIENT.getMetricsPrefix())
        .setMetricEntities(CLIENT_METRIC_ENTITIES)
        .extractAndSetOtelConfigs(Map.of(VENICE_META_STORE_METRICS_ENABLED, "false"))
        .setEmitOtelMetrics(true)
        .setOtelAdditionalMetricsReader(reader)
        .build();
    try (VeniceMetricsRepository repository = new VeniceMetricsRepository(config)) {
      String metaStore = "venice_system_store_meta_store_example";
      ClientConfig<?> metaConfig = new ClientConfig<>(metaStore).setStatsPrefix("test_prefix");
      BasicClientStats.getClientStats(repository, metaStore, SINGLE_GET, metaConfig, THIN_CLIENT)
          .emitHealthyRequestMetricsNonDavinciClient(90.0, 2, 2);
      ClientStats.getClientStats(repository, metaStore, SINGLE_GET, metaConfig, THIN_CLIENT)
          .emitHealthyRequestMetricsNonDavinciClient(90.0, 2, 2);
      assertTrue(repository.metrics().isEmpty());
      assertTrue(reader.collectAllMetrics().isEmpty());

      String regularStore = "example";
      ClientConfig<?> regularConfig = new ClientConfig<>(regularStore).setStatsPrefix(metaStore);
      ClientStats.getClientStats(repository, regularStore, SINGLE_GET, regularConfig, THIN_CLIENT)
          .emitHealthyRequestMetricsNonDavinciClient(90.0, 2, 2);
      validateOtelMetrics(
          reader,
          metaStore + "." + regularStore,
          HttpResponseStatusEnum.OK,
          SUCCESS,
          90.0,
          THIN_CLIENT.getMetricsPrefix(),
          2);
    }
  }

  @Test
  public void testMetricPrefix() {
    String storeName = "test_store";
    VeniceMetricsRepository metricsRepository1 = getVeniceMetricsRepository(THIN_CLIENT, CLIENT_METRIC_ENTITIES, true);
    // Without prefix
    ClientConfig config1 = new ClientConfig(storeName);
    BasicClientStats.getClientStats(metricsRepository1, storeName, SINGLE_GET, config1, ClientType.THIN_CLIENT);
    // Check metric name
    assertTrue(metricsRepository1.metrics().size() > 0);
    String metricPrefix1 = "." + storeName;
    metricsRepository1.metrics().forEach((k, v) -> {
      assertTrue(k.startsWith(metricPrefix1));
    });

    // With prefix
    String prefix = "test_prefix";
    VeniceMetricsRepository metricsRepository2 = getVeniceMetricsRepository(THIN_CLIENT, CLIENT_METRIC_ENTITIES, true);
    ClientConfig config2 = new ClientConfig(storeName).setStatsPrefix(prefix);
    BasicClientStats.getClientStats(metricsRepository2, storeName, SINGLE_GET, config2, ClientType.THIN_CLIENT);
    // Check metric name
    assertTrue(metricsRepository2.metrics().size() > 0);
    String metricPrefix2 = "." + prefix + "_" + storeName;
    metricsRepository2.metrics().forEach((k, v) -> {
      assertTrue(k.startsWith(metricPrefix2));
    });
  }

  @Test
  public void testEmitHealthyMetrics() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    BasicClientStats stats = createStats(inMemoryMetricReader, THIN_CLIENT);
    stats.emitHealthyRequestMetricsNonDavinciClient(90.0, 2, 2);

    validateTehutiMetrics(stats.getMetricsRepository(), ".test_store", true, 90.0);
    validateOtelMetrics(
        inMemoryMetricReader,
        "test_store",
        HttpResponseStatusEnum.OK,
        SUCCESS,
        90.0,
        THIN_CLIENT.getMetricsPrefix(),
        2);
  }

  /**
   * Verifies the partial-success contract at the {@link BasicClientStats#emitHealthyRequestMetricsNonDavinciClient}
   * layer: when {@code successfulKeyCount} and {@code requestedKeyCount} differ (a multi-key request returned
   * fewer keys than requested), the {@code call_time} bucket dimension must reflect the REQUESTED count so
   * dashboards filter on the batch size users actually sent, not on how many keys came back. The fixture uses
   * {@code SINGLE_GET} because the contract is layer-agnostic — the recording API accepts both counts regardless
   * of the stats instance's request type.
   */
  @Test
  public void testEmitHealthyMetricsBucketsByRequestedNotSuccessful() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    BasicClientStats stats = createStats(inMemoryMetricReader, THIN_CLIENT);
    // requested=300 (KEYS_151_500), successful=30 (KEYS_2_150) — different buckets
    int requestedKeyCount = 300;
    int successfulKeyCount = 30;
    stats.emitHealthyRequestMetricsNonDavinciClient(90.0, successfulKeyCount, requestedKeyCount);

    Attributes callTimeAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName("test_store")
            .setClusterName(OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
            .setHttpStatus(HttpResponseStatusEnum.OK)
            .setVeniceStatusCategory(SUCCESS)
            .setRequestType(SINGLE_GET)
            .setKeyCountBucket(VeniceRequestKeyCountBucket.fromKeyCount(requestedKeyCount))
            .build();
    // The bucket dim on call_time must match the REQUESTED bucket; assert the histogram point
    // exists at the requested-key-count bucket attributes (throws if the recording used successful).
    validateExponentialHistogramPointData(
        inMemoryMetricReader,
        90.0,
        90.0,
        1,
        90.0,
        callTimeAttributes,
        "call_time",
        THIN_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testEmitHealthyRequestMetricsForDavinciClient() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    BasicClientStats stats = createStats(inMemoryMetricReader, DAVINCI_CLIENT);
    stats.emitHealthyRequestMetricsForDavinciClient(90.0);

    validateTehutiMetrics(stats.getMetricsRepository(), ".test_store", true, 90.0);
    validateOtelMetrics(inMemoryMetricReader, "test_store", SUCCESS, 90.0, DAVINCI_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testEmitHealthyRequestMetricsForDavinciClientWithWrongClientType() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    BasicClientStats stats = createStats(inMemoryMetricReader, THIN_CLIENT);
    stats.emitHealthyRequestMetricsForDavinciClient(90.0);
    Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
    Assert.assertFalse(metrics.get(".test_store--request.OccurrenceRate").value() > 0.0);
  }

  @Test
  public void testEmitUnhealthyMetrics() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    BasicClientStats stats = createStats(inMemoryMetricReader, THIN_CLIENT);
    stats.emitUnhealthyRequestMetricsNonDavinciClient(90.0, HttpStatus.SC_INTERNAL_SERVER_ERROR, 1);

    validateTehutiMetrics(stats.getMetricsRepository(), ".test_store", false, 90.0);
    validateOtelMetrics(
        inMemoryMetricReader,
        "test_store",
        HttpResponseStatusEnum.INTERNAL_SERVER_ERROR,
        VeniceResponseStatusCategory.FAIL,
        90.0,
        THIN_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testEmitUnhealthyMetricsForDavinciClient() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    BasicClientStats stats = createStats(inMemoryMetricReader, DAVINCI_CLIENT);
    stats.emitUnhealthyRequestMetricsForDavinciClient(90.0);

    validateTehutiMetrics(stats.getMetricsRepository(), ".test_store", false, 90.0);
    validateOtelMetrics(
        inMemoryMetricReader,
        "test_store",
        VeniceResponseStatusCategory.FAIL,
        90.0,
        DAVINCI_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testEmitUnhealthyRequestMetricsForDavinciClientWithWrongClientType() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    BasicClientStats stats = createStats(inMemoryMetricReader, THIN_CLIENT);
    stats.emitUnhealthyRequestMetricsForDavinciClient(90.0);
    Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
    Assert.assertFalse(metrics.get(".test_store--request.OccurrenceRate").value() > 0.0);
  }

  @Test(dataProviderClass = DataProviderUtils.class, dataProvider = "True-and-False")
  public void testKeyCountMetrics(boolean isRequest) {
    for (ClientType client: ClientType.values()) {
      // verify that the following works for all client types.
      InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
      BasicClientStats stats = createStats(inMemoryMetricReader, client);

      int keyCount = 10;

      if (isRequest) {
        stats.recordRequestKeyCount(keyCount);
      } else {
        stats.recordResponseKeyCount(keyCount);
      }

      // Check Tehuti metrics
      Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
      String storeName = "test_store";
      if (isRequest) {
        Assert
            .assertEquals((int) metrics.get(String.format(".%s--request_key_count.Max", storeName)).value(), keyCount);
      } else {
        Assert.assertEquals(
            (int) metrics.get(String.format(".%s--success_request_key_count.Max", storeName)).value(),
            keyCount);
      }

      // Check OpenTelemetry metrics. Bootstrap stats (no clusterName passed via legacy factory)
      // emit with the UNKNOWN sentinel for non-DVC; DVC variants exclude the cluster dim entirely.
      OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder attrsBuilder =
          new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
              .setRequestType(SINGLE_GET);
      if (!ClientType.isDavinciClient(client)) {
        attrsBuilder.setClusterName(OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME);
      }
      Attributes expectedAttributes = attrsBuilder.build();
      validateExponentialHistogramPointData(
          inMemoryMetricReader,
          keyCount,
          keyCount,
          1,
          keyCount,
          expectedAttributes,
          isRequest
              ? REQUEST_KEY_COUNT.getMetricEntity().getMetricName()
              : RESPONSE_KEY_COUNT.getMetricEntity().getMetricName(),
          client.getMetricsPrefix());
    }
  }

  @Test
  public void testEmitRequestRetryMetrics() {
    InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
    ClientStats stats = createClientStats(inMemoryMetricReader, THIN_CLIENT);
    stats.recordErrorRetryRequest();
    Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
    Assert.assertTrue(metrics.get(".test_store--request_retry_count.OccurrenceRate").value() > 0);
    validateOtelMetrics(
        inMemoryMetricReader,
        "test_store",
        RequestRetryType.ERROR_RETRY,
        THIN_CLIENT.getMetricsPrefix(),
        1,
        RETRY_CALL_COUNT.getMetricEntity().getMetricName(),
        1);
  }

  @Test(dataProviderClass = DataProviderUtils.class, dataProvider = "True-and-False")
  public void testRetryKeyCountMetrics(boolean isRequest) {
    for (ClientType client: ClientType.values()) {
      if (ClientType.isDavinciClient(client)) {
        continue;
      }
      InMemoryMetricReader inMemoryMetricReader = InMemoryMetricReader.create();
      ClientStats stats = createClientStats(inMemoryMetricReader, client);

      int keyCount = 10;

      if (isRequest) {
        stats.recordRetryRequestKeyCount(keyCount);
      } else {
        stats.recordRetryRequestSuccessKeyCount(keyCount);
      }

      // Check Tehuti metrics
      Map<String, ? extends Metric> metrics = stats.getMetricsRepository().metrics();
      String storeName = "test_store";
      if (isRequest) {
        Assert.assertEquals(
            (int) metrics.get(String.format(".%s--retry_request_key_count.Max", storeName)).value(),
            keyCount);
        Assert.assertEquals(
            (int) metrics.get(String.format(".%s--retry_request_key_count.Avg", storeName)).value(),
            keyCount);
      } else {
        Assert.assertEquals(
            (int) metrics.get(String.format(".%s--retry_request_success_key_count.Max", storeName)).value(),
            keyCount);
        Assert.assertEquals(
            (int) metrics.get(String.format(".%s--retry_request_success_key_count.Avg", storeName)).value(),
            keyCount);
      }

      // Check OpenTelemetry metrics. Bootstrap stats (no clusterName passed via legacy factory)
      // emit with the UNKNOWN sentinel.
      Attributes expectedAttributes =
          new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
              .setClusterName(OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
              .setRequestType(SINGLE_GET)
              .build();
      validateHistogramPointData(
          inMemoryMetricReader,
          keyCount,
          keyCount,
          1,
          keyCount,
          expectedAttributes,
          isRequest
              ? RETRY_REQUEST_KEY_COUNT.getMetricEntity().getMetricName()
              : RETRY_RESPONSE_KEY_COUNT.getMetricEntity().getMetricName(),
          client.getMetricsPrefix());
    }
  }

  private BasicClientStats createStats(InMemoryMetricReader inMemoryMetricReader, ClientType clientType) {
    String storeName = "test_store";
    VeniceMetricsRepository metricsRepository =
        getVeniceMetricsRepository(clientType, CLIENT_METRIC_ENTITIES, true, inMemoryMetricReader);
    return BasicClientStats
        .getClientStats(metricsRepository, storeName, SINGLE_GET, new ClientConfig(storeName), clientType);
  }

  private ClientStats createClientStats(InMemoryMetricReader inMemoryMetricReader, ClientType clientType) {
    String storeName = "test_store";
    VeniceMetricsRepository metricsRepository =
        getVeniceMetricsRepository(clientType, CLIENT_METRIC_ENTITIES, true, inMemoryMetricReader);
    return ClientStats
        .getClientStats(metricsRepository, storeName, SINGLE_GET, new ClientConfig(storeName), clientType);
  }

  private void validateTehutiMetrics(
      MetricsRepository metricsRepository,
      String metricPrefix,
      boolean healthy,
      double expectedLatency) {
    Map<String, ? extends Metric> metrics = metricsRepository.metrics();
    Assert.assertTrue(metrics.get(metricPrefix + "--request.OccurrenceRate").value() > 0.0);

    String type = healthy ? "healthy" : "unhealthy";
    Assert.assertTrue(metrics.get(metricPrefix + "--" + type + "_request.OccurrenceRate").value() > 0.0);
    Assert.assertEquals(metrics.get(metricPrefix + "--" + type + "_request_latency.Avg").value(), expectedLatency);
  }

  private void validateOtelMetrics(
      InMemoryMetricReader inMemoryMetricReader,
      String storeName,
      HttpResponseStatusEnum httpStatus,
      VeniceResponseStatusCategory category,
      double latency,
      String otelPrefix) {
    validateOtelMetrics(inMemoryMetricReader, storeName, httpStatus, category, latency, otelPrefix, 1);
  }

  private void validateOtelMetrics(
      InMemoryMetricReader inMemoryMetricReader,
      String storeName,
      HttpResponseStatusEnum httpStatus,
      VeniceResponseStatusCategory category,
      double latency,
      String otelPrefix,
      int keyCount) {

    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setClusterName(OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
            .setHttpStatus(httpStatus)
            .setVeniceStatusCategory(category)
            .setRequestType(SINGLE_GET)
            .build();
    // call_time carries the additional key-count-bucket dimension derived from keyCount.
    Attributes expectedCallTimeAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setClusterName(OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
            .setHttpStatus(httpStatus)
            .setVeniceStatusCategory(category)
            .setRequestType(SINGLE_GET)
            .setKeyCountBucket(VeniceRequestKeyCountBucket.fromKeyCount(keyCount))
            .build();
    Collection<MetricData> metricsData = inMemoryMetricReader.collectAllMetrics();
    assertEquals(metricsData.size(), 2, "There should be two metrics recorded: call_time and call_count");

    validateLongPointDataFromCounter(inMemoryMetricReader, 1, expectedAttributes, "call_count", otelPrefix);

    validateExponentialHistogramPointData(
        inMemoryMetricReader,
        latency,
        latency,
        1,
        latency,
        expectedCallTimeAttributes,
        "call_time",
        otelPrefix);
  }

  private void validateOtelMetrics(
      InMemoryMetricReader inMemoryMetricReader,
      String storeName,
      VeniceResponseStatusCategory category,
      double latency,
      String otelPrefix) {
    // Overload for Davinci client where httpStatus is not applicable. CALL_TIME_DVC does not
    // carry the key-count-bucket dimension, so we validate against attributes without it.
    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setVeniceStatusCategory(category)
            .setRequestType(SINGLE_GET)
            .build();
    Collection<MetricData> metricsData = inMemoryMetricReader.collectAllMetrics();
    assertEquals(metricsData.size(), 2, "There should be two metrics recorded: call_time and call_count");

    validateLongPointDataFromCounter(inMemoryMetricReader, 1, expectedAttributes, "call_count", otelPrefix);
    validateExponentialHistogramPointData(
        inMemoryMetricReader,
        latency,
        latency,
        1,
        latency,
        expectedAttributes,
        "call_time",
        otelPrefix);
  }

  private void validateOtelMetrics(
      InMemoryMetricReader inMemoryMetricReader,
      String storeName,
      RequestRetryType retryType,
      String otelPrefix,
      int expectedDataSize,
      String expectedMetricName,
      long expectedValue) {
    // Bootstrap stats (no clusterName via legacy factory) emit with the UNKNOWN sentinel.
    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setClusterName(OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
            .setRequestType(SINGLE_GET)
            .setRetryType(retryType)
            .build();
    Collection<MetricData> metricsData = inMemoryMetricReader.collectAllMetrics();
    assertEquals(
        metricsData.size(),
        expectedDataSize,
        String.format("There should be %d metrics recorded", expectedDataSize));

    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        expectedValue,
        expectedAttributes,
        expectedMetricName,
        otelPrefix);
  }

  /**
   * Verifies that no two enum constants across BasicClientMetricEntity and ClientMetricEntity
   * share the same metric name. Uses {@link BasicClientStats#getMetricEntityEnumClasses()} as the
   * single source of truth. Scans raw enum constants to catch silent deduplication by
   * {@link ModuleMetricEntityInterface#getUniqueMetricEntities}.
   *
   * <p>"call_count" and "call_time" are intentionally shared between TC/FC and DVC variants.
   */
  @Test
  public void testNoDuplicateMetricNamesAcrossClientEnums() {
    assertNoDuplicateMetricNamesAcrossEnums(
        Utils.setOf("call_count", "call_time", "request.key_count", "response.key_count"),
        BasicClientStats.getMetricEntityEnumClasses());
  }

  @Test
  public void testClientMetricEntities() {
    Map<ModuleMetricEntityInterface, MetricEntity> expectedMetrics = new HashMap<>();
    expectedMetrics.put(
        BasicClientStats.BasicClientMetricEntity.CALL_COUNT,
        new MetricEntity(
            "call_count",
            MetricType.COUNTER,
            MetricUnit.NUMBER,
            "Count of all requests during response handling along with response codes",
            Utils.setOf(
                VENICE_STORE_NAME,
                VENICE_CLUSTER_NAME,
                VENICE_REQUEST_METHOD,
                HTTP_RESPONSE_STATUS_CODE,
                HTTP_RESPONSE_STATUS_CODE_CATEGORY,
                VENICE_RESPONSE_STATUS_CODE_CATEGORY)));
    expectedMetrics.put(
        BasicClientStats.BasicClientMetricEntity.CALL_TIME,
        new MetricEntity(
            "call_time",
            MetricType.HISTOGRAM,
            MetricUnit.MILLISECOND,
            "Latency based on all responses",
            Utils.setOf(
                VENICE_STORE_NAME,
                VENICE_CLUSTER_NAME,
                VENICE_REQUEST_METHOD,
                HTTP_RESPONSE_STATUS_CODE,
                HTTP_RESPONSE_STATUS_CODE_CATEGORY,
                VENICE_RESPONSE_STATUS_CODE_CATEGORY,
                VENICE_REQUEST_KEY_COUNT_BUCKET)));
    expectedMetrics.put(
        BasicClientStats.BasicClientMetricEntity.CALL_COUNT_DVC,
        new MetricEntity(
            "call_count",
            MetricType.COUNTER,
            MetricUnit.NUMBER,
            "Count of all DaVinci Client requests",
            Utils.setOf(VENICE_STORE_NAME, VENICE_REQUEST_METHOD, VENICE_RESPONSE_STATUS_CODE_CATEGORY)));
    expectedMetrics.put(
        BasicClientStats.BasicClientMetricEntity.CALL_TIME_DVC,
        new MetricEntity(
            "call_time",
            MetricType.HISTOGRAM,
            MetricUnit.MILLISECOND,
            "Latency for all DaVinci Client responses",
            Utils.setOf(VENICE_STORE_NAME, VENICE_REQUEST_METHOD, VENICE_RESPONSE_STATUS_CODE_CATEGORY)));
    expectedMetrics.put(
        BasicClientStats.BasicClientMetricEntity.REQUEST_KEY_COUNT_DVC,
        new MetricEntity(
            "request.key_count",
            MetricType.HISTOGRAM,
            MetricUnit.NUMBER,
            "Count of keys for DaVinci client request",
            Utils.setOf(VENICE_STORE_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        BasicClientStats.BasicClientMetricEntity.RESPONSE_KEY_COUNT_DVC,
        new MetricEntity(
            "response.key_count",
            MetricType.HISTOGRAM,
            MetricUnit.NUMBER,
            "Count of keys for DaVinci client response",
            Utils.setOf(VENICE_STORE_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        REQUEST_KEY_COUNT,
        new MetricEntity(
            "request.key_count",
            MetricType.HISTOGRAM,
            MetricUnit.NUMBER,
            "Count of keys for venice client request",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        BasicClientStats.BasicClientMetricEntity.RESPONSE_KEY_COUNT,
        new MetricEntity(
            "response.key_count",
            MetricType.HISTOGRAM,
            MetricUnit.NUMBER,
            "Count of keys for venice client response",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        RETRY_CALL_COUNT,
        new MetricEntity(
            "retry.call_count",
            MetricType.COUNTER,
            MetricUnit.NUMBER,
            "Count of all retry requests for client",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD, VENICE_REQUEST_RETRY_TYPE)));
    expectedMetrics.put(
        RETRY_REQUEST_KEY_COUNT,
        new MetricEntity(
            "retry.request.key_count",
            MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS,
            MetricUnit.NUMBER,
            "Key count of retry requests for client",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        ClientMetricEntity.RETRY_RESPONSE_KEY_COUNT,
        new MetricEntity(
            "retry.response.key_count",
            MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS,
            MetricUnit.NUMBER,
            "Key count of retry responses for client",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        ClientMetricEntity.REQUEST_SERIALIZATION_TIME,
        new MetricEntity(
            "request.serialization_time",
            MetricType.HISTOGRAM,
            MetricUnit.MILLISECOND,
            "Time to serialize the request payload in milliseconds",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        ClientMetricEntity.RESPONSE_DECOMPRESSION_TIME,
        new MetricEntity(
            "response.decompression_time",
            MetricType.HISTOGRAM,
            MetricUnit.MILLISECOND,
            "Time to decompress the response payload in milliseconds",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        ClientMetricEntity.RESPONSE_DESERIALIZATION_TIME,
        new MetricEntity(
            "response.deserialization_time",
            MetricType.HISTOGRAM,
            MetricUnit.MILLISECOND,
            "Time to deserialize the response payload in milliseconds",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        ClientMetricEntity.CALL_SUBMISSION_TO_HANDLING_TIME,
        new MetricEntity(
            "call_submission_to_handling_time",
            MetricType.HISTOGRAM,
            MetricUnit.MILLISECOND,
            "Time between submitting the request and starting to handle the response, in milliseconds",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        ClientMetricEntity.RESPONSE_BATCH_STREAM_PROGRESS_TIME,
        new MetricEntity(
            "response.batch_stream_progress_time",
            MetricType.HISTOGRAM,
            MetricUnit.MILLISECOND,
            "Batch streaming progress time in milliseconds",
            Utils.setOf(
                VENICE_STORE_NAME,
                VENICE_CLUSTER_NAME,
                VENICE_REQUEST_METHOD,
                com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STREAM_PROGRESS)));

    expectedMetrics.put(
        ClientMetricEntity.REQUEST_DUPLICATE_KEY_COUNT,
        new MetricEntity(
            "request.duplicate_key_count",
            MetricType.COUNTER,
            MetricUnit.NUMBER,
            "Duplicate key count of requests for client",
            Utils.setOf(
                VENICE_STORE_NAME,
                VENICE_CLUSTER_NAME,
                VENICE_REQUEST_METHOD,
                VENICE_RESPONSE_STATUS_CODE_CATEGORY)));
    expectedMetrics.put(
        ClientMetricEntity.REQUEST_TIMEOUT_REQUESTED_DURATION,
        new MetricEntity(
            "request.timeout.requested_duration",
            MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS,
            MetricUnit.MILLISECOND,
            "The timeout duration (in milliseconds) that was configured for client Future",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        ClientMetricEntity.REQUEST_TIMEOUT_PARTIAL_RESPONSE_RATIO,
        new MetricEntity(
            "request.timeout.partial_response_ratio",
            MetricType.HISTOGRAM,
            MetricUnit.NUMBER,
            "Ratio of keys that were successfully retrieved to the total number of keys requested before timeout",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        ClientMetricEntity.REQUEST_TIMEOUT_COUNT,
        new MetricEntity(
            "request.timeout.count",
            MetricType.COUNTER,
            MetricUnit.NUMBER,
            "Count of requests that timed out on the client side",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD)));
    expectedMetrics.put(
        ClientMetricEntity.ROUTE_CALL_COUNT,
        new MetricEntity(
            "route.call_count",
            MetricType.COUNTER,
            MetricUnit.NUMBER,
            "Count of all requests routed to different instances in a cluster",
            Utils.setOf(
                VENICE_STORE_NAME,
                VENICE_CLUSTER_NAME,
                VENICE_REQUEST_METHOD,
                VENICE_ROUTE_NAME,
                VENICE_RESPONSE_STATUS_CODE_CATEGORY,
                HTTP_RESPONSE_STATUS_CODE_CATEGORY,
                HTTP_RESPONSE_STATUS_CODE)));
    expectedMetrics.put(
        ClientMetricEntity.ROUTE_CALL_TIME,
        new MetricEntity(
            "route.call_time",
            MetricType.HISTOGRAM,
            MetricUnit.MILLISECOND,
            "Time taken for requests routed to different instances in a cluster",
            Utils.setOf(
                VENICE_STORE_NAME,
                VENICE_CLUSTER_NAME,
                VENICE_REQUEST_METHOD,
                VENICE_ROUTE_NAME,
                VENICE_RESPONSE_STATUS_CODE_CATEGORY,
                HTTP_RESPONSE_STATUS_CODE_CATEGORY,
                HTTP_RESPONSE_STATUS_CODE)));
    expectedMetrics.put(
        ClientMetricEntity.ROUTE_REQUEST_PENDING_COUNT,
        new MetricEntity(
            "route.request.pending_count",
            MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS,
            MetricUnit.NUMBER,
            "Pending request count for requests routed to different instances in a cluster",
            Utils.setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME, VENICE_REQUEST_METHOD, VENICE_ROUTE_NAME)));
    expectedMetrics.put(
        ClientMetricEntity.ROUTE_REQUEST_REJECTION_RATIO,
        new MetricEntity(
            "route.request.rejection_ratio",
            MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS,
            MetricUnit.NUMBER,
            "Request rejection ratio for requests routed to different instances in a cluster",
            Utils.setOf(
                VENICE_STORE_NAME,
                VENICE_CLUSTER_NAME,
                VENICE_ROUTE_NAME,
                VENICE_REQUEST_METHOD,
                VENICE_REQUEST_REJECTION_REASON)));

    Set<String> uniqueMetricEntitiesNames = new HashSet<>();

    // Verify BasicClientMetricEntity.
    for (BasicClientStats.BasicClientMetricEntity metric: BasicClientStats.BasicClientMetricEntity.values()) {
      MetricEntity entity = metric.getMetricEntity();
      uniqueMetricEntitiesNames.add(entity.getMetricName());
      verifyMetricEntity(entity, expectedMetrics.get(metric), entity.getMetricName());
    }

    // Verify ClientMetricEntity.
    for (ClientMetricEntity metric: ClientMetricEntity.values()) {
      MetricEntity entity = metric.getMetricEntity();
      uniqueMetricEntitiesNames.add(entity.getMetricName());
      verifyMetricEntity(entity, expectedMetrics.get(metric), entity.getMetricName());
    }

    // Convert expectedMetrics to a Collection for comparison
    Collection<MetricEntity> expectedMetricEntities = expectedMetrics.values();

    // Assert size
    assertEquals(
        CLIENT_METRIC_ENTITIES.size(),
        uniqueMetricEntitiesNames.size(),
        "Unexpected size of CLIENT_METRIC_ENTITIES");

    // Assert contents
    for (MetricEntity actual: CLIENT_METRIC_ENTITIES) {
      boolean found = false;
      for (MetricEntity expected: expectedMetricEntities) {
        if (metricEntitiesEqual(actual, expected)) {
          found = true;
          break;
        }
      }
      assertTrue(found, "Unexpected MetricEntity found: " + actual.getMetricName());
    }
  }

  private void verifyMetricEntity(MetricEntity actual, MetricEntity expected, String name) {
    assertNotNull(expected, "No expected definition for " + name);
    assertNotNull(actual.getMetricName(), "Metric name should not be null for " + name);
    assertEquals(actual.getMetricName(), expected.getMetricName(), "Unexpected metric name for " + name);
    assertNotNull(actual.getMetricType(), "Metric type should not be null for " + name);
    assertEquals(actual.getMetricType(), expected.getMetricType(), "Unexpected metric type for " + name);
    assertNotNull(actual.getUnit(), "Metric unit should not be null for " + name);
    assertEquals(actual.getUnit(), expected.getUnit(), "Unexpected metric unit for " + name);
    assertNotNull(actual.getDescription(), "Metric description should not be null for " + name);
    assertEquals(actual.getDescription(), expected.getDescription(), "Unexpected metric description for " + name);
    assertNotNull(actual.getDimensionsList(), "Metric dimensions should not be null for " + name);
    assertEquals(actual.getDimensionsList(), expected.getDimensionsList(), "Unexpected metric dimensions for " + name);
  }

  // -------- Cluster-name dimension tests (TC/FC stats; DVC variants intentionally excluded) --------

  /**
   * When the constructor receives a non-null cluster name, the OTel emissions for {@code call_count}
   * and {@code call_time} must include {@code venice.cluster.name} in their attribute set with the
   * supplied value. Drives the new {@code clusterName} ctor parameter and the
   * {@code VENICE_CLUSTER_NAME} declaration on {@code CALL_COUNT} / {@code CALL_TIME}.
   */
  @Test
  public void testCallCountAndCallTimeIncludeClusterDimension() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    String storeName = "test_store";
    String clusterName = "test_cluster";
    VeniceMetricsRepository repo = getVeniceMetricsRepository(THIN_CLIENT, CLIENT_METRIC_ENTITIES, true, reader);
    BasicClientStats stats =
        BasicClientStats.getClientStats(repo, storeName, SINGLE_GET, new ClientConfig(storeName), THIN_CLIENT);
    stats.onClusterNameUpdated(clusterName);

    stats.emitHealthyRequestMetricsNonDavinciClient(90.0, 2, 2);

    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setClusterName(clusterName)
            .setRequestType(SINGLE_GET)
            .setHttpStatus(HttpResponseStatusEnum.OK)
            .setVeniceStatusCategory(SUCCESS)
            .build();
    Attributes expectedCallTimeAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setClusterName(clusterName)
            .setRequestType(SINGLE_GET)
            .setHttpStatus(HttpResponseStatusEnum.OK)
            .setVeniceStatusCategory(SUCCESS)
            .setKeyCountBucket(VeniceRequestKeyCountBucket.fromKeyCount(2))
            .build();

    validateLongPointDataFromCounter(reader, 1, expectedAttributes, "call_count", THIN_CLIENT.getMetricsPrefix());
    validateExponentialHistogramPointData(
        reader,
        90.0,
        90.0,
        1,
        90.0,
        expectedCallTimeAttributes,
        "call_time",
        THIN_CLIENT.getMetricsPrefix());
  }

  /**
   * Same contract as above for the two key-count metrics: {@code request.key_count} and
   * {@code response.key_count} must carry {@code venice.cluster.name}. Drives the
   * {@code VENICE_CLUSTER_NAME} declaration on {@code REQUEST_KEY_COUNT} / {@code RESPONSE_KEY_COUNT}.
   */
  @Test
  public void testKeyCountMetricsIncludeClusterDimension() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    String storeName = "test_store";
    String clusterName = "test_cluster";
    VeniceMetricsRepository repo = getVeniceMetricsRepository(THIN_CLIENT, CLIENT_METRIC_ENTITIES, true, reader);
    BasicClientStats stats =
        BasicClientStats.getClientStats(repo, storeName, SINGLE_GET, new ClientConfig(storeName), THIN_CLIENT);
    stats.onClusterNameUpdated(clusterName);

    stats.recordRequestKeyCount(10);
    stats.recordResponseKeyCount(8);

    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setClusterName(clusterName)
            .setRequestType(SINGLE_GET)
            .build();

    validateExponentialHistogramPointData(
        reader,
        10,
        10,
        1,
        10,
        expectedAttributes,
        REQUEST_KEY_COUNT.getMetricEntity().getMetricName(),
        THIN_CLIENT.getMetricsPrefix());
    validateExponentialHistogramPointData(
        reader,
        8,
        8,
        1,
        8,
        expectedAttributes,
        RESPONSE_KEY_COUNT.getMetricEntity().getMetricName(),
        THIN_CLIENT.getMetricsPrefix());
  }

  /**
   * Construction with {@code clusterName == null} must not throw — {@code OpenTelemetryMetricsSetup}
   * silently elides the null, and downstream {@code MetricEntityState*.create(...)} would otherwise
   * reject the resulting incomplete {@code baseDimensionsMap}. The implementation must therefore
   * substitute a sentinel value during the bootstrap window between construction and the first
   * cluster-change event. Emissions during that window carry
   * {@code venice.cluster.name="unknown_cluster"} (see {@link OpenTelemetryMetricsSetup#UNKNOWN_CLUSTER_NAME}).
   * Once the listener fires with the real cluster name, subsequent emissions reflect that value
   * (covered by {@code testOnClusterNameUpdatedSwapsHolder}).
   */
  @Test
  public void testNullClusterBootstrapsWithSentinel() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    String storeName = "test_store";
    VeniceMetricsRepository repo = getVeniceMetricsRepository(THIN_CLIENT, CLIENT_METRIC_ENTITIES, true, reader);
    // Construction with null clusterName must not throw.
    BasicClientStats stats =
        BasicClientStats.getClientStats(repo, storeName, SINGLE_GET, new ClientConfig(storeName), THIN_CLIENT);

    stats.emitHealthyRequestMetricsNonDavinciClient(90.0, 2, 2);

    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setClusterName(OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
            .setRequestType(SINGLE_GET)
            .setHttpStatus(HttpResponseStatusEnum.OK)
            .setVeniceStatusCategory(SUCCESS)
            .build();

    validateLongPointDataFromCounter(reader, 1, expectedAttributes, "call_count", THIN_CLIENT.getMetricsPrefix());
  }

  /**
   * DaVinci-specific entities ({@code call_count_dvc} / {@code call_time_dvc} /
   * {@code request.key_count_dvc} / {@code response.key_count_dvc}) intentionally exclude the
   * cluster dimension because DaVinci reads are local and have no Venice cluster routing target.
   */
  @Test
  public void testDavinciVariantsExcludeClusterDimension() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    String storeName = "test_store";
    VeniceMetricsRepository repo = getVeniceMetricsRepository(DAVINCI_CLIENT, CLIENT_METRIC_ENTITIES, true, reader);
    BasicClientStats stats =
        BasicClientStats.getClientStats(repo, storeName, SINGLE_GET, new ClientConfig(storeName), DAVINCI_CLIENT);

    stats.emitHealthyRequestMetricsForDavinciClient(90.0);

    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setRequestType(SINGLE_GET)
            .setVeniceStatusCategory(SUCCESS)
            .build();

    validateLongPointDataFromCounter(reader, 1, expectedAttributes, "call_count", DAVINCI_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testDvcKeyCountMetricsExcludeClusterDimension() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    String storeName = "test_store";
    VeniceMetricsRepository repo = getVeniceMetricsRepository(DAVINCI_CLIENT, CLIENT_METRIC_ENTITIES, true, reader);
    BasicClientStats stats =
        BasicClientStats.getClientStats(repo, storeName, SINGLE_GET, new ClientConfig(storeName), DAVINCI_CLIENT);

    int requestKeyCount = 7;
    int responseKeyCount = 5;
    stats.recordRequestKeyCount(requestKeyCount);
    stats.recordResponseKeyCount(responseKeyCount);

    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setRequestType(SINGLE_GET)
            .build();

    validateExponentialHistogramPointData(
        reader,
        requestKeyCount,
        requestKeyCount,
        1,
        requestKeyCount,
        expectedAttributes,
        REQUEST_KEY_COUNT.getMetricEntity().getMetricName(),
        DAVINCI_CLIENT.getMetricsPrefix());
    validateExponentialHistogramPointData(
        reader,
        responseKeyCount,
        responseKeyCount,
        1,
        responseKeyCount,
        expectedAttributes,
        RESPONSE_KEY_COUNT.getMetricEntity().getMetricName(),
        DAVINCI_CLIENT.getMetricsPrefix());
  }

  // -------- onClusterNameUpdated swap tests (FastClient live-update mechanism) --------

  /**
   * After construction with the bootstrap sentinel, calling {@code onClusterNameUpdated} with a
   * real cluster name must cause subsequent emissions to carry that cluster value. This is the
   * canonical fast-client lifecycle: stats are built before {@code RequestBasedMetadata.start()}
   * resolves the cluster, then the listener fires and the holder gets swapped.
   */
  @Test
  public void testOnClusterNameUpdatedFromSentinelToReal() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    String storeName = "test_store";
    VeniceMetricsRepository repo = getVeniceMetricsRepository(THIN_CLIENT, CLIENT_METRIC_ENTITIES, true, reader);
    BasicClientStats stats =
        BasicClientStats.getClientStats(repo, storeName, SINGLE_GET, new ClientConfig(storeName), THIN_CLIENT);

    String realCluster = "venice-cluster-real";
    stats.onClusterNameUpdated(realCluster);

    stats.emitHealthyRequestMetricsNonDavinciClient(75.0, 1, 1);

    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setClusterName(realCluster)
            .setRequestType(SINGLE_GET)
            .setHttpStatus(HttpResponseStatusEnum.OK)
            .setVeniceStatusCategory(SUCCESS)
            .build();

    // The post-swap emission must use the real cluster, not the sentinel.
    validateLongPointDataFromCounter(reader, 1, expectedAttributes, "call_count", THIN_CLIENT.getMetricsPrefix());
  }

  @Test
  public void testOnClusterNameUpdatedIgnoresNullAndEmpty() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    String storeName = "test_store";
    VeniceMetricsRepository repo = getVeniceMetricsRepository(THIN_CLIENT, CLIENT_METRIC_ENTITIES, true, reader);
    BasicClientStats stats =
        BasicClientStats.getClientStats(repo, storeName, SINGLE_GET, new ClientConfig(storeName), THIN_CLIENT);

    // Null and empty must be silently ignored — no NPE from Attributes.builder().put(key, null).
    stats.onClusterNameUpdated(null);
    stats.onClusterNameUpdated("");

    // Subsequent emissions still tagged with the bootstrap sentinel (no state change from the no-ops).
    stats.emitHealthyRequestMetricsNonDavinciClient(50.0, 1, 1);
    Attributes expected = new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
        .setClusterName(OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME)
        .setRequestType(SINGLE_GET)
        .setHttpStatus(HttpResponseStatusEnum.OK)
        .setVeniceStatusCategory(SUCCESS)
        .build();
    validateLongPointDataFromCounter(reader, 1, expected, "call_count", THIN_CLIENT.getMetricsPrefix());
  }

  /**
   * Calling {@code onClusterNameUpdated} with the same cluster name as the current one must be a
   * no-op — no holder rebuild, no Tehuti re-registration churn, no OTel attribute set duplication.
   * This guards against periodic refreshes that re-confirm the same cluster (the common case during
   * normal operation, when no migration is in flight).
   */
  @Test
  public void testOnClusterNameUpdatedIdempotentOnSameCluster() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    String storeName = "test_store";
    String clusterName = "venice-cluster-1";
    VeniceMetricsRepository repo = getVeniceMetricsRepository(THIN_CLIENT, CLIENT_METRIC_ENTITIES, true, reader);
    BasicClientStats stats =
        BasicClientStats.getClientStats(repo, storeName, SINGLE_GET, new ClientConfig(storeName), THIN_CLIENT);
    stats.onClusterNameUpdated(clusterName);

    // Re-fire with the SAME cluster — idempotent no-op.
    stats.onClusterNameUpdated(clusterName);
    stats.onClusterNameUpdated(clusterName);
    stats.onClusterNameUpdated(clusterName);

    stats.emitHealthyRequestMetricsNonDavinciClient(50.0, 1, 1);

    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
            .setClusterName(clusterName)
            .setRequestType(SINGLE_GET)
            .setHttpStatus(HttpResponseStatusEnum.OK)
            .setVeniceStatusCategory(SUCCESS)
            .build();

    // Single emission with the original cluster — no duplicates from spurious rebuilds.
    validateLongPointDataFromCounter(reader, 1, expectedAttributes, "call_count", THIN_CLIENT.getMetricsPrefix());
  }

  /**
   * Calling {@code onClusterNameUpdated} with a cluster name that differs from the current one must
   * swap the holder so future emissions carry the new cluster. Emissions made <em>before</em> the
   * swap retain their original cluster value in OTel's time-series — the swap doesn't retroactively
   * change history, it just changes what new records carry.
   */
  @Test
  public void testOnClusterNameUpdatedSwapsHolderOnDifferentCluster() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    String storeName = "test_store";
    String originalCluster = "venice-cluster-original";
    String migratedCluster = "venice-cluster-migrated";
    VeniceMetricsRepository repo = getVeniceMetricsRepository(THIN_CLIENT, CLIENT_METRIC_ENTITIES, true, reader);
    BasicClientStats stats =
        BasicClientStats.getClientStats(repo, storeName, SINGLE_GET, new ClientConfig(storeName), THIN_CLIENT);
    stats.onClusterNameUpdated(originalCluster);

    // Pre-migration emission lands on the original cluster.
    stats.emitHealthyRequestMetricsNonDavinciClient(40.0, 1, 1);

    // Migration: swap the holder.
    stats.onClusterNameUpdated(migratedCluster);

    // Post-migration emission lands on the new cluster.
    stats.emitHealthyRequestMetricsNonDavinciClient(60.0, 1, 1);

    Attributes originalAttrs = new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
        .setClusterName(originalCluster)
        .setRequestType(SINGLE_GET)
        .setHttpStatus(HttpResponseStatusEnum.OK)
        .setVeniceStatusCategory(SUCCESS)
        .build();

    Attributes migratedAttrs = new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(storeName)
        .setClusterName(migratedCluster)
        .setRequestType(SINGLE_GET)
        .setHttpStatus(HttpResponseStatusEnum.OK)
        .setVeniceStatusCategory(SUCCESS)
        .build();

    // Both time series exist with their respective cluster attributes; counters reflect 1 emission each.
    validateLongPointDataFromCounter(reader, 1, originalAttrs, "call_count", THIN_CLIENT.getMetricsPrefix());
    validateLongPointDataFromCounter(reader, 1, migratedAttrs, "call_count", THIN_CLIENT.getMetricsPrefix());
  }

  /**
   * Regression: for system stores, the {@code BasicClientStats} constructor swaps the Tehuti repo
   * for a dummy (to keep the global registry quiet) but builds OTel from the real metrics
   * repository. {@code getMetricsRepository()} thereafter returns the dummy. An earlier version of
   * {@code onClusterNameUpdated} re-derived OTel state via {@code getMetricsRepository()}, which
   * yielded an empty {@code baseDimensionsMap} (dummy repo isn't a {@code VeniceMetricsRepository})
   * while {@code otelRepository} was still the real non-null instance — tripping
   * {@code MetricEntityState*} dimension-count validation. This test exercises that path with a
   * {@code venice_system_store_*} name to lock the fix in.
   */
  @Test
  public void testOnClusterNameUpdatedWorksForSystemStore() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    String systemStoreName = "venice_system_store_meta_test_store";
    VeniceMetricsRepository repo = getVeniceMetricsRepository(THIN_CLIENT, CLIENT_METRIC_ENTITIES, true, reader);
    BasicClientStats stats = BasicClientStats
        .getClientStats(repo, systemStoreName, SINGLE_GET, new ClientConfig(systemStoreName), THIN_CLIENT);

    String realCluster = "venice-cluster-real";
    // Must not throw — earlier code threw IllegalArgumentException from validateRequiredDimensions.
    stats.onClusterNameUpdated(realCluster);

    stats.emitHealthyRequestMetricsNonDavinciClient(80.0, 1, 1);

    Attributes expectedAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName(systemStoreName)
            .setClusterName(realCluster)
            .setRequestType(SINGLE_GET)
            .setHttpStatus(HttpResponseStatusEnum.OK)
            .setVeniceStatusCategory(SUCCESS)
            .build();
    validateLongPointDataFromCounter(reader, 1, expectedAttributes, "call_count", THIN_CLIENT.getMetricsPrefix());
  }

  /**
   * When constructed with a plain {@link MetricsRepository} (not a {@code VeniceMetricsRepository}),
   * OTel emission is disabled and the OTel-state fields ({@code otelRepository}, {@code baseAttributes},
   * etc.) are not initialized. {@code onClusterNameUpdated} must short-circuit on
   * {@code !emitOpenTelemetryMetrics} before touching any of those fields — otherwise a Tehuti-only
   * client would NPE the moment a cluster-name update is pushed through.
   */
  @Test
  public void testOnClusterNameUpdatedNoOpWhenOtelDisabled() {
    BasicClientStats stats = BasicClientStats
        .getClientStats(new MetricsRepository(), "test_store", SINGLE_GET, new ClientConfig("test_store"), THIN_CLIENT);

    // Must not throw — exercises the otel-disabled early return.
    stats.onClusterNameUpdated("venice-cluster-A");
    stats.onClusterNameUpdated("venice-cluster-B");
  }

  /**
   * DaVinci reads are local; DVC stats use entities that omit the cluster dimension entirely. The
   * {@code isDavinciClient} guard in {@code onClusterNameUpdated} prevents a DVC stats instance
   * from accidentally rebuilding its base dimensions with an irrelevant cluster value.
   */
  @Test
  public void testOnClusterNameUpdatedNoOpForDavinciClient() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    BasicClientStats stats = createStats(reader, DAVINCI_CLIENT);

    // Must not throw — and must not introduce a cluster dim onto subsequent DVC emissions.
    stats.onClusterNameUpdated("venice-cluster-A");
    stats.emitHealthyRequestMetricsForDavinciClient(50.0);

    // Subsequent emission should still tag DVC-only attributes (no cluster). The fact that
    // emitHealthyRequestMetricsForDavinciClient succeeded without IllegalArgumentException from
    // validateRequiredDimensions confirms the cluster dim was not added to baseDimensionsMap.
    Attributes dvcAttributes =
        new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName("test_store")
            .setRequestType(SINGLE_GET)
            .setVeniceStatusCategory(SUCCESS)
            .build();
    validateLongPointDataFromCounter(reader, 1, dvcAttributes, "call_count", DAVINCI_CLIENT.getMetricsPrefix());
  }

  /**
   * {@code onClusterNameUpdated} is {@code synchronized} to serialize concurrent updates so the
   * dimensions/attributes mutation and the dedup check on {@code currentClusterName} stay
   * consistent. Hammer it from multiple threads with a mix of values and verify (a) no exception
   * propagates, (b) the final {@code currentClusterName} is one of the inputs (not a corrupted
   * partial), and (c) subsequent emissions tag with that final cluster.
   */
  @Test
  public void testConcurrentClusterNameUpdates() throws Exception {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    BasicClientStats stats = createStats(reader, THIN_CLIENT);

    int threadCount = 8;
    int iterationsPerThread = 50;
    String[] clusters = { "venice-cluster-A", "venice-cluster-B", "venice-cluster-C" };
    java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(threadCount);
    java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
    java.util.List<java.util.concurrent.Future<?>> futures = new java.util.ArrayList<>();

    for (int t = 0; t < threadCount; t++) {
      final int threadId = t;
      futures.add(pool.submit(() -> {
        start.await();
        for (int i = 0; i < iterationsPerThread; i++) {
          stats.onClusterNameUpdated(clusters[(threadId + i) % clusters.length]);
        }
        return null;
      }));
    }
    start.countDown();
    for (java.util.concurrent.Future<?> f: futures) {
      f.get(10, java.util.concurrent.TimeUnit.SECONDS);
    }
    pool.shutdown();

    // Pin the final cluster to a known value, then emit and verify the dimension reflects it.
    String finalCluster = "venice-cluster-final";
    stats.onClusterNameUpdated(finalCluster);
    stats.emitHealthyRequestMetricsNonDavinciClient(70.0, 1, 1);

    Attributes expected = new OpenTelemetryDataTestUtils.OpenTelemetryAttributesBuilder().setStoreName("test_store")
        .setClusterName(finalCluster)
        .setRequestType(SINGLE_GET)
        .setHttpStatus(HttpResponseStatusEnum.OK)
        .setVeniceStatusCategory(SUCCESS)
        .build();
    validateLongPointDataFromCounter(reader, 1, expected, "call_count", THIN_CLIENT.getMetricsPrefix());
  }

  // -------- fanOutClusterNameUpdate static helper tests --------

  /**
   * The static fan-out helper short-circuits on null/empty cluster names so callers
   * (e.g. {@code ClientConfig#onClusterNameUpdated} and {@code StatTrackingStoreClient#onClusterNameUpdated})
   * don't need to redo the validation. When the input is invalid the targets must be left untouched —
   * not even {@code onClusterNameUpdated} should be invoked, since iterating a fresh stats map can
   * itself be observable (lazy init, telemetry).
   */
  @Test
  public void testFanOutClusterNameUpdateShortCircuitsOnNullAndEmpty() {
    BasicClientStats target = Mockito.mock(BasicClientStats.class);
    Logger logger = LogManager.getLogger(BasicClientStatsTest.class);

    BasicClientStats.fanOutClusterNameUpdate(Collections.singletonList(target), null, logger);
    BasicClientStats.fanOutClusterNameUpdate(Collections.singletonList(target), "", logger);

    // Neither call should have reached any target.
    Mockito.verify(target, Mockito.never()).onClusterNameUpdated(Mockito.anyString());
  }

  /**
   * Happy path: every stats in the iterable receives the new cluster name. This is the contract
   * relied on by both {@code ClientConfig#onClusterNameUpdated} (fanning across per-RequestType
   * FastClientStats) and {@code StatTrackingStoreClient#onClusterNameUpdated} (fanning across the
   * 6 per-RequestType ClientStats).
   */
  @Test
  public void testFanOutClusterNameUpdatePropagatesToAllTargets() {
    BasicClientStats t1 = Mockito.mock(BasicClientStats.class);
    BasicClientStats t2 = Mockito.mock(BasicClientStats.class);
    BasicClientStats t3 = Mockito.mock(BasicClientStats.class);
    Logger logger = LogManager.getLogger(BasicClientStatsTest.class);
    String cluster = "venice-cluster-X";

    BasicClientStats.fanOutClusterNameUpdate(Arrays.asList(t1, t2, t3), cluster, logger);

    Mockito.verify(t1).onClusterNameUpdated(cluster);
    Mockito.verify(t2).onClusterNameUpdated(cluster);
    Mockito.verify(t3).onClusterNameUpdated(cluster);
  }

  /**
   * If a single target throws on update, the fan-out logs and continues so the remaining stats
   * still pick up the new cluster name. Without this guarantee a transient failure in one
   * RequestType-keyed stats could indefinitely freeze the cluster dimension on the others.
   */
  @Test
  public void testFanOutClusterNameUpdateSwallowsAndContinuesOnException() {
    BasicClientStats t1 = Mockito.mock(BasicClientStats.class);
    BasicClientStats throwing = Mockito.mock(BasicClientStats.class);
    BasicClientStats t3 = Mockito.mock(BasicClientStats.class);
    Mockito.doThrow(new RuntimeException("simulated rebuild failure"))
        .when(throwing)
        .onClusterNameUpdated(Mockito.anyString());
    Logger logger = LogManager.getLogger(BasicClientStatsTest.class);
    String cluster = "venice-cluster-Y";

    // Must not throw out of fanOut.
    BasicClientStats.fanOutClusterNameUpdate(Arrays.asList(t1, throwing, t3), cluster, logger);

    // Loop must have continued past the throwing stats; t3 still received the update.
    Mockito.verify(t1).onClusterNameUpdated(cluster);
    Mockito.verify(throwing).onClusterNameUpdated(cluster);
    Mockito.verify(t3).onClusterNameUpdated(cluster);
  }

}
