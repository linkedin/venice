package com.linkedin.venice.fastclient;

import static com.linkedin.venice.VeniceConstants.VENICE_COMPUTATION_ERROR_MAP_FIELD_NAME;
import static com.linkedin.venice.client.stats.BasicClientStats.CLIENT_METRIC_ENTITIES;
import static com.linkedin.venice.fastclient.meta.RequestBasedMetadataTestUtils.KEY_SCHEMA;
import static com.linkedin.venice.fastclient.meta.RequestBasedMetadataTestUtils.REPLICA1_NAME;
import static com.linkedin.venice.fastclient.meta.RequestBasedMetadataTestUtils.REPLICA2_NAME;
import static com.linkedin.venice.fastclient.meta.RequestBasedMetadataTestUtils.getMockR2Client;
import static com.linkedin.venice.fastclient.meta.RequestBasedMetadataTestUtils.getMockRouterBackedSchemaReader;
import static com.linkedin.venice.schema.Utils.loadSchemaFileAsString;
import static com.linkedin.venice.stats.ClientType.FAST_CLIENT;
import static com.linkedin.venice.stats.VeniceMetricsRepository.getVeniceMetricsRepository;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.github.benmanes.caffeine.cache.Ticker;
import com.linkedin.alpini.base.concurrency.TimeoutProcessor;
import com.linkedin.avroutil1.compatibility.AvroCompatibilityHelper;
import com.linkedin.avroutil1.compatibility.RandomRecordGenerator;
import com.linkedin.d2.balancer.D2Client;
import com.linkedin.venice.HttpConstants;
import com.linkedin.venice.client.exceptions.VeniceClientException;
import com.linkedin.venice.client.store.ComputeGenericRecord;
import com.linkedin.venice.client.store.ComputeRequestBuilder;
import com.linkedin.venice.client.store.streaming.StreamingCallback;
import com.linkedin.venice.client.store.streaming.VeniceResponseMap;
import com.linkedin.venice.client.store.transport.D2TransportClient;
import com.linkedin.venice.client.store.transport.TransportClient;
import com.linkedin.venice.client.store.transport.TransportClientResponse;
import com.linkedin.venice.compression.CompressionStrategy;
import com.linkedin.venice.compression.VeniceCompressor;
import com.linkedin.venice.compute.protocol.response.ComputeResponseRecordV1;
import com.linkedin.venice.fastclient.cache.FastClientRecordCache;
import com.linkedin.venice.fastclient.meta.AbstractStoreMetadata;
import com.linkedin.venice.fastclient.meta.HelixLatencyAdaptiveGroupRoutingStrategy;
import com.linkedin.venice.fastclient.meta.InstanceHealthMonitorConfig;
import com.linkedin.venice.fastclient.meta.RequestBasedMetadataTestUtils;
import com.linkedin.venice.fastclient.meta.StoreMetadata;
import com.linkedin.venice.fastclient.stats.FastClientStats;
import com.linkedin.venice.fastclient.transport.TransportClientResponseForRoute;
import com.linkedin.venice.fastclient.utils.ClientTestUtils;
import com.linkedin.venice.meta.CurrentVersionType;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.metadata.response.MetadataResponseRecord;
import com.linkedin.venice.read.RequestType;
import com.linkedin.venice.read.protocol.request.router.MultiGetRouterRequestKeyV1;
import com.linkedin.venice.read.protocol.response.MultiGetResponseRecordV1;
import com.linkedin.venice.router.exception.VeniceKeyCountLimitException;
import com.linkedin.venice.serializer.FastSerializerDeserializerFactory;
import com.linkedin.venice.serializer.RecordDeserializer;
import com.linkedin.venice.serializer.RecordSerializer;
import com.linkedin.venice.serializer.SerializerDeserializerFactory;
import com.linkedin.venice.serializer.VeniceSerializationException;
import com.linkedin.venice.stats.VeniceMetricsConfig;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.utils.DataProviderUtils;
import com.linkedin.venice.utils.InMemoryLogAppender;
import com.linkedin.venice.utils.RedundantExceptionFilter;
import com.linkedin.venice.utils.TestUtils;
import com.linkedin.venice.utils.Time;
import com.linkedin.venice.utils.metrics.MetricsRepositoryUtils;
import io.tehuti.Metric;
import io.tehuti.metrics.MetricsRepository;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.mockito.ArgumentCaptor;
import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


@Test(singleThreaded = true)
public class DispatchingAvroGenericStoreClientTest {
  @Test(dataProvider = "Two-True-and-False", dataProviderClass = DataProviderUtils.class, timeOut = TEST_TIMEOUT)
  public void testEmptyRequestsThroughRetryChain(boolean compute, boolean streaming) throws Exception {
    try {
      setUpClient();
      TimeoutProcessor timer = mock(TimeoutProcessor.class);
      try (RetriableAvroGenericStoreClient retry =
          new RetriableAvroGenericStoreClient(dispatchingAvroGenericStoreClient, clientConfig, timer, () -> {
            throw new AssertionError("Empty requests must not look up a retry policy");
          })) {
        StatsAvroGenericStoreClient chain = new StatsAvroGenericStoreClient(retry, clientConfig);
        Map<?, ?> result;
        if (compute) {
          ComputeRequestBuilder builder = chain.compute().project("name");
          result = (Map<?, ?>) (streaming
              ? builder.streamingExecute(Collections.emptySet())
              : builder.execute(Collections.emptySet())).get();
        } else {
          result = (Map<?, ?>) (streaming
              ? chain.streamingBatchGet(Collections.emptySet())
              : chain.batchGet(Collections.emptySet())).get();
        }
        assertTrue(result.isEmpty());
        verifyNoInteractions(timer);
        verify(mockedTransportClient, never()).post(any(), any(), any());
      }
    } finally {
      tearDown();
    }
  }

  private static final int TEST_TIMEOUT = 10 * Time.MS_PER_SECOND;
  private static final Schema STORE_VALUE_SCHEMA =
      AvroCompatibilityHelper.parse(loadSchemaFileAsString("TestRecord.avsc"));
  private static final RandomRecordGenerator rrg = new RandomRecordGenerator();
  private static final GenericRecord SINGLE_GET_VALUE_RESPONSE = (GenericRecord) rrg.randomGeneric(STORE_VALUE_SCHEMA);
  private static final String STORE_NAME = "test_store";
  private static final Set<String> BATCH_GET_KEYS = new HashSet<>();
  private static final Set<String> BATCH_GET_PARTIAL_KEYS_1 = new HashSet<>();
  private static final Set<String> BATCH_GET_PARTIAL_KEYS_2 = new HashSet<>();
  private static final Map<String, GenericRecord> BATCH_GET_VALUE_RESPONSE = new HashMap<>();
  private static final RecordSerializer VALUE_SERIALIZER =
      FastSerializerDeserializerFactory.getFastAvroGenericSerializer(STORE_VALUE_SCHEMA);
  private static final RecordSerializer MULTI_GET_RESPONSE_SERIALIZER =
      FastSerializerDeserializerFactory.getFastAvroGenericSerializer(MultiGetResponseRecordV1.SCHEMA$);

  private static final Schema COMPUTE_PROJECTION_VALUE_SCHEMA =
      AvroCompatibilityHelper.parse(loadSchemaFileAsString("TestRecordProjection.avsc"));
  private static final Set<String> COMPUTE_REQUEST_KEYS = new HashSet<>();
  private static final Set<String> COMPUTE_REQUEST_PARTIAL_KEYS_1 = new HashSet<>();
  private static final Set<String> COMPUTE_REQUEST_PARTIAL_KEYS_2 = new HashSet<>();
  private static final Map<String, GenericRecord> COMPUTE_REQUEST_VALUE_RESPONSE = new HashMap<>();
  private static final RecordSerializer COMPUTE_RESPONSE_SERIALIZER =
      FastSerializerDeserializerFactory.getFastAvroGenericSerializer(ComputeResponseRecordV1.SCHEMA$);

  private ClientConfig.ClientConfigBuilder clientConfigBuilder;
  private ClientConfig clientConfig;
  private DispatchingAvroGenericStoreClient dispatchingAvroGenericStoreClient;
  private StatsAvroGenericStoreClient statsAvroGenericStoreClient = null;
  private Map<String, ? extends Metric> metrics;
  private StoreMetadata storeMetadata = null;
  private TransportClient mockedTransportClient;

  @BeforeClass
  public void setUp() {
    BATCH_GET_KEYS.add("test_key_1");
    BATCH_GET_KEYS.add("test_key_2");
    BATCH_GET_PARTIAL_KEYS_1.add("test_key_1");
    BATCH_GET_PARTIAL_KEYS_2.add("test_key_2");
    GenericRecord value1 = (GenericRecord) rrg.randomGeneric(STORE_VALUE_SCHEMA);
    GenericRecord value2 = (GenericRecord) rrg.randomGeneric(STORE_VALUE_SCHEMA);
    BATCH_GET_VALUE_RESPONSE.put("test_key_1", value1);
    BATCH_GET_VALUE_RESPONSE.put("test_key_2", value2);
    COMPUTE_REQUEST_KEYS.add("test_key_1");
    COMPUTE_REQUEST_KEYS.add("test_key_2");
    COMPUTE_REQUEST_PARTIAL_KEYS_1.add("test_key_1");
    COMPUTE_REQUEST_PARTIAL_KEYS_2.add("test_key_2");

    GenericRecord projectionResultForKey1 = new GenericData.Record(COMPUTE_PROJECTION_VALUE_SCHEMA);
    projectionResultForKey1.put("name", "TEST_NAME_1");
    projectionResultForKey1.put(VENICE_COMPUTATION_ERROR_MAP_FIELD_NAME, Collections.emptyMap());
    COMPUTE_REQUEST_VALUE_RESPONSE.put("test_key_1", projectionResultForKey1);

    GenericRecord projectionResultForKey2 = new GenericData.Record(COMPUTE_PROJECTION_VALUE_SCHEMA);
    projectionResultForKey2.put("name", "TEST_NAME_2");
    projectionResultForKey2.put(VENICE_COMPUTATION_ERROR_MAP_FIELD_NAME, Collections.emptyMap());
    COMPUTE_REQUEST_VALUE_RESPONSE.put("test_key_2", projectionResultForKey2);
  }

  private void setUpClient() throws InterruptedException {
    setUpClient(false, false, false);
  }

  private void setUpClient(
      boolean transportClientThrowsException,
      boolean transportClientThrowsPartialException,
      boolean transportClientPartialIncomplete) throws InterruptedException {
    setUpClient(
        transportClientThrowsException,
        transportClientThrowsPartialException,
        transportClientPartialIncomplete,
        true,
        TimeUnit.SECONDS.toMillis(30));
  }

  /**
   * @param transportClientThrowsException throws exception for both the keys
   * @param transportClientThrowsPartialException responds correct value for the 1st key and throws exception for the 2nd key
   * @param transportClientPartialIncomplete responds correct value for the 1st key and not do anything for 2nd key
   * @param mockTransportClient mock the transport client to be able to respond with the actual values or exception.
   *                            If not, the hosts won't be reachable as it's not setup to be reachable.
   * @param routingRequestDefaultTimeOutMS time to set routingRequestDefaultTimeOutMS client config.
   */
  private void setUpClient(
      boolean transportClientThrowsException,
      boolean transportClientThrowsPartialException,
      boolean transportClientPartialIncomplete,
      boolean mockTransportClient,
      long routingRequestDefaultTimeOutMS) throws InterruptedException {
    setUpClient(
        transportClientThrowsException,
        transportClientThrowsPartialException,
        transportClientPartialIncomplete,
        mockTransportClient,
        routingRequestDefaultTimeOutMS,
        0);
  }

  private void setUpClient(
      boolean transportClientThrowsException,
      boolean transportClientThrowsPartialException,
      boolean transportClientPartialIncomplete,
      boolean mockTransportClient,
      long routingRequestDefaultTimeOutMS,
      long maxCacheSizeInBytes) throws InterruptedException {
    setUpClient(
        transportClientThrowsException,
        transportClientThrowsPartialException,
        transportClientPartialIncomplete,
        mockTransportClient,
        routingRequestDefaultTimeOutMS,
        maxCacheSizeInBytes,
        null,
        Ticker.systemTicker(),
        null);
  }

  private void setUpClient(
      boolean transportClientThrowsException,
      boolean transportClientThrowsPartialException,
      boolean transportClientPartialIncomplete,
      boolean mockTransportClient,
      long routingRequestDefaultTimeOutMS,
      long maxCacheSizeInBytes,
      D2TransportClient metadataTransport,
      Ticker ticker,
      ScheduledExecutorService refreshExecutor) throws InterruptedException {
    // Cache fixtures must not bind the global route-stat singleton to their short-lived metrics repositories.
    clientConfigBuilder = new ClientConfig.ClientConfigBuilder<>().setStoreName(STORE_NAME)
        .setDisableRouteMetrics(maxCacheSizeInBytes > 0)
        .setR2Client(getMockR2Client(false))
        .setD2Client(mock(D2Client.class))
        .setClusterDiscoveryD2Service("test_server_discovery")
        .setMetadataRefreshIntervalInSeconds(maxCacheSizeInBytes > 0 ? TimeUnit.HOURS.toSeconds(1) : 1L)
        .setMaxCacheSizeInBytes(maxCacheSizeInBytes)
        .setMetadataRefreshExecutor(refreshExecutor)
        .setInstanceHealthMonitorConfig(
            InstanceHealthMonitorConfig.builder()
                .setRoutingRequestDefaultTimeoutMS(routingRequestDefaultTimeOutMS)
                .setRoutingPendingRequestCounterInstanceBlockThreshold(1)
                .build());
    VeniceMetricsRepository metricsRepository = maxCacheSizeInBytes > 0
        ? new VeniceMetricsRepository(
            new VeniceMetricsConfig.Builder().setServiceName(FAST_CLIENT.getName())
                .setMetricPrefix(FAST_CLIENT.getMetricsPrefix())
                .setMetricEntities(CLIENT_METRIC_ENTITIES)
                .setEmitOtelMetrics(true)
                .setTehutiMetricConfig(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig())
                .build())
        : getVeniceMetricsRepository(FAST_CLIENT, CLIENT_METRIC_ENTITIES, true);
    metrics = metricsRepository.metrics();

    clientConfigBuilder.setMetricsRepository(metricsRepository);
    clientConfig = clientConfigBuilder.build();
    if (maxCacheSizeInBytes > 0) {
      clientConfig = spy(clientConfig);
      for (RequestType type: new RequestType[] { RequestType.SINGLE_GET, RequestType.MULTI_GET_STREAMING }) {
        doReturn(spy(clientConfig.getStats(type))).when(clientConfig).getStats(type);
      }
    }

    if (metadataTransport == null) {
      storeMetadata = RequestBasedMetadataTestUtils.getMockMetaData(
          clientConfig,
          STORE_NAME,
          getMockRouterBackedSchemaReader(),
          false,
          false,
          false,
          AvroCompatibilityHelper.parse(KEY_SCHEMA),
          STORE_VALUE_SCHEMA);
    } else {
      storeMetadata = RequestBasedMetadataTestUtils.getMockMetaData(clientConfig, STORE_NAME, metadataTransport);
    }
    if (maxCacheSizeInBytes > 0) {
      storeMetadata = spy(storeMetadata);
    }
    CompletableFuture<TransportClientResponse> valueFuture = new CompletableFuture<>();

    mockedTransportClient = null;
    if (mockTransportClient) {
      mockedTransportClient = mock(TransportClient.class);
      dispatchingAvroGenericStoreClient =
          new DispatchingAvroGenericStoreClient(storeMetadata, clientConfig, mockedTransportClient, ticker);
    } else {
      dispatchingAvroGenericStoreClient = new DispatchingAvroGenericStoreClient(storeMetadata, clientConfig);
    }
    statsAvroGenericStoreClient = new StatsAvroGenericStoreClient(dispatchingAvroGenericStoreClient, clientConfig);
    statsAvroGenericStoreClient.start();
    // metadata should be initialized after start()
    dispatchingAvroGenericStoreClient.verifyMetadataInitialized();

    if (mockTransportClient) {
      // mock get()
      doReturn(valueFuture).when(mockedTransportClient).get(any());
      if (transportClientThrowsException) {
        valueFuture.completeExceptionally(new VeniceClientException("Exception for client to return 503"));
      } else {
        // not doing anything for transportClientThrowsPartialException for batchGet with useStreamingBatchGetAsDefault
        // case
        TransportClientResponse singleGetResponse = new TransportClientResponse(
            1,
            CompressionStrategy.NO_OP,
            SerializerDeserializerFactory.getAvroGenericSerializer(STORE_VALUE_SCHEMA)
                .serialize(SINGLE_GET_VALUE_RESPONSE));
        valueFuture.complete(singleGetResponse);
      }

      // mock post()
      CompletableFuture<TransportClientResponseForRoute> batchGetValueFuture0 = new CompletableFuture<>();
      CompletableFuture<TransportClientResponseForRoute> batchGetValueFuture1 = new CompletableFuture<>();
      TransportClientResponseForRoute batchGetResponse0, batchGetResponse1;

      CompletableFuture<TransportClientResponseForRoute> computeResponseValueFuture0 = new CompletableFuture<>();
      CompletableFuture<TransportClientResponseForRoute> computeResponseValueFuture1 = new CompletableFuture<>();
      TransportClientResponseForRoute computeResponse0, computeResponse1;

      if (transportClientThrowsException) {
        doReturn(batchGetValueFuture0).when(mockedTransportClient).post(any(), any(), any());
        batchGetValueFuture0.completeExceptionally(new VeniceClientException("Exception for client to return 503"));
        batchGetValueFuture1.completeExceptionally(new VeniceClientException("Exception for client to return 503"));
        computeResponseValueFuture0
            .completeExceptionally(new VeniceClientException("Exception for client to return 503"));
        computeResponseValueFuture1
            .completeExceptionally(new VeniceClientException("Exception for client to return 503"));
      } else if (transportClientThrowsPartialException || transportClientPartialIncomplete) {
        // return valid response for 1 route(1 key) and exception for the other
        batchGetResponse0 = new TransportClientResponseForRoute(
            "0",
            1,
            CompressionStrategy.NO_OP,
            serializeBatchGetResponse(BATCH_GET_PARTIAL_KEYS_1),
            mock(CompletableFuture.class));
        doReturn(batchGetValueFuture0).when(mockedTransportClient)
            .post(eq(REPLICA1_NAME + "/storage/test_store_v1"), any(), any());
        batchGetValueFuture0.complete(batchGetResponse0);
        doReturn(batchGetValueFuture1).when(mockedTransportClient)
            .post(eq(REPLICA2_NAME + "/storage/test_store_v1"), any(), any());

        computeResponse0 = new TransportClientResponseForRoute(
            "0",
            1,
            CompressionStrategy.NO_OP,
            serializeComputeResponse(COMPUTE_REQUEST_PARTIAL_KEYS_1),
            mock(CompletableFuture.class));
        doReturn(computeResponseValueFuture0).when(mockedTransportClient)
            .post(eq(REPLICA1_NAME + "/compute/test_store_v1"), any(), any());
        computeResponseValueFuture0.complete(computeResponse0);
        doReturn(computeResponseValueFuture1).when(mockedTransportClient)
            .post(eq(REPLICA2_NAME + "/compute/test_store_v1"), any(), any());

        if (!transportClientPartialIncomplete) {
          batchGetValueFuture1.completeExceptionally(new VeniceClientException("Exception for client to return 503"));
          computeResponseValueFuture1
              .completeExceptionally(new VeniceClientException("Exception for client to return 503"));
        }
      } else {
        batchGetResponse0 = new TransportClientResponseForRoute(
            "0",
            1,
            CompressionStrategy.NO_OP,
            serializeBatchGetResponse(BATCH_GET_PARTIAL_KEYS_1),
            mock(CompletableFuture.class));
        batchGetResponse1 = new TransportClientResponseForRoute(
            "1",
            1,
            CompressionStrategy.NO_OP,
            serializeBatchGetResponse(BATCH_GET_PARTIAL_KEYS_2),
            mock(CompletableFuture.class));
        doReturn(batchGetValueFuture0).when(mockedTransportClient)
            .post(eq(REPLICA1_NAME + "/storage/test_store_v1"), any(), any());
        batchGetValueFuture0.complete(batchGetResponse0);
        doReturn(batchGetValueFuture1).when(mockedTransportClient)
            .post(eq(REPLICA2_NAME + "/storage/test_store_v1"), any(), any());
        batchGetValueFuture1.complete(batchGetResponse1);

        computeResponse0 = new TransportClientResponseForRoute(
            "0",
            1,
            CompressionStrategy.NO_OP,
            serializeComputeResponse(COMPUTE_REQUEST_PARTIAL_KEYS_1),
            mock(CompletableFuture.class));
        computeResponse1 = new TransportClientResponseForRoute(
            "1",
            1,
            CompressionStrategy.NO_OP,
            serializeComputeResponse(COMPUTE_REQUEST_PARTIAL_KEYS_2),
            mock(CompletableFuture.class));
        doReturn(computeResponseValueFuture0).when(mockedTransportClient)
            .post(eq(REPLICA1_NAME + "/compute/test_store_v1"), any(), any());
        computeResponseValueFuture0.complete(computeResponse0);
        doReturn(computeResponseValueFuture1).when(mockedTransportClient)
            .post(eq(REPLICA2_NAME + "/compute/test_store_v1"), any(), any());
        computeResponseValueFuture1.complete(computeResponse1);
      }
    }
  }

  private void tearDown() throws IOException {
    if (storeMetadata != null) {
      storeMetadata.close();
      storeMetadata = null;
    }
    if (statsAvroGenericStoreClient != null) {
      statsAvroGenericStoreClient.close();
      statsAvroGenericStoreClient = null;
    }
  }

  /**
   * Not using retry in these tests, so none of the retry metrics should be incremented
   */
  private void validateRetryMetrics(
      GetRequestContext getRequestContext,
      BatchGetRequestContext batchGetRequestContext,
      boolean batchGet,
      boolean computeRequest,
      String metricPrefix) {
    if (batchGet) {
      assertNull(batchGetRequestContext.retryContext);
    } else if (computeRequest) {
      // Do nothing since we don't have the ComputeRequestContext to test
    } else {
      assertNull(getRequestContext.retryContext);
    }

    assertFalse(metrics.get(metricPrefix + "error_retry_request.OccurrenceRate").value() > 0);
    assertFalse(metrics.get(metricPrefix + "long_tail_retry_request.OccurrenceRate").value() > 0);
    assertFalse(metrics.get(metricPrefix + "retry_request_key_count.Rate").value() > 0);
    assertFalse(metrics.get(metricPrefix + "retry_request_success_key_count.Rate").value() > 0);
    assertFalse(metrics.get(metricPrefix + "retry_request_win.OccurrenceRate").value() > 0);
  }

  private void validateSingleGetMetrics(GetRequestContext getRequestContext, boolean healthyRequest) {
    validateMetrics(getRequestContext, null, healthyRequest, false, RequestType.SINGLE_GET, false, 1, 0);
  }

  private void validateMultiGetMetrics(
      BatchGetRequestContext batchGetRequestContext,
      boolean healthyRequest,
      boolean partialHealthyRequest,
      RequestType requestType,
      boolean noAvailableReplicas,
      int numKeys) {

    validateMetrics(
        null,
        batchGetRequestContext,
        healthyRequest,
        partialHealthyRequest,
        requestType,
        noAvailableReplicas,
        numKeys,
        2);
  }

  private void validateMultiGetMetrics(
      BatchGetRequestContext batchGetRequestContext,
      boolean healthyRequest,
      boolean partialHealthyRequest,
      RequestType requestType,
      boolean noAvailableReplicas,
      int numKeys,
      double numBlockedReplicas) {
    validateMetrics(
        null,
        batchGetRequestContext,
        healthyRequest,
        partialHealthyRequest,
        requestType,
        noAvailableReplicas,
        numKeys,
        numBlockedReplicas);
  }

  private void validateComputeRequestMetrics(
      boolean healthyRequest,
      boolean partialHealthyRequest,
      RequestType requestType,
      boolean noAvailableReplicas,
      int numKeys,
      double numBlockedReplicas) {
    validateMetrics(
        null,
        null,
        healthyRequest,
        partialHealthyRequest,
        requestType,
        noAvailableReplicas,
        numKeys,
        numBlockedReplicas);
  }

  private void checkRouteMetricForSingleGet(
      String metricName1,
      String metricName2,
      Consumer<Double> conditionCheckFunc) {
    assertTrue(
        metrics.containsKey(metricName1) || metrics.containsKey(metricName2),
        "At least one of the metric must exist for single get metric validation: " + metricName1 + ", " + metricName2);

    for (String metricName: Arrays.asList(metricName1, metricName2)) {
      Metric metric = metrics.get(metricName);
      if (metric != null) {
        conditionCheckFunc.accept(metric.value());
      }
    }
  }

  private void checkRouteMetricForBatchGet(
      String metricName1,
      String metricName2,
      Consumer<Double> conditionCheckFunc) {
    assertTrue(
        metrics.containsKey(metricName1) && metrics.containsKey(metricName2),
        "Metrics must exist for batch get metric validation: " + metricName1 + ", " + metricName2);

    for (String metricName: Arrays.asList(metricName1, metricName2)) {
      Metric metric = metrics.get(metricName);
      if (metric != null) {
        conditionCheckFunc.accept(metric.value());
      }
    }
  }

  private void validateMetrics(
      GetRequestContext getRequestContext,
      BatchGetRequestContext batchGetRequestContext,
      boolean healthyRequest,
      boolean partialHealthyRequest,
      RequestType requestType,
      boolean noAvailableReplicas,
      int numKeys,
      double numBlockedReplicas) {
    String metricPrefix = ClientTestUtils.getMetricPrefix(STORE_NAME, requestType);
    boolean batchGet = requestType == RequestType.MULTI_GET || requestType == RequestType.MULTI_GET_STREAMING;
    boolean computeRequest = requestType == RequestType.COMPUTE || requestType == RequestType.COMPUTE_STREAMING;

    String routeMetricsPrefix = "." + STORE_NAME;
    double successKeyCount;
    double requestKeyCount = numKeys;
    if (partialHealthyRequest) {
      // batchGet and partialHealthyRequest: 1 request is unsuccessful
      successKeyCount = numKeys - 1;
    } else {
      successKeyCount = numKeys;
    }
    assertTrue(metrics.get(metricPrefix + "request.OccurrenceRate").value() > 0);
    assertEquals(metrics.get(metricPrefix + "request_key_count.Max").value(), requestKeyCount);
    if (healthyRequest) {
      assertTrue(metrics.get(metricPrefix + "healthy_request.OccurrenceRate").value() > 0);
      assertTrue(metrics.get(metricPrefix + "healthy_request_latency.Avg").value() > 0);
      assertFalse(metrics.get(metricPrefix + "unhealthy_request.OccurrenceRate").value() > 0);
      assertFalse(metrics.get(metricPrefix + "unhealthy_request_latency.Avg").value() > 0);
      assertEquals(metrics.get(metricPrefix + "success_request_key_count.Max").value(), successKeyCount);
      if (batchGet) {
        assertTrue(metrics.get(metricPrefix + "response_ttfr.Avg").value() > 0);
        assertTrue(metrics.get(metricPrefix + "response_tt50pr.Avg").value() > 0);
        assertTrue(metrics.get(metricPrefix + "response_tt90pr.Avg").value() > 0);
        assertEquals(batchGetRequestContext.successRequestKeyCount.get(), (int) successKeyCount);

        // Check route metrics for batch-get
        String replica1RouterMetricPrefix =
            "." + RequestBasedMetadataTestUtils.CLUSTER_NAME + "_" + REPLICA1_NAME + "--multiget_streaming_";
        String replica2RouterMetricPrefix =
            "." + RequestBasedMetadataTestUtils.CLUSTER_NAME + "_" + REPLICA2_NAME + "--multiget_streaming_";

        checkRouteMetricForBatchGet(
            replica1RouterMetricPrefix + "healthy_request_count.OccurrenceRate",
            replica2RouterMetricPrefix + "healthy_request_count.OccurrenceRate",
            v -> assertTrue(v > 0));
        checkRouteMetricForBatchGet(
            replica1RouterMetricPrefix + "response_waiting_time.99thPercentile",
            replica2RouterMetricPrefix + "response_waiting_time.99thPercentile",
            v -> assertTrue(v > 0));
        checkRouteMetricForBatchGet(
            replica1RouterMetricPrefix + "quota_exceeded_request_count.OccurrenceRate",
            replica2RouterMetricPrefix + "quota_exceeded_request_count.OccurrenceRate",
            v -> assertTrue(v == 0.0d));

      } else if (computeRequest) {
        // Do nothing since we don't have the ComputeRequestContext to test
      } else {
        assertEquals(getRequestContext.successRequestKeyCount.get(), (int) successKeyCount);

        // Check route metrics for single-get
        String replica1RouterMetricPrefix = "." + RequestBasedMetadataTestUtils.CLUSTER_NAME + "_" + REPLICA1_NAME;
        String replica2RouterMetricPrefix = "." + RequestBasedMetadataTestUtils.CLUSTER_NAME + "_" + REPLICA2_NAME;
        checkRouteMetricForSingleGet(
            replica1RouterMetricPrefix + "--healthy_request_count.OccurrenceRate",
            replica2RouterMetricPrefix + "--healthy_request_count.OccurrenceRate",
            v -> assertTrue(v > 0));
        checkRouteMetricForSingleGet(
            replica1RouterMetricPrefix + "--response_waiting_time.99thPercentile",
            replica2RouterMetricPrefix + "--response_waiting_time.99thPercentile",
            v -> assertTrue(v > 0));
        checkRouteMetricForSingleGet(
            replica1RouterMetricPrefix + "--quota_exceeded_request_count.OccurrenceRate",
            replica2RouterMetricPrefix + "--quota_exceeded_request_count.OccurrenceRate",
            v -> assertTrue(v == 0.0d));
      }
    } else if (partialHealthyRequest) {
      assertFalse(metrics.get(metricPrefix + "healthy_request.OccurrenceRate").value() > 0);
      assertFalse(metrics.get(metricPrefix + "healthy_request_latency.Avg").value() > 0);
      assertTrue(metrics.get(metricPrefix + "unhealthy_request.OccurrenceRate").value() > 0);
      assertTrue(metrics.get(metricPrefix + "unhealthy_request_latency.Avg").value() > 0);
      // as partial healthy request should still report success key count number.
      assertTrue(metrics.get(metricPrefix + "success_request_key_count.Max").value() > 0);
      if (batchGet) {
        assertTrue(metrics.get(metricPrefix + "response_ttfr.Avg").value() > 0);
        assertEquals(batchGetRequestContext.successRequestKeyCount.get(), (int) successKeyCount);
      } else if (computeRequest) {
        // Do nothing since we don't have the ComputeRequestContext to test
      } else {
        assertEquals(getRequestContext.successRequestKeyCount.get(), (int) successKeyCount);
      }
    } else {
      assertFalse(metrics.get(metricPrefix + "healthy_request.OccurrenceRate").value() > 0);
      assertFalse(metrics.get(metricPrefix + "healthy_request_latency.Avg").value() > 0);
      assertTrue(metrics.get(metricPrefix + "unhealthy_request.OccurrenceRate").value() > 0);
      assertTrue(metrics.get(metricPrefix + "unhealthy_request_latency.Avg").value() > 0);
      assertFalse(metrics.get(metricPrefix + "success_request_key_count.Max").value() > 0);
      if (batchGet) {
        assertEquals(batchGetRequestContext.successRequestKeyCount.get(), 0);
      } else if (computeRequest) {
        // Do nothing since we don't have the ComputeRequestContext to test
      } else {
        assertEquals(getRequestContext.successRequestKeyCount.get(), 0);
      }
    }

    if (noAvailableReplicas) {
      assertTrue(metrics.get(metricPrefix + "no_available_replica_request_count.OccurrenceRate").value() > 0);
      assertEquals(metrics.get(routeMetricsPrefix + "--blocked_instance_count.Max").value(), numBlockedReplicas);
      if (batchGet) {
        assertTrue(batchGetRequestContext.noAvailableReplica);
      } else if (computeRequest) {
        // Do nothing since we don't have the ComputeRequestContext to test
      } else {
        assertTrue(getRequestContext.noAvailableReplica);
      }
    } else {
      assertFalse(metrics.get(metricPrefix + "no_available_replica_request_count.OccurrenceRate").value() > 0);
      if (batchGet) {
        assertFalse(batchGetRequestContext.noAvailableReplica);
      } else if (computeRequest) {
        // Do nothing since we don't have the ComputeRequestContext to test
      } else {
        assertFalse(getRequestContext.noAvailableReplica);
      }
    }
    validateRetryMetrics(getRequestContext, batchGetRequestContext, batchGet, computeRequest, metricPrefix);
  }

  private byte[] serializeBatchGetResponse(Set<String> Keys) {
    List<MultiGetResponseRecordV1> routerRequestValues = new ArrayList<>(Keys.size());
    AtomicInteger count = new AtomicInteger();
    Keys.stream().forEach(key -> {
      MultiGetResponseRecordV1 routerRequestValue = new MultiGetResponseRecordV1();
      byte[] valueBytes = VALUE_SERIALIZER.serialize(BATCH_GET_VALUE_RESPONSE.get(key));
      ByteBuffer valueByteBuffer = ByteBuffer.wrap(valueBytes);
      routerRequestValue.setValue(valueByteBuffer);
      routerRequestValue.keyIndex = count.getAndIncrement();
      routerRequestValues.add(routerRequestValue);
      routerRequestValue.setSchemaId(1);
    });
    return MULTI_GET_RESPONSE_SERIALIZER.serializeObjects(routerRequestValues);
  }

  private byte[] serializeComputeResponse(Set<String> Keys) {
    // Mock a transport client response
    RecordSerializer<GenericRecord> resultSerializer =
        SerializerDeserializerFactory.getAvroGenericSerializer(COMPUTE_PROJECTION_VALUE_SCHEMA);
    List<ComputeResponseRecordV1> routerRequestValues = new ArrayList<>(Keys.size());
    AtomicInteger count = new AtomicInteger();
    Keys.stream().forEach(key -> {
      ComputeResponseRecordV1 routerRequestValue = new ComputeResponseRecordV1();
      byte[] valueBytes = resultSerializer.serialize(COMPUTE_REQUEST_VALUE_RESPONSE.get(key));
      ByteBuffer valueByteBuffer = ByteBuffer.wrap(valueBytes);
      routerRequestValue.setValue(valueByteBuffer);
      routerRequestValue.keyIndex = count.getAndIncrement();
      routerRequestValues.add(routerRequestValue);
    });
    return COMPUTE_RESPONSE_SERIALIZER.serializeObjects(routerRequestValues);
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testGet() throws ExecutionException, InterruptedException, IOException {
    try {
      setUpClient();
      GetRequestContext getRequestContext = new GetRequestContext();
      GenericRecord value = (GenericRecord) statsAvroGenericStoreClient.get(getRequestContext, "test_key").get();
      assertEquals(value, SINGLE_GET_VALUE_RESPONSE);
      validateSingleGetMetrics(getRequestContext, true);
    } finally {
      tearDown();
    }
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class, timeOut = TEST_TIMEOUT)
  public void testRecordCacheUsesVersionCompressionStrategy(boolean batchGet) throws Exception {
    try {
      setUpClient(false, false, false, true, TimeUnit.SECONDS.toMillis(30), 1024 * 1024);
      assertTrue(Double.isNaN(metrics.get(".test_store--cache_hit_latency.Avg").value()));
      assertTrue(Double.isNaN(metrics.get(".test_store--multiget_streaming_cache_hit_latency.Avg").value()));
      byte[] compressed = storeMetadata.getCompressor(CompressionStrategy.ZSTD_WITH_DICT, 1)
          .compress(VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE));
      String key = "test_key";
      if (batchGet) {
        MultiGetResponseRecordV1 record = new MultiGetResponseRecordV1();
        record.setKeyIndex(0);
        record.setSchemaId(1);
        record.setValue(ByteBuffer.wrap(compressed));
        TransportClientResponseForRoute response = new TransportClientResponseForRoute(
            "0",
            1,
            CompressionStrategy.ZSTD_WITH_DICT,
            MULTI_GET_RESPONSE_SERIALIZER.serializeObjects(Collections.singletonList(record)),
            CompletableFuture.completedFuture(null));
        doReturn(CompletableFuture.completedFuture(response)).when(mockedTransportClient).post(any(), any(), any());
        Map<?, ?> values = (Map<?, ?>) statsAvroGenericStoreClient.batchGet(Collections.singleton(key)).get();
        assertEquals(values.get(key), SINGLE_GET_VALUE_RESPONSE);
        // The optimized batch decoder shares this response array; admitted cache entries must own separate bytes.
        Arrays.fill(response.getBody(), (byte) 0);
      } else {
        doReturn(
            CompletableFuture
                .completedFuture(new TransportClientResponse(1, CompressionStrategy.ZSTD_WITH_DICT, compressed)))
            .when(mockedTransportClient)
            .get(any());
        assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      }

      for (RequestType type: new RequestType[] { RequestType.SINGLE_GET, RequestType.MULTI_GET_STREAMING }) {
        verify(clientConfig.getStats(type), never()).recordCacheHitLatency(anyDouble());
      }
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      Map<?, ?> cachedValues = (Map<?, ?>) statsAvroGenericStoreClient.batchGet(Collections.singleton(key)).get();
      assertEquals(cachedValues.get(key), SINGLE_GET_VALUE_RESPONSE);
      verify(mockedTransportClient, times(batchGet ? 0 : 1)).get(any());
      verify(mockedTransportClient, times(batchGet ? 1 : 0)).post(any(), any(), any());
      for (RequestType type: new RequestType[] { RequestType.SINGLE_GET, RequestType.MULTI_GET_STREAMING }) {
        verify(clientConfig.getStats(type)).recordCacheHitLatency(anyDouble());
        verify(clientConfig.getStats(type), never()).recordCacheReadFailure();
        String prefix = ClientTestUtils.getMetricPrefix(STORE_NAME, type);
        assertTrue(metrics.get(prefix + "cache_hit_latency.Avg").value() >= 0);
        assertTrue(metrics.get(prefix + "cache_hit_latency.50thPercentile").value() >= 0);
        assertTrue(metrics.get(prefix + "cache_hit_latency.99thPercentile").value() >= 0);
      }
    } finally {
      tearDown();
    }
  }

  @Test(dataProvider = "Two-True-and-False", dataProviderClass = DataProviderUtils.class, timeOut = TEST_TIMEOUT)
  public void testExpiredHybridResponseIsDeliveredWithoutCaching(boolean batchGet, boolean deferredWrite)
      throws Exception {
    D2TransportClient metadataTransport = RequestBasedMetadataTestUtils.getMockD2TransportClient(
        STORE_NAME,
        false,
        AvroCompatibilityHelper.parse(KEY_SCHEMA),
        STORE_VALUE_SCHEMA,
        CurrentVersionType.HYBRID);
    try {
      setUpClient(
          false,
          false,
          false,
          true,
          TimeUnit.SECONDS.toMillis(30),
          1024 * 1024,
          metadataTransport,
          Ticker.systemTicker(),
          null);
      byte[] compressed = storeMetadata.getCompressor(CompressionStrategy.ZSTD_WITH_DICT, 1)
          .compress(VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE));
      CompletableFuture<TransportClientResponse> response = new CompletableFuture<>();
      doReturn(response).when(mockedTransportClient).get(any());
      doReturn(response).when(mockedTransportClient).post(any(), any(), any());
      String key = "test_key";
      RequestContext context;
      CompletableFuture<?> completion;
      CacheTestCallback callback = new CacheTestCallback();
      if (batchGet) {
        BatchGetRequestContext<String, GenericRecord> batchContext = new BatchGetRequestContext<>(1, false);
        if (deferredWrite) {
          batchContext.cacheWrites = new HashMap<>();
        }
        context = batchContext;
        statsAvroGenericStoreClient.streamingBatchGet(batchContext, Collections.singleton(key), callback);
        completion = callback.completion;
      } else {
        GetRequestContext<String> getContext = new GetRequestContext<>();
        getContext.deferCacheWrite = deferredWrite;
        context = getContext;
        completion = statsAvroGenericStoreClient.get(getContext, key);
      }
      if (!deferredWrite) {
        context.requestSentTimestampNS = System.nanoTime() - TimeUnit.SECONDS.toNanos(121);
      }
      response.complete(
          new TransportClientResponse(
              1,
              CompressionStrategy.ZSTD_WITH_DICT,
              batchGet ? serializeCacheTestBatchResponse(compressed) : compressed));
      Object value = completion.get(5, TimeUnit.SECONDS);
      assertEquals(batchGet ? callback.values.get(key) : value, SINGLE_GET_VALUE_RESPONSE);
      if (deferredWrite) {
        context.requestSentTimestampNS = System.nanoTime() - TimeUnit.SECONDS.toNanos(121);
        Runnable write = batchGet
            ? ((BatchGetRequestContext<String, GenericRecord>) context).cacheWrites.remove(key)
            : ((GetRequestContext<String>) context).cacheWrite;
        assertNotNull(write);
        write.run();
      }

      if (batchGet) {
        Map<?, ?> values = (Map<?, ?>) statsAvroGenericStoreClient.batchGet(Collections.singleton(key)).get();
        assertEquals(values.get(key), SINGLE_GET_VALUE_RESPONSE);
      } else {
        assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      }
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      verify(mockedTransportClient, times(batchGet ? 0 : 2)).get(any());
      verify(mockedTransportClient, times(batchGet ? 2 : 0)).post(any(), any(), any());
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testStartupFailureDisablesCacheAndLeavesNoGauges() {
    MetricsRepository repository =
        new MetricsRepository(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig());
    try {
      ClientConfig<?, ?, ?> config = spy(
          new ClientConfig.ClientConfigBuilder<>().setStoreName(STORE_NAME)
              .setR2Client(getMockR2Client(false))
              .setD2Client(mock(D2Client.class))
              .setClusterDiscoveryD2Service("test_server_discovery")
              .setMetricsRepository(repository)
              .setMaxCacheSizeInBytes(1024)
              .build());
      FastClientStats stats = spy(config.getStats(RequestType.SINGLE_GET));
      doReturn(stats).when(config).getStats(RequestType.SINGLE_GET);
      StoreMetadata metadata = mock(StoreMetadata.class);
      doReturn(STORE_NAME).when(metadata).getStoreName();
      doReturn(CurrentVersionType.BATCH_ONLY).when(metadata).getCurrentVersionType();
      VeniceClientException failure = new VeniceClientException("metadata startup failed");
      doThrow(failure).when(metadata).start();

      try (DispatchingAvroGenericStoreClient<String, GenericRecord> client =
          new DispatchingAvroGenericStoreClient<>(metadata, config, mock(TransportClient.class))) {
        assertSame(expectThrows(VeniceClientException.class, client::start), failure);
        ArgumentCaptor<FastClientRecordCache> cacheCaptor = ArgumentCaptor.forClass(FastClientRecordCache.class);
        verify(stats).unregisterCacheGauges(cacheCaptor.capture());
        FastClientRecordCache cache = cacheCaptor.getValue();
        cache.onMetadataRefresh();
        byte[] key = new byte[] { 1 };
        cache.put(key, new byte[] { 2 }, 1, 1);
        assertEquals(cache.getEntryCount(), 0);
        assertNull(cache.get(key, 1));
        String gaugePrefix = ".test_store--cache_";
        assertNull(repository.getMetric(gaugePrefix + "estimated_entry_count.Gauge"));
        assertNull(repository.getMetric(gaugePrefix + "estimated_weight_in_bytes.Gauge"));
        assertNull(repository.getMetric(gaugePrefix + "configured_budget_in_bytes.Gauge"));
      }
    } finally {
      repository.close();
    }
  }

  @Test(dataProvider = "Two-True-and-False", dataProviderClass = DataProviderUtils.class, timeOut = TEST_TIMEOUT)
  public void testCloseAndRecreateCacheWithSharedMetricsRepository(boolean reuseConfig, boolean metadataCloseFails)
      throws Exception {
    MetricsRepository repository = null;
    try {
      setUpClient(false, false, false, true, TimeUnit.SECONDS.toMillis(30), 1024 * 1024);
      repository = clientConfig.getMetricsRepository();
      ArgumentCaptor<FastClientRecordCache> cacheCaptor = ArgumentCaptor.forClass(FastClientRecordCache.class);
      verify(clientConfig.getStats(RequestType.SINGLE_GET)).registerCacheGauges(cacheCaptor.capture());
      FastClientRecordCache oldCache = cacheCaptor.getValue();
      doReturn(CurrentVersionType.BATCH_ONLY).when(storeMetadata).getCurrentVersionType();
      oldCache.onMetadataRefresh();
      assertEquals(statsAvroGenericStoreClient.get("test_key").get(), SINGLE_GET_VALUE_RESPONSE);
      assertEquals(oldCache.getEntryCount(), 1);
      String gaugePrefix = ".test_store--cache_";
      Metric oldGauge = repository.getMetric(gaugePrefix + "estimated_entry_count.Gauge");
      assertNotNull(oldGauge);
      Metric hitRate = repository.getMetric(".test_store--cache_hit_key_count.Rate");
      DispatchingAvroGenericStoreClient oldClient = dispatchingAvroGenericStoreClient;
      if (metadataCloseFails) {
        doThrow(new IOException("metadata close failed")).doCallRealMethod().when(storeMetadata).close();
        expectThrows(VeniceClientException.class, oldClient::close);
      } else {
        oldClient.close();
      }
      assertEquals(oldCache.getEntryCount(), 0);
      assertNull(repository.getMetric(gaugePrefix + "estimated_entry_count.Gauge"));
      assertNull(repository.getMetric(gaugePrefix + "estimated_weight_in_bytes.Gauge"));
      assertNull(repository.getMetric(gaugePrefix + "configured_budget_in_bytes.Gauge"));
      assertSame(repository.getMetric(".test_store--cache_hit_key_count.Rate"), hitRate);
      tearDown();

      if (!reuseConfig) {
        clientConfig = clientConfigBuilder.setMaxCacheSizeInBytes(2048).build();
      }
      storeMetadata = RequestBasedMetadataTestUtils.getMockMetaData(
          clientConfig,
          STORE_NAME,
          getMockRouterBackedSchemaReader(),
          false,
          false,
          false,
          AvroCompatibilityHelper.parse(KEY_SCHEMA),
          STORE_VALUE_SCHEMA);
      dispatchingAvroGenericStoreClient =
          new DispatchingAvroGenericStoreClient(storeMetadata, clientConfig, mockedTransportClient);
      statsAvroGenericStoreClient = new StatsAvroGenericStoreClient(dispatchingAvroGenericStoreClient, clientConfig);
      statsAvroGenericStoreClient.start();
      oldClient.close();
      assertEquals(statsAvroGenericStoreClient.get("new_key_1").get(), SINGLE_GET_VALUE_RESPONSE);
      assertEquals(statsAvroGenericStoreClient.get("new_key_2").get(), SINGLE_GET_VALUE_RESPONSE);
      Metric newGauge = repository.getMetric(gaugePrefix + "estimated_entry_count.Gauge");
      assertNotNull(newGauge);
      assertTrue(newGauge != oldGauge);
      TestUtils.waitForNonDeterministicAssertion(5, TimeUnit.SECONDS, () -> assertEquals(newGauge.value(), 2.0));
      assertNull(repository.getMetric(gaugePrefix + "configured_budget_in_bytes.Gauge"));
    } finally {
      tearDown();
      if (repository != null) {
        repository.close();
      }
    }
  }

  @DataProvider
  public Object[][] cacheReadFailures() {
    return DataProviderUtils.allPermutationGenerator(
        new Object[] { "metadata", "metadata-runtime", "metadata-checked", "compressor", "missing-compressor",
            "decompression", "deserializer-metadata", "deserialization" },
        new Object[] { "value", "error", "missing" });
  }

  private ScheduledExecutorService captureMetadataRefresh(AtomicReference<Runnable> refresh) {
    ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
    doAnswer(invocation -> {
      refresh.set(invocation.getArgument(0));
      return mock(ScheduledFuture.class);
    }).when(executor).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    return executor;
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class, timeOut = TEST_TIMEOUT)
  public void testRecordCacheLifecycleFromServerMetadata(boolean hybrid) throws Exception {
    AtomicLong nanos = new AtomicLong();
    AtomicReference<Runnable> refresh = new AtomicReference<>();
    ScheduledExecutorService executor = captureMetadataRefresh(refresh);
    D2TransportClient metadataTransport = RequestBasedMetadataTestUtils.getMockD2TransportClient(
        STORE_NAME,
        false,
        AvroCompatibilityHelper.parse(KEY_SCHEMA),
        STORE_VALUE_SCHEMA,
        hybrid ? CurrentVersionType.HYBRID : CurrentVersionType.BATCH_ONLY);
    TransportClientResponse initialMetadata = metadataTransport.get("metadata/" + STORE_NAME).get();
    try {
      setUpClient(
          false,
          false,
          false,
          true,
          TimeUnit.SECONDS.toMillis(30),
          1024 * 1024,
          metadataTransport,
          nanos::get,
          executor);
      assertEquals(
          storeMetadata.getCurrentVersionType(),
          hybrid ? CurrentVersionType.HYBRID : CurrentVersionType.BATCH_ONLY);
      byte[] compressed = storeMetadata.getCompressor(CompressionStrategy.ZSTD_WITH_DICT, 1)
          .compress(VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE));
      doReturn(
          CompletableFuture
              .completedFuture(new TransportClientResponse(1, CompressionStrategy.ZSTD_WITH_DICT, compressed)))
          .when(mockedTransportClient)
          .get(any());
      String key = "test_key";
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      nanos.set(TimeUnit.SECONDS.toNanos(119));
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      verify(mockedTransportClient, times(1)).get(any());
      nanos.set(TimeUnit.SECONDS.toNanos(120));
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      int remoteReads = hybrid ? 2 : 1;
      verify(mockedTransportClient, times(remoteReads)).get(any());

      // An unchanged-version successful refresh clears hybrids, but preserves batch-only entries.
      refresh.get().run();
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      remoteReads += hybrid ? 1 : 0;
      verify(mockedTransportClient, times(remoteReads)).get(any());

      CompletableFuture<TransportClientResponse> failed = new CompletableFuture<>();
      failed.completeExceptionally(new VeniceClientException("metadata unavailable"));
      doReturn(failed).when(metadataTransport).get(any());
      refresh.get().run();
      refresh.get().run();
      nanos.set(TimeUnit.SECONDS.toNanos(239));
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      verify(mockedTransportClient, times(remoteReads)).get(any());
      nanos.set(TimeUnit.SECONDS.toNanos(240));
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      remoteReads += hybrid ? 1 : 0;
      verify(mockedTransportClient, times(remoteReads)).get(any());

      MetadataResponseRecord next = FastSerializerDeserializerFactory
          .getFastAvroSpecificDeserializer(MetadataResponseRecord.SCHEMA$, MetadataResponseRecord.class)
          .deserialize(initialMetadata.getBody());
      next.getVersionMetadata().setCurrentVersion(2);
      next.setVersions(Collections.singletonList(2));
      next.setCurrentVersionType((hybrid ? CurrentVersionType.BATCH_ONLY : CurrentVersionType.HYBRID).getValue());
      doReturn(
          CompletableFuture.completedFuture(
              new TransportClientResponse(
                  initialMetadata.getSchemaId(),
                  CompressionStrategy.NO_OP,
                  SerializerDeserializerFactory.getAvroGenericSerializer(MetadataResponseRecord.SCHEMA$)
                      .serialize(next))))
          .when(metadataTransport)
          .get(any());
      refresh.get().run();
      assertEquals(storeMetadata.getCurrentStoreVersion(), 2);
      assertEquals(
          storeMetadata.getCurrentVersionType(),
          hybrid ? CurrentVersionType.BATCH_ONLY : CurrentVersionType.HYBRID);
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      remoteReads++;
      verify(mockedTransportClient, times(remoteReads)).get(any());

      refresh.get().run();
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      remoteReads += hybrid ? 0 : 1;
      verify(mockedTransportClient, times(remoteReads)).get(any());
      nanos.set(TimeUnit.SECONDS.toNanos(360));
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      remoteReads += hybrid ? 0 : 1;
      verify(mockedTransportClient, times(remoteReads)).get(any());
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testHybridBatchRecordCacheRefreshFromServerMetadata() throws Exception {
    AtomicLong nanos = new AtomicLong();
    AtomicReference<Runnable> refresh = new AtomicReference<>();
    ScheduledExecutorService executor = captureMetadataRefresh(refresh);
    D2TransportClient metadataTransport = RequestBasedMetadataTestUtils.getMockD2TransportClient(
        STORE_NAME,
        false,
        AvroCompatibilityHelper.parse(KEY_SCHEMA),
        STORE_VALUE_SCHEMA,
        CurrentVersionType.HYBRID);
    TransportClientResponse initialMetadata = metadataTransport.get("metadata/" + STORE_NAME).get();
    try {
      setUpClient(
          false,
          false,
          false,
          true,
          TimeUnit.SECONDS.toMillis(30),
          1024 * 1024,
          metadataTransport,
          nanos::get,
          executor);
      assertEquals(storeMetadata.getCurrentVersionType(), CurrentVersionType.HYBRID);
      HelixLatencyAdaptiveGroupRoutingStrategy routingStrategy = setUpSizeAwareRouting();
      doReturn(0).when(storeMetadata).getPartitionId(eq(1), any(byte[].class));
      Set<String> keys = new LinkedHashSet<>(Arrays.asList("test_key_1", "test_key_2"));
      GenericRecord original = GenericData.get().deepCopy(STORE_VALUE_SCHEMA, SINGLE_GET_VALUE_RESPONSE);
      original.put("name", "before_refresh");
      GenericRecord updated = GenericData.get().deepCopy(STORE_VALUE_SCHEMA, original);
      updated.put("name", "after_refresh");
      CompletableFuture<TransportClientResponse> failed = new CompletableFuture<>();
      failed.completeExceptionally(new VeniceClientException("metadata unavailable"));

      for (int request = 0; request < 5; request++) {
        // Stay below the 120-second TTL so only a successful refresh can invalidate these entries.
        nanos.set(TimeUnit.SECONDS.toNanos(request * 20L));
        if (request == 2) {
          doReturn(failed).when(metadataTransport).get(any());
          refresh.get().run();
        } else if (request == 3) {
          doReturn(CompletableFuture.completedFuture(initialMetadata)).when(metadataTransport).get(any());
          refresh.get().run();
        }
        assertEquals(storeMetadata.getCurrentStoreVersion(), 1);
        GenericRecord expected = request < 3 ? original : updated;
        if (request == 0 || request == 3) {
          byte[] compressed = storeMetadata.getCompressor(CompressionStrategy.ZSTD_WITH_DICT, 1)
              .compress(VALUE_SERIALIZER.serialize(expected));
          doReturn(
              CompletableFuture.completedFuture(
                  new TransportClientResponse(
                      1,
                      CompressionStrategy.ZSTD_WITH_DICT,
                      serializeCacheTestBatchResponse(compressed, compressed))))
              .when(mockedTransportClient)
              .post(any(), any(), any());
        }
        BatchGetRequestContext<String, GenericRecord> context = new BatchGetRequestContext<>(keys.size(), false);
        CacheTestCallback callback = new CacheTestCallback();
        statsAvroGenericStoreClient.streamingBatchGet(context, keys, callback);
        callback.completion.get(1, TimeUnit.SECONDS);
        assertEquals(callback.values.keySet(), keys);
        assertEquals(callback.calls.keySet(), keys);
        for (String key: keys) {
          assertEquals(callback.values.get(key), expected);
          assertEquals(callback.calls.get(key), Integer.valueOf(1));
        }
        assertEquals(callback.completionCount, 1);
        assertEquals(context.getKeyCount(), keys.size());
        assertEquals(context.successRequestKeyCount.get(), keys.size());
        if (request == 0 || request == 3) {
          assertEquals(context.getRoutes().size(), 1);
          assertEquals(context.getKeys(), keys);
          verify(routingStrategy).getHelixGroupId(context.getRequestId(), -1, keys.size());
        } else {
          assertNull(context.getResultFuture(), "Full cache hits must not start remote latency tracking");
        }
        int remoteRequests = request < 3 ? 1 : 2;
        verify(mockedTransportClient, times(remoteRequests)).post(any(), any(), any());
        verify(routingStrategy, times(remoteRequests)).trackRequest(any());
        assertRoutingLatencySamples(2, remoteRequests);
        assertRoutingLatencySamples(1, 0);
      }
      verify(mockedTransportClient, never()).get(any());
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testRecordCacheUpdatesUnknownCurrentVersionTypeOnRefresh() throws Exception {
    AtomicReference<Runnable> refresh = new AtomicReference<>();
    ScheduledExecutorService executor = captureMetadataRefresh(refresh);
    D2TransportClient metadataTransport = RequestBasedMetadataTestUtils.getMockD2TransportClient(
        STORE_NAME,
        false,
        AvroCompatibilityHelper.parse(KEY_SCHEMA),
        STORE_VALUE_SCHEMA,
        CurrentVersionType.UNKNOWN);
    TransportClientResponse initialMetadata = metadataTransport.get("metadata/" + STORE_NAME).get();
    try {
      setUpClient(
          false,
          false,
          false,
          true,
          TimeUnit.SECONDS.toMillis(30),
          1024 * 1024,
          metadataTransport,
          () -> 0,
          executor);
      byte[] compressed = storeMetadata.getCompressor(CompressionStrategy.ZSTD_WITH_DICT, 1)
          .compress(VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE));
      doReturn(
          CompletableFuture
              .completedFuture(new TransportClientResponse(1, CompressionStrategy.ZSTD_WITH_DICT, compressed)))
          .when(mockedTransportClient)
          .get(any());
      assertEquals(storeMetadata.getCurrentVersionType(), CurrentVersionType.UNKNOWN);
      assertEquals(statsAvroGenericStoreClient.get("test_key").get(), SINGLE_GET_VALUE_RESPONSE);
      assertEquals(statsAvroGenericStoreClient.get("test_key").get(), SINGLE_GET_VALUE_RESPONSE);
      verify(mockedTransportClient, times(2)).get(any());
      MetadataResponseRecord next = FastSerializerDeserializerFactory
          .getFastAvroSpecificDeserializer(MetadataResponseRecord.SCHEMA$, MetadataResponseRecord.class)
          .deserialize(initialMetadata.getBody());
      next.setCurrentVersionType(CurrentVersionType.HYBRID.getValue());
      doReturn(
          CompletableFuture.completedFuture(
              new TransportClientResponse(
                  initialMetadata.getSchemaId(),
                  CompressionStrategy.NO_OP,
                  SerializerDeserializerFactory.getAvroGenericSerializer(MetadataResponseRecord.SCHEMA$)
                      .serialize(next))))
          .when(metadataTransport)
          .get(any());
      refresh.get().run();
      assertEquals(storeMetadata.getCurrentStoreVersion(), 1);
      assertEquals(storeMetadata.getCurrentVersionType(), CurrentVersionType.HYBRID);
      assertEquals(statsAvroGenericStoreClient.get("test_key").get(), SINGLE_GET_VALUE_RESPONSE);
      assertEquals(statsAvroGenericStoreClient.get("test_key").get(), SINGLE_GET_VALUE_RESPONSE);
      verify(mockedTransportClient, times(3)).get(any());
    } finally {
      tearDown();
    }
  }

  private void setUpRecordCache() throws Exception {
    setUpClient(false, false, false, true, TimeUnit.SECONDS.toMillis(30), 1024 * 1024);
    doReturn(CompressionStrategy.NO_OP).when(storeMetadata).getCompressionStrategy(1);
  }

  private HelixLatencyAdaptiveGroupRoutingStrategy setUpSizeAwareRouting() {
    TreeMap<Integer, Integer> buckets = new TreeMap<>();
    buckets.put(1, 10);
    buckets.put(2, 100);
    HelixLatencyAdaptiveGroupRoutingStrategy strategy = spy(
        new HelixLatencyAdaptiveGroupRoutingStrategy(
            storeMetadata.getInstanceHealthMonitor(),
            clientConfig.getMetricsRepository(),
            STORE_NAME,
            buckets,
            0.25,
            1.0,
            10,
            null));
    // Match the metadata fixture's groups, including the mapping restored by metadata refresh.
    Map<String, Integer> groups = new HashMap<>();
    groups.put(REPLICA1_NAME, 0);
    groups.put(REPLICA2_NAME, 1);
    strategy.updateHelixGroupInfo(groups);
    ((AbstractStoreMetadata) storeMetadata).setRoutingStrategy(strategy);
    return strategy;
  }

  private void assertRoutingLatencySamples(int bucket, int expected) {
    // The application callback can finish before the asynchronous decoder completes latency tracking.
    // Await sample publication, never a particular measured latency or randomized group choice.
    TestUtils.waitForNonDeterministicAssertion(5, TimeUnit.SECONDS, () -> {
      double samples = 0;
      for (int group = 0; group < 2; group++) {
        Metric count = clientConfig.getMetricsRepository()
            .getMetric(
                "." + STORE_NAME + "_HelixGroupStats--group_" + group + "_bucket_" + bucket
                    + "_routing_response_waiting_time.Count");
        if (count != null) {
          samples += count.value();
        }
      }
      assertEquals(samples, (double) expected, "Unexpected remote latency sample count in bucket " + bucket);
    });
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testBatchPinsVersionBeforeCacheScanAndKeepsItForRouting() throws Exception {
    try {
      setUpRecordCache();
      String hit = "test_key_1";
      String miss = "test_key_2";
      assertEquals(statsAvroGenericStoreClient.get(hit).get(), SINGLE_GET_VALUE_RESPONSE);
      HelixLatencyAdaptiveGroupRoutingStrategy routingStrategy = setUpSizeAwareRouting();
      doAnswer(ignored -> {
        // Metadata changes while decoding the first cache hit, before the missed key is routed.
        doReturn(2).when(storeMetadata).getCurrentStoreVersion();
        return CompressionStrategy.NO_OP;
      }).when(storeMetadata).getCompressionStrategy(1);
      CompletableFuture<TransportClientResponse> remote = new CompletableFuture<>();
      doReturn(remote).when(mockedTransportClient).post(any(), any(), any());
      BatchGetRequestContext<String, GenericRecord> context = new BatchGetRequestContext<>(2, false);
      CacheTestCallback callback = new CacheTestCallback();
      statsAvroGenericStoreClient.streamingBatchGet(context, new LinkedHashSet<>(Arrays.asList(hit, miss)), callback);
      assertEquals(callback.values, Collections.singletonMap(hit, SINGLE_GET_VALUE_RESPONSE));
      assertEquals(context.getCurrentVersion(), 1);
      assertEquals(storeMetadata.getCurrentStoreVersion(), 2);
      assertEquals(context.getKeys(), Collections.singleton(miss));
      assertEquals(context.getKeyCount(), 2, "Cache filtering must preserve the logical request size");
      verify(routingStrategy).getHelixGroupId(context.getRequestId(), -1, 1);
      verify(mockedTransportClient).post(contains("/test_store_v1"), any(), any());
      remote.complete(
          new TransportClientResponse(
              1,
              CompressionStrategy.NO_OP,
              serializeCacheTestBatchResponse(VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE))));
      callback.completion.get(1, TimeUnit.SECONDS);
      assertEquals(callback.values.size(), 2);
      assertEquals(callback.completionCount, 1);
      assertEquals(context.successRequestKeyCount.get(), 2);
      assertFalse(context.hasPartialResponseFailure());
      assertFalse(context.isRetryTriggered());
      verify(clientConfig.getStats(RequestType.MULTI_GET_STREAMING)).recordRequestKeyCount(2);
      assertRoutingLatencySamples(1, 1);
      assertRoutingLatencySamples(2, 0);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testBatchGetLimitIncludesCachedKeys() throws Exception {
    try {
      setUpRecordCache();
      Set<String> keys = new HashSet<>(Arrays.asList("test_key_1", "test_key_2"));
      for (String key: keys) {
        assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      }
      doReturn(1).when(storeMetadata).getBatchGetLimit();
      BatchGetRequestContext<String, GenericRecord> context = new BatchGetRequestContext<>(keys.size(), false);
      CacheTestCallback callback = new CacheTestCallback();

      statsAvroGenericStoreClient.streamingBatchGet(context, keys, callback);

      assertTrue(
          expectThrows(ExecutionException.class, () -> callback.completion.get(1, TimeUnit.SECONDS))
              .getCause() instanceof VeniceKeyCountLimitException);
      assertEquals(callback.completionCount, 1);
      assertTrue(callback.calls.isEmpty());
      assertEquals(context.successRequestKeyCount.get(), 0);
      verify(mockedTransportClient, times(2)).get(any());
      verify(mockedTransportClient, never()).post(any(), any(), any());
    } finally {
      tearDown();
    }
  }

  private byte[] serializeCacheTestBatchResponse(byte[]... values) {
    List<MultiGetResponseRecordV1> records = new ArrayList<>();
    for (int i = 0; i < values.length; i++) {
      MultiGetResponseRecordV1 record = new MultiGetResponseRecordV1();
      record.setKeyIndex(i);
      record.setSchemaId(1);
      record.setValue(ByteBuffer.wrap(values[i]));
      records.add(record);
    }
    return MULTI_GET_RESPONSE_SERIALIZER.serializeObjects(records);
  }

  @Test(dataProvider = "Two-True-and-False", dataProviderClass = DataProviderUtils.class, timeOut = TEST_TIMEOUT)
  public void testMalformedServerRecordIsNotCached(boolean batchGet, boolean compressed) throws Exception {
    try {
      setUpRecordCache();
      CompressionStrategy strategy = compressed ? CompressionStrategy.ZSTD_WITH_DICT : CompressionStrategy.NO_OP;
      doReturn(strategy).when(storeMetadata).getCompressionStrategy(1);
      String key = "test_key";
      TransportClientResponse malformedResponse = new TransportClientResponse(
          1,
          strategy,
          batchGet ? serializeCacheTestBatchResponse(new byte[0]) : new byte[0]);
      CompletableFuture<TransportClientResponse> retry = new CompletableFuture<>();
      if (batchGet) {
        doReturn(CompletableFuture.completedFuture(malformedResponse), retry).when(mockedTransportClient)
            .post(any(), any(), any());
      } else {
        doReturn(CompletableFuture.completedFuture(malformedResponse), retry).when(mockedTransportClient).get(any());
      }
      expectThrows(
          ExecutionException.class,
          () -> (batchGet
              ? statsAvroGenericStoreClient.batchGet(Collections.singleton(key))
              : statsAvroGenericStoreClient.get(key)).get(1, TimeUnit.SECONDS));

      CompletableFuture<?> result = batchGet
          ? statsAvroGenericStoreClient.batchGet(Collections.singleton(key))
          : statsAvroGenericStoreClient.get(key);
      assertFalse(result.isDone());
      // A cached malformed record would trigger cache decoding before falling back to transport.
      verify(storeMetadata, never()).getCompressionStrategy(1);
      byte[] validValue =
          storeMetadata.getCompressor(strategy, 1).compress(VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE));
      retry.complete(
          new TransportClientResponse(
              1,
              strategy,
              batchGet ? serializeCacheTestBatchResponse(validValue) : validValue));
      assertEquals(
          result.get(1, TimeUnit.SECONDS),
          batchGet ? Collections.singletonMap(key, SINGLE_GET_VALUE_RESPONSE) : SINGLE_GET_VALUE_RESPONSE);
      assertEquals(statsAvroGenericStoreClient.get(key).get(1, TimeUnit.SECONDS), SINGLE_GET_VALUE_RESPONSE);
      verify(mockedTransportClient, times(batchGet ? 0 : 2)).get(any());
      verify(mockedTransportClient, times(batchGet ? 2 : 0)).post(any(), any(), any());
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testBatchCachesValidRecordBeforeLaterRecordFailsDecoding() throws Exception {
    try {
      setUpRecordCache();
      doReturn(0).when(storeMetadata).getPartitionId(eq(1), any(byte[].class));
      CompletableFuture<TransportClientResponse> transport = new CompletableFuture<>();
      doReturn(transport).when(mockedTransportClient).post(any(), any(), any());
      Set<String> keys = new HashSet<>(Arrays.asList("test_key_1", "test_key_2"));
      BatchGetRequestContext<String, GenericRecord> context = new BatchGetRequestContext<>(keys.size(), false);
      CacheTestCallback callback = new CacheTestCallback();
      statsAvroGenericStoreClient.streamingBatchGet(context, keys, callback);
      assertEquals(context.getRoutes().size(), 1);
      List<MultiKeyRequestContext.KeyInfo<String>> keyInfos =
          context.keysForRoutes(context.getRoutes().iterator().next());
      String validKey = keyInfos.get(0).getKey();
      String malformedKey = keyInfos.get(1).getKey();
      byte[] validValue = VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE);
      transport.complete(
          new TransportClientResponse(
              1,
              CompressionStrategy.NO_OP,
              serializeCacheTestBatchResponse(validValue, new byte[0])));
      expectThrows(ExecutionException.class, () -> callback.completion.get(1, TimeUnit.SECONDS));
      assertEquals(callback.values, Collections.singletonMap(validKey, SINGLE_GET_VALUE_RESPONSE));
      assertEquals(statsAvroGenericStoreClient.get(validKey).get(1, TimeUnit.SECONDS), SINGLE_GET_VALUE_RESPONSE);
      verify(mockedTransportClient, never()).get(any());

      CompletableFuture<TransportClientResponse> retry = new CompletableFuture<>();
      doReturn(retry).when(mockedTransportClient).post(any(), any(), any());
      CompletableFuture<?> result = statsAvroGenericStoreClient.batchGet(Collections.singleton(malformedKey));
      assertFalse(result.isDone());
      verify(storeMetadata, times(1)).getCompressionStrategy(1);
      verify(mockedTransportClient, times(2)).post(any(), any(), any());
      byte[] retryBody = serializeCacheTestBatchResponse(validValue);
      retry.complete(new TransportClientResponse(1, CompressionStrategy.NO_OP, retryBody));
      assertEquals(result.get(1, TimeUnit.SECONDS), Collections.singletonMap(malformedKey, SINGLE_GET_VALUE_RESPONSE));
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testBatchCachesDecodedRecordEvenWhenApplicationCallbackThrows() throws Exception {
    try {
      setUpRecordCache();
      String key = "test_key";
      doReturn(
          CompletableFuture.completedFuture(
              new TransportClientResponse(
                  1,
                  CompressionStrategy.NO_OP,
                  serializeCacheTestBatchResponse(VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE)))))
          .when(mockedTransportClient)
          .post(any(), any(), any());
      CacheTestCallback callback = new CacheTestCallback() {
        @Override
        public void onRecordReceived(String receivedKey, GenericRecord value) {
          throw new VeniceClientException("Application callback failed");
        }
      };
      dispatchingAvroGenericStoreClient
          .streamingBatchGet(new BatchGetRequestContext<>(1, false), Collections.singleton(key), callback);
      expectThrows(ExecutionException.class, () -> callback.completion.get(1, TimeUnit.SECONDS));
      assertEquals(statsAvroGenericStoreClient.get(key).get(1, TimeUnit.SECONDS), SINGLE_GET_VALUE_RESPONSE);
      verify(mockedTransportClient, never()).get(any());
      verify(mockedTransportClient).post(any(), any(), any());
    } finally {
      tearDown();
    }
  }

  private void failNextCacheRead(String failure) throws Exception {
    VeniceCompressor compressor = storeMetadata.getCompressor(CompressionStrategy.NO_OP, 1);
    switch (failure) {
      case "metadata":
        doThrow(new VeniceClientException("Unknown version: 1")).doReturn(CompressionStrategy.NO_OP)
            .when(storeMetadata)
            .getCompressionStrategy(1);
        break;
      case "metadata-runtime":
      case "metadata-checked":
        doAnswer(invocation -> {
          throw failure.equals("metadata-checked")
              ? new Exception("Cache metadata unavailable")
              : new IllegalStateException("Cache metadata unavailable");
        }).doReturn(CompressionStrategy.NO_OP).when(storeMetadata).getCompressionStrategy(1);
        break;
      case "compressor":
        doThrow(new VeniceClientException("No dictionary available")).doReturn(compressor)
            .when(storeMetadata)
            .getCompressor(CompressionStrategy.NO_OP, 1);
        break;
      case "missing-compressor":
        doReturn(null, compressor).when(storeMetadata).getCompressor(CompressionStrategy.NO_OP, 1);
        break;
      case "decompression":
        VeniceCompressor failingCompressor = mock(VeniceCompressor.class);
        doThrow(new IOException("Unable to decompress cached bytes")).when(failingCompressor)
            .decompress(any(ByteBuffer.class));
        doReturn(failingCompressor, compressor).when(storeMetadata).getCompressor(CompressionStrategy.NO_OP, 1);
        break;
      case "deserialization":
        RecordDeserializer deserializer = mock(RecordDeserializer.class);
        doThrow(new VeniceSerializationException("Unable to deserialize cached bytes")).when(deserializer)
            .deserialize(any(ByteBuffer.class));
        dispatchingAvroGenericStoreClient.storeDeserializerCache =
            spy(dispatchingAvroGenericStoreClient.storeDeserializerCache);
        doReturn(deserializer).doCallRealMethod()
            .when(dispatchingAvroGenericStoreClient.storeDeserializerCache)
            .getDeserializer(1, 1);
        break;
      case "deserializer-metadata":
        dispatchingAvroGenericStoreClient.storeDeserializerCache =
            spy(dispatchingAvroGenericStoreClient.storeDeserializerCache);
        doThrow(new VeniceClientException("Writer schema unavailable")).doCallRealMethod()
            .when(dispatchingAvroGenericStoreClient.storeDeserializerCache)
            .getDeserializer(1, 1);
        break;
      default:
        throw new AssertionError("Unknown cache failure: " + failure);
    }
  }

  private void assertCacheFailureMetrics(RequestType type) {
    FastClientStats stats = clientConfig.getStats(type);
    verify(stats).recordCacheReadFailure();
    assertTrue(
        metrics.get(ClientTestUtils.getMetricPrefix(STORE_NAME, type) + "cache_read_failure.OccurrenceRate")
            .value() > 0);
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testCacheFailureLogsAreThrottledAndPinnedVersionHitsAreSilent() throws Exception {
    Logger logger = (Logger) LogManager.getLogger(DispatchingAvroGenericStoreClient.class);
    Level previousLevel = logger.getLevel();
    InMemoryLogAppender appender = new InMemoryLogAppender.Builder().build();
    appender.start();
    logger.addAppender(appender);
    logger.setLevel(Level.INFO);
    try {
      setUpRecordCache();
      String key = "test_key_1";
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      RedundantExceptionFilter.getRedundantExceptionFilter().clearBitSet();
      for (int i = 0; i < 2; i++) {
        failNextCacheRead("metadata");
        assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      }
      doReturn(
          CompletableFuture.completedFuture(
              new TransportClientResponse(
                  1,
                  CompressionStrategy.NO_OP,
                  serializeBatchGetResponse(Collections.singleton(key)))))
          .when(mockedTransportClient)
          .post(any(), any(), any());

      // A retry pinned to v1 must use the v1 cache entry, regardless of the latest metadata version.
      for (int version = 2; version <= 3; version++) {
        doReturn(version).when(storeMetadata).getCurrentStoreVersion();
        BatchGetRequestContext<String, GenericRecord> context = new BatchGetRequestContext<>(1, false);
        context.setCurrentVersion(1);
        CacheTestCallback callback = new CacheTestCallback();
        dispatchingAvroGenericStoreClient.streamingBatchGet(context, Collections.singleton(key), callback);
        callback.completion.get(1, TimeUnit.SECONDS);
        assertEquals(callback.values.get(key), SINGLE_GET_VALUE_RESPONSE);
        assertEquals(callback.calls.get(key), Integer.valueOf(1));
      }
      List<String> cacheLogs = new ArrayList<>();
      for (String message: appender.getLogs()) {
        if (message.startsWith("Record cache read failed") || message.startsWith("Record cache version mismatch")) {
          cacheLogs.add(message);
        }
      }
      assertEquals(cacheLogs.size(), 1);
      assertTrue(cacheLogs.get(0).contains("reason METADATA"));
      verify(clientConfig.getStats(RequestType.SINGLE_GET), times(2)).recordCacheReadFailure();
      verify(clientConfig.getStats(RequestType.MULTI_GET_STREAMING), never()).recordCacheReadFailure();
      verify(clientConfig.getStats(RequestType.MULTI_GET_STREAMING), times(2)).recordCacheHitLatency(anyDouble());
      verify(mockedTransportClient, never()).post(any(), any(), any());
    } finally {
      logger.removeAppender(appender);
      logger.setLevel(previousLevel);
      appender.stop();
      tearDown();
    }
  }

  @Test(dataProvider = "cacheReadFailures", timeOut = TEST_TIMEOUT)
  public void testSingleGetCacheReadFailureFallsBack(String failure, String remoteOutcome) throws Exception {
    try {
      setUpRecordCache();
      String key = "test_key";
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      failNextCacheRead(failure);
      CompletableFuture<TransportClientResponse> transport = new CompletableFuture<>();
      doReturn(transport).when(mockedTransportClient).get(any());

      GetRequestContext<String> context = new GetRequestContext<>();
      CompletableFuture<GenericRecord> result = statsAvroGenericStoreClient.get(context, key);
      assertFalse(result.isDone());
      assertEquals(context.successRequestKeyCount.get(), 0);
      String prefix = ClientTestUtils.getMetricPrefix(STORE_NAME, RequestType.SINGLE_GET);
      assertEquals(metrics.get(prefix + "cache_hit_key_count.Rate").value(), 0.0);
      verify(mockedTransportClient, times(2)).get(any());
      assertTrue(context.requestUri.contains("/test_store_v1/"), "Fallback must keep the routed version");
      verify(clientConfig.getStats(RequestType.SINGLE_GET), never()).recordCacheHitLatency(anyDouble());
      assertTrue(Double.isNaN(metrics.get(prefix + "cache_hit_latency.Avg").value()));

      if ("error".equals(remoteOutcome)) {
        VeniceClientException transportFailure = new VeniceClientException("Fallback transport failed");
        transport.completeExceptionally(transportFailure);
        assertSame(
            expectThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS)).getCause(),
            transportFailure);
        assertTrue(context.resultFuture.isCompletedExceptionally());
        assertEquals(context.successRequestKeyCount.get(), 0);
        assertTrue(metrics.get(prefix + "unhealthy_request.OccurrenceRate").value() > 0);
      } else if ("missing".equals(remoteOutcome)) {
        transport.complete(null);
        assertNull(result.get(1, TimeUnit.SECONDS));
      } else {
        transport.complete(
            new TransportClientResponse(
                1,
                CompressionStrategy.NO_OP,
                VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE)));
        assertEquals(result.get(1, TimeUnit.SECONDS), SINGLE_GET_VALUE_RESPONSE);
        assertEquals(context.successRequestKeyCount.get(), 1);
        assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
        verify(mockedTransportClient, times(2)).get(any());
      }
      assertCacheFailureMetrics(RequestType.SINGLE_GET);
      if (!"value".equals(remoteOutcome)) {
        assertCacheEntryAfterFailedRead(key, failure);
      }
    } finally {
      tearDown();
    }
  }

  private void assertCacheEntryAfterFailedRead(String key, String failure) throws Exception {
    CompletableFuture<TransportClientResponse> nextRemote = new CompletableFuture<>();
    doReturn(nextRemote).when(mockedTransportClient).get(any());
    CompletableFuture<GenericRecord> nextRead = statsAvroGenericStoreClient.get(key);
    if ("decompression".equals(failure) || "deserialization".equals(failure)) {
      assertFalse(nextRead.isDone(), "Failed bytes must be removed even if the fallback returned no value");
      nextRemote.complete(null);
      assertNull(nextRead.get(1, TimeUnit.SECONDS));
    } else {
      assertEquals(
          nextRead.get(1, TimeUnit.SECONDS),
          SINGLE_GET_VALUE_RESPONSE,
          "Transient metadata failures must preserve usable cached bytes");
    }
  }

  private static class CacheTestCallback implements StreamingCallback<String, GenericRecord> {
    final Map<String, GenericRecord> values = new HashMap<>();
    final Map<String, Integer> calls = new HashMap<>();
    final CompletableFuture<Void> completion = new CompletableFuture<>();
    int completionCount;

    @Override
    public void onRecordReceived(String key, GenericRecord value) {
      values.put(key, value);
      calls.merge(key, 1, Integer::sum);
    }

    @Override
    public void onCompletion(Optional<Exception> exception) {
      completionCount++;
      if (exception.isPresent()) {
        completion.completeExceptionally(exception.get());
      } else {
        completion.complete(null);
      }
    }
  }

  @Test(dataProvider = "cacheReadFailures", timeOut = TEST_TIMEOUT)
  public void testBatchGetCacheReadFailureFallsBack(String failure, String remoteOutcome) throws Exception {
    boolean transportFails = "error".equals(remoteOutcome);
    try {
      setUpRecordCache();
      String failedKey = "test_key_1";
      String cachedKey = "test_key_2";
      Set<String> keys = new LinkedHashSet<>(Arrays.asList(failedKey, cachedKey));
      for (String key: keys) {
        assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      }
      failNextCacheRead(failure);
      CompletableFuture<TransportClientResponse> transport = new CompletableFuture<>();
      doReturn(transport).when(mockedTransportClient).post(any(), any(), any());
      BatchGetRequestContext<String, GenericRecord> context = new BatchGetRequestContext<>(keys.size(), false);
      CacheTestCallback callback = new CacheTestCallback();

      statsAvroGenericStoreClient.streamingBatchGet(context, keys, callback);
      assertFalse(callback.completion.isDone());
      assertEquals(callback.values, Collections.singletonMap(cachedKey, SINGLE_GET_VALUE_RESPONSE));
      assertEquals(context.successRequestKeyCount.get(), 1);
      assertEquals(context.getKeys(), Collections.singleton(failedKey));
      ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);
      verify(mockedTransportClient).post(any(), any(), body.capture());
      List<ByteBuffer> sentKeys = new ArrayList<>();
      RecordDeserializer<MultiGetRouterRequestKeyV1> requestDeserializer = FastSerializerDeserializerFactory
          .getFastAvroSpecificDeserializer(MultiGetRouterRequestKeyV1.SCHEMA$, MultiGetRouterRequestKeyV1.class);
      for (MultiGetRouterRequestKeyV1 sent: requestDeserializer.deserializeObjects(body.getValue())) {
        sentKeys.add(sent.getKeyBytes());
      }
      assertEquals(
          sentKeys,
          Collections.singletonList(
              ByteBuffer.wrap(
                  FastSerializerDeserializerFactory.getFastAvroGenericSerializer(storeMetadata.getKeySchema())
                      .serialize(failedKey))));

      if (transportFails) {
        transport.completeExceptionally(new VeniceClientException("Fallback transport failed"));
        expectThrows(ExecutionException.class, () -> callback.completion.get(1, TimeUnit.SECONDS));
        assertTrue(context.resultFuture.isCompletedExceptionally());
        assertEquals(context.successRequestKeyCount.get(), 1);
        assertEquals(callback.calls, Collections.singletonMap(cachedKey, 1));
      } else if ("missing".equals(remoteOutcome)) {
        transport
            .complete(new TransportClientResponse(1, CompressionStrategy.NO_OP, serializeCacheTestBatchResponse()));
        callback.completion.get(1, TimeUnit.SECONDS);
        assertTrue(callback.values.containsKey(failedKey));
        assertNull(callback.values.get(failedKey));
      } else {
        transport.complete(
            new TransportClientResponse(
                1,
                CompressionStrategy.NO_OP,
                serializeBatchGetResponse(Collections.singleton(failedKey))));
        callback.completion.get(1, TimeUnit.SECONDS);
        assertEquals(context.successRequestKeyCount.get(), 2);
        assertEquals(callback.values.get(failedKey), BATCH_GET_VALUE_RESPONSE.get(failedKey));
        assertEquals(callback.calls, new HashMap<String, Integer>() {
          {
            put(failedKey, 1);
            put(cachedKey, 1);
          }
        });
        assertTrue(context.resultFuture.isDone());
      }
      assertEquals(callback.completionCount, 1);
      String prefix = ClientTestUtils.getMetricPrefix(STORE_NAME, RequestType.MULTI_GET_STREAMING);
      assertTrue(metrics.get(prefix + "cache_hit_key_count.Rate").value() > 0);
      assertTrue(
          metrics.get(prefix + (transportFails ? "unhealthy" : "healthy") + "_request.OccurrenceRate").value() > 0);
      verify(mockedTransportClient).post(any(), any(), any());
      assertCacheFailureMetrics(RequestType.MULTI_GET_STREAMING);
      verify(clientConfig.getStats(RequestType.MULTI_GET_STREAMING)).recordCacheHitLatency(anyDouble());
      if (!"value".equals(remoteOutcome)) {
        assertCacheEntryAfterFailedRead(failedKey, failure);
      }
    } finally {
      tearDown();
    }
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class, timeOut = TEST_TIMEOUT)
  public void testCacheFallbackCompletesThroughRetryChain(boolean transportFails) throws Exception {
    try {
      setUpRecordCache();
      String key = "test_key_1";
      assertEquals(statsAvroGenericStoreClient.get(key).get(), SINGLE_GET_VALUE_RESPONSE);
      failNextCacheRead("metadata");
      CompletableFuture<TransportClientResponse> transport = new CompletableFuture<>();
      doReturn(transport).when(mockedTransportClient).post(any(), any(), any());
      TimeoutProcessor timer = mock(TimeoutProcessor.class);
      TimeoutProcessor.TimeoutFuture scheduled = mock(TimeoutProcessor.TimeoutFuture.class);
      ArgumentCaptor<Runnable> retryTask = ArgumentCaptor.forClass(Runnable.class);
      doReturn(scheduled).when(timer).schedule(retryTask.capture(), anyLong(), any());
      try (RetriableAvroGenericStoreClient retry =
          new RetriableAvroGenericStoreClient(dispatchingAvroGenericStoreClient, clientConfig, timer)) {
        StatsAvroGenericStoreClient chain = new StatsAvroGenericStoreClient(retry, clientConfig);
        BatchGetRequestContext<String, GenericRecord> context = new BatchGetRequestContext<>(1, false);
        CompletableFuture<Map<String, GenericRecord>> result = chain.batchGet(context, Collections.singleton(key));
        assertFalse(result.isDone());
        verify(timer).schedule(any(), anyLong(), any());
        if (transportFails) {
          transport.completeExceptionally(new VeniceClientException("Fallback transport failed"));
          assertFalse(result.isDone(), "The retry must still get a chance to complete the request");
          failNextCacheRead("metadata");
          retryTask.getValue().run();
          expectThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS));
          assertEquals(context.successRequestKeyCount.get(), 0);
        } else {
          transport.complete(
              new TransportClientResponse(
                  1,
                  CompressionStrategy.NO_OP,
                  serializeBatchGetResponse(Collections.singleton(key))));
          assertEquals(
              result.get(1, TimeUnit.SECONDS),
              Collections.singletonMap(key, BATCH_GET_VALUE_RESPONSE.get(key)));
          assertEquals(context.successRequestKeyCount.get(), 1);
        }
        assertTrue(context.resultFuture.isDone());
        verify(scheduled).cancel();
        String prefix = ClientTestUtils.getMetricPrefix(STORE_NAME, RequestType.MULTI_GET_STREAMING);
        assertTrue(
            metrics.get(prefix + (transportFails ? "unhealthy" : "healthy") + "_request.OccurrenceRate").value() > 0);
      }
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testCacheHitDoesNotCatchApplicationCallbackException() throws Exception {
    try {
      setUpRecordCache();
      String key = "test_key";
      statsAvroGenericStoreClient.get(key).get();
      StreamingCallback<String, GenericRecord> callback = mock(StreamingCallback.class);
      VeniceClientException callbackFailure = new VeniceClientException("Application callback failed");
      doThrow(callbackFailure).when(callback).onRecordReceived(eq(key), any());
      assertSame(
          expectThrows(
              VeniceClientException.class,
              () -> dispatchingAvroGenericStoreClient.streamingBatchGet(Collections.singleton(key), callback)),
          callbackFailure);
      verify(callback).onRecordReceived(key, SINGLE_GET_VALUE_RESPONSE);
      verify(callback, never()).onCompletion(any());
      verify(mockedTransportClient, never()).post(any(), any(), any());
      verify(clientConfig.getStats(RequestType.MULTI_GET_STREAMING), never()).recordCacheReadFailure();
      verify(clientConfig.getStats(RequestType.MULTI_GET_STREAMING)).recordCacheHitLatency(anyDouble());
    } finally {
      tearDown();
    }
  }

  /**
   * Exercises the Fast Client implementation of {@code decompressAndDeserialize} with a ZSTD-with-dictionary
   * version — the production path. The wire format expected by the seam is {@code [4-byte BE schemaId][compressed
   * Avro]}, matching {@code DualWriteVeniceWriter#toRocksDbFormattedValue}. The test constructs that exact layout
   * using the metadata-owned compressor and asserts the round-trip recovers the original record. This is the ZSTD
   * coverage the thin-client base cannot offer because it lacks a metadata refresh loop.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testDecompressAndDeserializeRoundTripsZstdWithDictOnFastClient() throws Exception {
    try {
      setUpClient();
      byte[] uncompressed = VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE);
      VeniceCompressor zstdCompressor = storeMetadata.getCompressor(CompressionStrategy.ZSTD_WITH_DICT, 1);
      byte[] compressedBody = zstdCompressor.compress(uncompressed);

      // Wire format: 4-byte BE schemaId prefix + compressed Avro body.
      int writerSchemaId = 1;
      ByteBuffer wire = ByteBuffer.allocate(Integer.BYTES + compressedBody.length);
      wire.putInt(writerSchemaId);
      wire.put(compressedBody);
      wire.flip();

      GenericRecord roundTripped =
          (GenericRecord) dispatchingAvroGenericStoreClient.decompressAndDeserialize(wire, 1, "test_key");

      assertEquals(roundTripped, SINGLE_GET_VALUE_RESPONSE);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testDecompressAndDeserializeRejectsNullRawValueOnFastClient() throws Exception {
    try {
      setUpClient();
      try {
        dispatchingAvroGenericStoreClient.decompressAndDeserialize(null, 1, "test_key");
        fail("expected IllegalArgumentException for null rawValue");
      } catch (IllegalArgumentException expected) {
        // expected
      }
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testDecompressAndDeserializeRejectsRawValueShorterThanSchemaIdPrefix() throws Exception {
    try {
      setUpClient();
      // Three bytes — one short of the required 4-byte BE schemaId prefix.
      try {
        dispatchingAvroGenericStoreClient.decompressAndDeserialize(ByteBuffer.allocate(3), 1, "test_key");
        fail("expected IllegalArgumentException for rawValue shorter than the 4-byte prefix");
      } catch (IllegalArgumentException expected) {
        // expected
      }
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testDecompressAndDeserializeThrowsOnUnknownVersion() throws Exception {
    try {
      setUpClient();
      // Provide a well-formed (4-byte prefix + body) buffer, but use a version the metadata has never seen.
      ByteBuffer wire = ByteBuffer.allocate(Integer.BYTES + 8);
      wire.putInt(1);
      wire.put(new byte[] { 0, 0, 0, 0, 0, 0, 0, 0 });
      wire.flip();
      try {
        dispatchingAvroGenericStoreClient.decompressAndDeserialize(wire, 9999, "test_key");
        fail("expected VeniceClientException for unknown version");
      } catch (VeniceClientException expected) {
        assertTrue(
            expected.getMessage().contains("Unknown version"),
            "expected 'Unknown version' in message, got: " + expected.getMessage());
      }
    } finally {
      tearDown();
    }
  }

  /**
   * Exercises the forwarder added to {@link com.linkedin.venice.fastclient.DelegatingAvroStoreClient}: the call goes
   * to the outermost wrapper (StatsAvroGenericStoreClient extends DelegatingAvroStoreClient) and must traverse the
   * chain down to the dispatcher's override. Without the forwarder, the call would hit the throwing default on
   * {@code AvroGenericStoreClient}. Same ZSTD round-trip as the direct-dispatcher test but invoked through the
   * stats wrapper.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testDecompressAndDeserializeForwardsThroughWrapperChain() throws Exception {
    try {
      setUpClient();
      byte[] uncompressed = VALUE_SERIALIZER.serialize(SINGLE_GET_VALUE_RESPONSE);
      VeniceCompressor zstdCompressor = storeMetadata.getCompressor(CompressionStrategy.ZSTD_WITH_DICT, 1);
      byte[] compressedBody = zstdCompressor.compress(uncompressed);
      int writerSchemaId = 1;
      ByteBuffer wire = ByteBuffer.allocate(Integer.BYTES + compressedBody.length);
      wire.putInt(writerSchemaId);
      wire.put(compressedBody);
      wire.flip();

      // statsAvroGenericStoreClient = StatsAvroGenericStoreClient → DelegatingAvroStoreClient (forwarder) →
      // DispatchingAvroGenericStoreClient (impl).
      GenericRecord roundTripped =
          (GenericRecord) statsAvroGenericStoreClient.decompressAndDeserialize(wire, 1, "test_key");

      assertEquals(roundTripped, SINGLE_GET_VALUE_RESPONSE);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testGetWithExceptionFromTransportLayer() throws IOException {
    GetRequestContext getRequestContext = null;
    try {
      setUpClient(true, false, false);
      getRequestContext = new GetRequestContext();
      statsAvroGenericStoreClient.get(getRequestContext, "test_key").get().toString();
      fail();
    } catch (Exception e) {
      assertTrue(e.getMessage().endsWith("Exception for client to return 503"), e.getMessage());
      validateSingleGetMetrics(getRequestContext, false);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testGetToUnreachableClient() throws IOException {
    GetRequestContext getRequestContext = null;
    try {
      setUpClient(false, false, false, false, 2 * Time.MS_PER_SECOND);
      getRequestContext = new GetRequestContext();
      statsAvroGenericStoreClient.get(getRequestContext, "test_key").get();
      fail();
    } catch (Exception e) {
      assertTrue(e.getMessage().endsWith("http status: 410, Request timed out"), e.getMessage());
      validateSingleGetMetrics(getRequestContext, false);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testBatchGet() throws ExecutionException, InterruptedException, IOException {
    try {
      setUpClient();
      BatchGetRequestContext batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), false);
      Map<String, GenericRecord> value =
          (Map<String, GenericRecord>) statsAvroGenericStoreClient.batchGet(batchGetRequestContext, BATCH_GET_KEYS)
              .get();
      BATCH_GET_KEYS.stream().forEach(key -> {
        assertTrue(BATCH_GET_VALUE_RESPONSE.get(key).equals(value.get(key)));
      });
      validateMultiGetMetrics(batchGetRequestContext, true, false, RequestType.MULTI_GET, false, 2);
    } finally {
      tearDown();
    }
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class, timeOut = TEST_TIMEOUT)
  public void testBatchGetWithEmptyKeys(boolean streamingBatchGet)
      throws ExecutionException, InterruptedException, IOException {
    try {
      setUpClient();
      BatchGetRequestContext batchGetRequestContext;
      Map<String, GenericRecord> value;
      if (streamingBatchGet) {
        batchGetRequestContext = new BatchGetRequestContext<>(0, true);
        value = (Map<String, GenericRecord>) statsAvroGenericStoreClient
            .streamingBatchGet(batchGetRequestContext, Collections.emptySet())
            .get();
      } else {
        batchGetRequestContext = new BatchGetRequestContext<>(0, false);
        value = (Map<String, GenericRecord>) statsAvroGenericStoreClient
            .batchGet(batchGetRequestContext, Collections.emptySet())
            .get();
      }
      assertTrue(value.isEmpty());
      String metricPrefix = "." + STORE_NAME + "--multiget_streaming_";
      TestUtils.waitForNonDeterministicAssertion(5, TimeUnit.SECONDS, () -> {
        assertTrue(metrics.get(metricPrefix + "request.OccurrenceRate").value() > 0);
        assertTrue(metrics.get(metricPrefix + "healthy_request.OccurrenceRate").value() > 0);
        assertFalse(metrics.get(metricPrefix + "request_key_count.Max").value() > 0);
        assertFalse(metrics.get(metricPrefix + "unhealthy_request.OccurrenceRate").value() > 0);
      });
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testBatchGetWithMoreKeysThanMaxSize() throws InterruptedException, IOException {
    try {
      setUpClient();
      int numKeysInRequest = Store.DEFAULT_BATCH_GET_LIMIT + 1;
      Set<String> keys = new HashSet<>(numKeysInRequest);
      for (int i = 0; i < numKeysInRequest; ++i) {
        keys.add("testKey" + i);
      }
      BatchGetRequestContext batchGetRequestContext = new BatchGetRequestContext<>(numKeysInRequest, false);
      CompletableFuture future = statsAvroGenericStoreClient.batchGet(batchGetRequestContext, keys);
      try {
        future.get();
        fail(VeniceKeyCountLimitException.class.getSimpleName() + " should be thrown");
      } catch (Exception e) {
        assertEquals(VeniceKeyCountLimitException.class, e.getCause().getClass());
      }
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testBatchGetWithExceptionFromTransportLayer() throws IOException {
    BatchGetRequestContext batchGetRequestContext = null;
    try {
      setUpClient(true, false, false);
      batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), false);
      statsAvroGenericStoreClient.batchGet(batchGetRequestContext, BATCH_GET_KEYS).get();
      fail();
    } catch (Exception e) {
      assertTrue(e.getMessage().endsWith("At least one route did not complete"), e.getMessage());
      validateMultiGetMetrics(batchGetRequestContext, false, false, RequestType.MULTI_GET, false, 2);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testBatchGetWithExceptionFromTransportLayerForOneRoute() throws IOException {
    BatchGetRequestContext batchGetRequestContext = null;
    try {
      setUpClient(false, true, false);
      batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), false);
      statsAvroGenericStoreClient.batchGet(batchGetRequestContext, BATCH_GET_KEYS).get();
      fail();
    } catch (Exception e) {
      assertTrue(e.getMessage().endsWith("At least one route did not complete"), e.getMessage());
      validateMultiGetMetrics(batchGetRequestContext, false, true, RequestType.MULTI_GET, false, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * Condition to test: batchGet API either returns full results or exception, but no partial results.
   * In this test:
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: this test calls batchGet().get() without timeout, so waits till routingLeakedRequestCleanupThresholdMS
   *           times out and returns exception with "At least one route did not complete".
   */
  @Test(timeOut = TEST_TIMEOUT, expectedExceptions = ExecutionException.class, expectedExceptionsMessageRegExp = ".*VeniceClientException: At least one route did not complete")
  public void testBatchGetWithTimeoutV1() throws IOException, ExecutionException, InterruptedException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    BatchGetRequestContext batchGetRequestContext = null;
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), false);
      statsAvroGenericStoreClient.batchGet(batchGetRequestContext, BATCH_GET_KEYS).get();
      fail();
    } finally {
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--multiget_streaming_request.OccurrenceRate").value() > 0);
          });
      validateMultiGetMetrics(batchGetRequestContext, false, true, RequestType.MULTI_GET, false, 2);
      tearDown();
    }
  }

  /**
   * Condition to test: batchGet API either returns full results or exception, but no partial results.
   * In this test:
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: routingLeakedRequestCleanupThresholdMS times out before batchGet().get(timeout),
   *            so returns exception with "At least one route did not complete".
   */
  @Test(timeOut = TEST_TIMEOUT, expectedExceptions = ExecutionException.class, expectedExceptionsMessageRegExp = ".*VeniceClientException: At least one route did not complete")
  public void testBatchGetWithTimeoutV2()
      throws IOException, ExecutionException, InterruptedException, TimeoutException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    BatchGetRequestContext batchGetRequestContext = null;
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), false);
      statsAvroGenericStoreClient.batchGet(batchGetRequestContext, BATCH_GET_KEYS).get(2, TimeUnit.SECONDS);
      fail();
    } finally {
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--multiget_streaming_request.OccurrenceRate").value() > 0);
          });
      validateMultiGetMetrics(batchGetRequestContext, false, true, RequestType.MULTI_GET, false, 2);
      tearDown();
    }
  }

  /**
   * Condition to test: batchGet API either returns full results or exception, but no partial results.
   * In this test:
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior:  batchGet().get(timeout) times out before routingLeakedRequestCleanupThresholdMS,
   *            so AppTimeOutTrackingCompletableFuture returns TimeoutException confirming no partial returns.
   */
  @Test(timeOut = TEST_TIMEOUT, expectedExceptions = TimeoutException.class)
  public void testBatchGetWithTimeoutV3()
      throws IOException, ExecutionException, InterruptedException, TimeoutException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(2);
    BatchGetRequestContext batchGetRequestContext = null;
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), false);
      statsAvroGenericStoreClient.batchGet(batchGetRequestContext, BATCH_GET_KEYS).get(1, TimeUnit.SECONDS);
      fail();
    } finally {
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--multiget_streaming_request.OccurrenceRate").value() > 0);
          });
      validateMultiGetMetrics(batchGetRequestContext, false, true, RequestType.MULTI_GET, false, 2);
      tearDown();
    }
  }

  /**
   * 1st batchGet(1 key) blocks one replica and 2nd batchGet(2 keys) returns value for only 1 key as the other
   * route is blocked, so batchGet() return an exception.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testBatchGetWithTimeoutV4() throws IOException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      BatchGetRequestContext batchGetRequestContext =
          new BatchGetRequestContext<>(BATCH_GET_PARTIAL_KEYS_2.size(), false);
      statsAvroGenericStoreClient.batchGet(batchGetRequestContext, BATCH_GET_PARTIAL_KEYS_2).get();
      fail();
    } catch (Exception e) {
      assertTrue(e.getMessage().endsWith("At least one route did not complete"), e.getMessage());
      BatchGetRequestContext batchGetRequestContext = null;
      try {
        batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), false);
        statsAvroGenericStoreClient.batchGet(batchGetRequestContext, BATCH_GET_KEYS).get();
        fail();
      } catch (Exception e1) {
        assertTrue(e1.getMessage().endsWith("At least one route did not complete"), e1.getMessage());
        assertTrue(
            e1.getCause().getCause().getMessage().contains("No available route for"),
            e1.getCause().getCause().getMessage());
        // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
        TestUtils.waitForNonDeterministicAssertion(
            routingLeakedRequestCleanupThresholdMS + 1000,
            TimeUnit.MILLISECONDS,
            () -> {
              assertTrue(metrics.get("." + STORE_NAME + "--multiget_streaming_request.OccurrenceRate").value() > 0);
            });
        validateMultiGetMetrics(batchGetRequestContext, false, true, RequestType.MULTI_GET, true, 2, 1);
      }
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingBatchGetHeaders() throws IOException, InterruptedException, ExecutionException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      BatchGetRequestContext batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), true);
      CompletableFuture<VeniceResponseMap<String, GenericRecord>> future =
          statsAvroGenericStoreClient.streamingBatchGet(batchGetRequestContext, BATCH_GET_KEYS);
      VeniceResponseMap<String, GenericRecord> response = future.get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 1);
      assertEquals(response.get("test_key_1"), BATCH_GET_VALUE_RESPONSE.get("test_key_1"));
      ArgumentCaptor<Map<String, String>> headerCaptor = ArgumentCaptor.forClass(Map.class);
      verify(mockedTransportClient, atLeastOnce()).post(any(), headerCaptor.capture(), any());
      assertTrue(headerCaptor.getValue().containsKey(HttpConstants.VENICE_KEY_COUNT));
      assertEquals(
          headerCaptor.getValue().get(HttpConstants.VENICE_KEY_COUNT),
          Integer.toString(BATCH_GET_KEYS.size()));
    } finally {
      tearDown();
    }
  }

  /**
   * Condition to test: streamingBatchGet(keys) API returns partial results in case of future.get(timeout)
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: this test calls streamingBatchGet().get() without timeout, so waits till routingLeakedRequestCleanupThresholdMS
   *           times out and returns exception with "At least one route did not complete".
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingBatchGetWithTimeoutV1() throws IOException, ExecutionException, InterruptedException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      BatchGetRequestContext batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), true);
      CompletableFuture<VeniceResponseMap<String, GenericRecord>> future =
          statsAvroGenericStoreClient.streamingBatchGet(batchGetRequestContext, BATCH_GET_KEYS);
      VeniceResponseMap<String, GenericRecord> response = future.get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 1);
      assertEquals(response.get("test_key_1"), BATCH_GET_VALUE_RESPONSE.get("test_key_1"));
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--multiget_streaming_request.OccurrenceRate").value() > 0);
          });
      validateMultiGetMetrics(batchGetRequestContext, false, true, RequestType.MULTI_GET_STREAMING, false, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * Condition to test: streamingBatchGet(keys) API returns partial results in case of future.get(timeout)
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: routingLeakedRequestCleanupThresholdMS times out before streamingBatchGet().get(timeout),
   *            so returns exception with "At least one route did not complete".
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingBatchGetWithTimeoutV2()
      throws IOException, ExecutionException, InterruptedException, TimeoutException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      BatchGetRequestContext batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), true);
      CompletableFuture<VeniceResponseMap<String, GenericRecord>> future =
          statsAvroGenericStoreClient.streamingBatchGet(batchGetRequestContext, BATCH_GET_KEYS);
      VeniceResponseMap<String, GenericRecord> response = future.get(2, TimeUnit.SECONDS);
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 1);
      assertEquals(response.get("test_key_1"), BATCH_GET_VALUE_RESPONSE.get("test_key_1"));
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--multiget_streaming_request.OccurrenceRate").value() > 0);
          });
      validateMultiGetMetrics(batchGetRequestContext, false, true, RequestType.MULTI_GET_STREAMING, false, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * Condition to test: streamingBatchGet(keys) API returns partial results in case of future.get(timeout)
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: streamingBatchGet().get(timeout) times out before routingLeakedRequestCleanupThresholdMS,
   *           so returns partial response.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingBatchGetWithTimeoutV3()
      throws IOException, ExecutionException, InterruptedException, TimeoutException {
    try {
      long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(2);
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      BatchGetRequestContext batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), true);
      CompletableFuture<VeniceResponseMap<String, GenericRecord>> future =
          statsAvroGenericStoreClient.streamingBatchGet(batchGetRequestContext, BATCH_GET_KEYS);
      VeniceResponseMap<String, GenericRecord> value = future.get(1, TimeUnit.SECONDS);
      assertEquals(value.size(), 1);
      assertFalse(value.isFullResponse());
      assertEquals(BATCH_GET_VALUE_RESPONSE.get("test_key_1"), value.get("test_key_1"));
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--multiget_streaming_request.OccurrenceRate").value() > 0);
          });
      validateMultiGetMetrics(batchGetRequestContext, false, true, RequestType.MULTI_GET_STREAMING, false, 2);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testBatchGetToUnreachableClient() throws IOException {
    BatchGetRequestContext batchGetRequestContext = null;
    try {
      setUpClient(false, false, false, false, TimeUnit.SECONDS.toMillis(1));
      batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), false);
      statsAvroGenericStoreClient.batchGet(batchGetRequestContext, BATCH_GET_KEYS).get();
      fail();
    } catch (Exception e) {
      // First batchGet fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      assertTrue(e.getMessage().endsWith("At least one route did not complete"), e.getMessage());
      validateMultiGetMetrics(batchGetRequestContext, false, false, RequestType.MULTI_GET, false, 2);

      BatchGetRequestContext batchGetRequestContext2 = null;
      try {
        // the second batchGet is not going to find any routes (as the instances
        // are blocked) and fail instantly
        batchGetRequestContext2 = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), false);
        statsAvroGenericStoreClient.batchGet(batchGetRequestContext2, BATCH_GET_KEYS).get();
        fail();
      } catch (Exception e1) {
        assertTrue(e1.getMessage().endsWith("At least one route did not complete"), e1.getMessage());
        assertTrue(
            e1.getCause().getCause().getMessage().contains("No available route for store"),
            e1.getCause().getCause().getMessage());
        validateMultiGetMetrics(batchGetRequestContext2, false, false, RequestType.MULTI_GET, true, 2);
      }
    } finally {
      tearDown();
    }
  }

  /**
   * 1. 1st streamingBatchGet(2 keys) will result in both the routes marked as
   *    blocked(routingPendingRequestCounterInstanceBlockThreshold is 1).
   * 2. 2nd streamingBatchGet(2 keys) will result in both route getting no replica
   *    found leading to exception.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingBatchGetToUnreachableClient() throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(false, false, false, false, TimeUnit.SECONDS.toMillis(1));
      BatchGetRequestContext batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), true);
      VeniceResponseMap<String, GenericRecord> response =
          (VeniceResponseMap<String, GenericRecord>) statsAvroGenericStoreClient
              .streamingBatchGet(batchGetRequestContext, BATCH_GET_KEYS)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 0);
      // First batchGet fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      validateMultiGetMetrics(batchGetRequestContext, false, false, RequestType.MULTI_GET_STREAMING, false, 2);

      // the second batchGet is not going to find any routes (as the instances
      // are blocked) and fail instantly
      BatchGetRequestContext batchGetRequestContext2 = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), true);
      VeniceResponseMap<String, GenericRecord> response2 =
          (VeniceResponseMap<String, GenericRecord>) statsAvroGenericStoreClient
              .streamingBatchGet(batchGetRequestContext2, BATCH_GET_KEYS)
              .get();
      assertFalse(response2.isFullResponse());
      assertEquals(response2.getTotalEntryCount(), 0);
      validateMultiGetMetrics(batchGetRequestContext2, false, false, RequestType.MULTI_GET_STREAMING, true, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * 1. first streamingBatchGet() with 1 key getting timed out leading to the route getting
   *    blocked (routingPendingRequestCounterInstanceBlockThreshold = 1)
   * 2. second streamingBatchGet() with 2 keys (one key (same as above) failing with no available
   *    replica and one key getting timed out) => exception
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingBatchGetToUnreachableClientV1()
      throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(false, false, false, false, TimeUnit.SECONDS.toMillis(1));
      BatchGetRequestContext batchGetRequestContext =
          new BatchGetRequestContext<>(BATCH_GET_PARTIAL_KEYS_1.size(), true);
      VeniceResponseMap<String, GenericRecord> response =
          (VeniceResponseMap<String, GenericRecord>) statsAvroGenericStoreClient
              .streamingBatchGet(batchGetRequestContext, BATCH_GET_PARTIAL_KEYS_1)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 0);
      // First batchGet fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      validateMultiGetMetrics(batchGetRequestContext, false, false, RequestType.MULTI_GET_STREAMING, false, 1);

      BatchGetRequestContext batchGetRequestContext2 = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), true);
      VeniceResponseMap<String, GenericRecord> response2 =
          (VeniceResponseMap<String, GenericRecord>) statsAvroGenericStoreClient
              .streamingBatchGet(batchGetRequestContext2, BATCH_GET_KEYS)
              .get();
      assertFalse(response2.isFullResponse());
      assertEquals(response2.getTotalEntryCount(), 0);
      validateMultiGetMetrics(batchGetRequestContext2, false, false, RequestType.MULTI_GET_STREAMING, true, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * 1. first streamingBatchGet() with 1 key getting timed out leading to the route getting
   *    blocked (routingPendingRequestCounterInstanceBlockThreshold = 1)
   * 2. second streamingBatchGet() with 2 keys (one key (same as above) failing with no available
   *    replica and one key returning value) => no exception
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingBatchGetToUnreachableClientV2()
      throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(false, false, true, true, TimeUnit.SECONDS.toMillis(1));
      BatchGetRequestContext batchGetRequestContext =
          new BatchGetRequestContext<>(BATCH_GET_PARTIAL_KEYS_2.size(), true);
      VeniceResponseMap<String, GenericRecord> response =
          (VeniceResponseMap<String, GenericRecord>) statsAvroGenericStoreClient
              .streamingBatchGet(batchGetRequestContext, BATCH_GET_PARTIAL_KEYS_2)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 0);
      // First batchGet fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      validateMultiGetMetrics(batchGetRequestContext, false, false, RequestType.MULTI_GET_STREAMING, false, 1);
      BatchGetRequestContext batchGetRequestContext2 = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), true);
      CompletableFuture<VeniceResponseMap<String, GenericRecord>> future =
          statsAvroGenericStoreClient.streamingBatchGet(batchGetRequestContext2, BATCH_GET_KEYS);
      VeniceResponseMap<String, GenericRecord> value = future.get();
      assertFalse(value.isFullResponse());
      // TODO metric validation: 1st get increments unhealthy metrics and the second get increments healthy
      // metrics
      // validateMultiGetMetrics(true, true, true, true, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * same as testStreamingBatchGetToUnreachableClientV2: transportClientThrowsPartialException instead of
   * transportClientPartialIncomplete.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingBatchGetToUnreachableClientV3()
      throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(false, true, false, true, TimeUnit.SECONDS.toMillis(1));
      BatchGetRequestContext batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), true);
      VeniceResponseMap<String, GenericRecord> response =
          (VeniceResponseMap<String, GenericRecord>) statsAvroGenericStoreClient
              .streamingBatchGet(batchGetRequestContext, BATCH_GET_KEYS)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 1);
      assertEquals(response.get("test_key_1"), BATCH_GET_VALUE_RESPONSE.get("test_key_1"));
      // First batchGet fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      validateMultiGetMetrics(batchGetRequestContext, false, true, RequestType.MULTI_GET_STREAMING, false, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * same as testStreamingBatchGetToUnreachableClientV3 but the transport mock throws exception
   * for both the routes.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingBatchGetToUnreachableClientV4()
      throws IOException, ExecutionException, InterruptedException {
    BatchGetRequestContext batchGetRequestContext = null;
    try {
      setUpClient(true, false, false, true, TimeUnit.SECONDS.toMillis(1));
      batchGetRequestContext = new BatchGetRequestContext<>(BATCH_GET_KEYS.size(), true);
      VeniceResponseMap<String, GenericRecord> response =
          (VeniceResponseMap<String, GenericRecord>) statsAvroGenericStoreClient
              .streamingBatchGet(batchGetRequestContext, BATCH_GET_KEYS)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 0);
      // First batchGet fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      validateMultiGetMetrics(batchGetRequestContext, false, false, RequestType.MULTI_GET_STREAMING, false, 2);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT, dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testCompute(boolean streamingCompute) throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient();
      ComputeRequestBuilder requestBuilder = statsAvroGenericStoreClient.compute().project("name");
      Map<String, ComputeGenericRecord> computeResponse;
      if (streamingCompute) {
        computeResponse =
            (Map<String, ComputeGenericRecord>) requestBuilder.streamingExecute(COMPUTE_REQUEST_KEYS).get();
      } else {
        computeResponse = (Map<String, ComputeGenericRecord>) requestBuilder.execute(COMPUTE_REQUEST_KEYS).get();
      }

      Assert.assertEquals(computeResponse.size(), 2);
      Assert.assertEquals(
          computeResponse.get("test_key_1").get("name").toString(),
          COMPUTE_REQUEST_VALUE_RESPONSE.get("test_key_1").get("name"));
      Assert.assertEquals(
          computeResponse.get("test_key_2").get("name").toString(),
          COMPUTE_REQUEST_VALUE_RESPONSE.get("test_key_2").get("name"));

      validateComputeRequestMetrics(
          true,
          false,
          streamingCompute ? RequestType.COMPUTE_STREAMING : RequestType.COMPUTE,
          false,
          2,
          0);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT, dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testComputeWithEmptyKeys(boolean streamingCompute)
      throws ExecutionException, InterruptedException, IOException {
    try {
      setUpClient();
      ComputeRequestBuilder requestBuilder = statsAvroGenericStoreClient.compute().project("name");
      Map<String, GenericRecord> value;
      if (streamingCompute) {
        value = (Map<String, GenericRecord>) requestBuilder.streamingExecute(Collections.emptySet()).get();
      } else {
        value = (Map<String, GenericRecord>) requestBuilder.execute(Collections.emptySet()).get();
      }
      assertTrue(value.isEmpty());
      String metricPrefix = "." + STORE_NAME + "--compute_streaming_";
      TestUtils.waitForNonDeterministicAssertion(5, TimeUnit.SECONDS, () -> {
        assertTrue(metrics.get(metricPrefix + "request.OccurrenceRate").value() > 0);
        assertTrue(metrics.get(metricPrefix + "healthy_request.OccurrenceRate").value() > 0);
        assertFalse(metrics.get(metricPrefix + "request_key_count.Max").value() > 0);
        assertFalse(metrics.get(metricPrefix + "unhealthy_request.OccurrenceRate").value() > 0);
      });
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT, dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testComputeWithMoreKeysThanMaxSize(boolean streamingCompute) throws InterruptedException, IOException {
    try {
      setUpClient();
      Set<String> keys = new HashSet<>();
      for (int i = 0; i < Store.DEFAULT_BATCH_GET_LIMIT + 1; ++i) {
        keys.add("testKey" + i);
      }
      ComputeRequestBuilder requestBuilder = statsAvroGenericStoreClient.compute().project("name");
      CompletableFuture future;
      if (streamingCompute) {
        future = requestBuilder.streamingExecute(keys);
      } else {
        future = requestBuilder.execute(keys);
      }
      try {
        future.get();
        fail(VeniceKeyCountLimitException.class.getSimpleName() + " should be thrown");
      } catch (Exception e) {
        assertEquals(VeniceKeyCountLimitException.class, e.getCause().getClass());
      }
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testComputeWithExceptionFromTransportLayer() throws IOException {
    try {
      setUpClient(true, false, false);
      statsAvroGenericStoreClient.compute().project("name").execute(COMPUTE_REQUEST_KEYS).get();
      fail();
    } catch (Exception e) {
      assertTrue(e.getMessage().endsWith("At least one route did not complete"), e.getMessage());
      validateComputeRequestMetrics(false, false, RequestType.COMPUTE, false, 2, 2);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testComputeWithExceptionFromTransportLayerForOneRoute() throws IOException {
    try {
      setUpClient(false, true, false);
      statsAvroGenericStoreClient.compute().project("name").execute(COMPUTE_REQUEST_KEYS).get();
      fail();
    } catch (Exception e) {
      assertTrue(e.getMessage().endsWith("At least one route did not complete"), e.getMessage());
      validateComputeRequestMetrics(false, true, RequestType.COMPUTE, false, 2, 1);
    } finally {
      tearDown();
    }
  }

  /**
   * Conditions to test: blocking compute API either returns full results or exception, but no partial results.
   * In this test:
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: this test calls compute().execute().get() without timeout, so waits till routingLeakedRequestCleanupThresholdMS
   *    times out and returns exception with "At least one route did not complete".
   */
  @Test(timeOut = TEST_TIMEOUT, expectedExceptions = ExecutionException.class, expectedExceptionsMessageRegExp = ".*VeniceClientException: At least one route did not complete")
  public void testComputeWithTimeoutV1() throws IOException, ExecutionException, InterruptedException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      statsAvroGenericStoreClient.compute().project("name").execute(COMPUTE_REQUEST_KEYS).get();
      fail();
    } finally {
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--compute_streaming_request.OccurrenceRate").value() > 0);
          });
      validateComputeRequestMetrics(false, true, RequestType.COMPUTE, false, 2, 2);
      tearDown();
    }
  }

  /**
   * Condition to test: blocking compute API either returns full results or exception, but no partial results.
   * In this test:
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: routingLeakedRequestCleanupThresholdMS times out before compute().execute().get(timeout)
   *    so returns exception with "At least one route did not complete".
   */
  @Test(timeOut = TEST_TIMEOUT, expectedExceptions = ExecutionException.class, expectedExceptionsMessageRegExp = ".*VeniceClientException: At least one route did not complete")
  public void testComputeWithTimeoutV2()
      throws IOException, ExecutionException, InterruptedException, TimeoutException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      statsAvroGenericStoreClient.compute().project("name").execute(COMPUTE_REQUEST_KEYS).get(2, TimeUnit.SECONDS);
      fail();
    } finally {
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--compute_streaming_request.OccurrenceRate").value() > 0);
          });
      validateComputeRequestMetrics(false, true, RequestType.COMPUTE, false, 2, 2);
      tearDown();
    }
  }

  /**
   * Condition to test: blocking compute API either returns full results or exception, but no partial results.
   * In this test:
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: compute().execute().get(timeout) times out before routingLeakedRequestCleanupThresholdMS,
   *    so AppTimeOutTrackingCompletableFuture returns TimeoutException confirming no partial returns.
   */
  @Test(timeOut = TEST_TIMEOUT, expectedExceptions = TimeoutException.class)
  public void testComputeWithTimeoutV3()
      throws IOException, ExecutionException, InterruptedException, TimeoutException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(2);
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      ComputeRequestBuilder requestBuilder = statsAvroGenericStoreClient.compute().project("name");
      requestBuilder.execute(COMPUTE_REQUEST_KEYS).get(1, TimeUnit.SECONDS);
      fail();
    } finally {
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--compute_streaming_request.OccurrenceRate").value() > 0);
          });
      validateComputeRequestMetrics(false, true, RequestType.COMPUTE, false, 2, 2);
      tearDown();
    }
  }

  /**
   * 1st compute().execute() (with 1 key) blocks one replica and 2nd compute().execute() (with 2 keys) returns value for
   * only 1 key as the other route is blocked, so compute().execute() return an exception.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testComputeWithTimeoutV4() throws IOException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      statsAvroGenericStoreClient.compute().project("name").execute(COMPUTE_REQUEST_PARTIAL_KEYS_2).get();
      fail();
    } catch (Exception e) {
      assertTrue(e.getMessage().endsWith("At least one route did not complete"), e.getMessage());
      try {
        statsAvroGenericStoreClient.compute().project("name").execute(COMPUTE_REQUEST_KEYS).get();
        fail();
      } catch (Exception e1) {
        assertTrue(e1.getMessage().endsWith("At least one route did not complete"), e1.getMessage());
        assertTrue(
            e1.getCause().getCause().getMessage().contains("No available route for"),
            e1.getCause().getCause().getMessage());
        // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
        TestUtils.waitForNonDeterministicAssertion(
            routingLeakedRequestCleanupThresholdMS + 1000,
            TimeUnit.MILLISECONDS,
            () -> {
              assertTrue(metrics.get("." + STORE_NAME + "--compute_streaming_request.OccurrenceRate").value() > 0);
            });
        validateComputeRequestMetrics(false, true, RequestType.COMPUTE, true, 2, 1);
      }
    } finally {
      tearDown();
    }
  }

  /**
   * 1. 1st compute request (2 keys) will result in both the routes marked as
   *    blocked(routingPendingRequestCounterInstanceBlockThreshold is 1).
   * 2. 2nd compute request (2 keys) will result in both route getting no replica
   *    found leading to exception.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testComputeToUnreachableClient() throws IOException {
    try {
      setUpClient(false, false, false, false, TimeUnit.SECONDS.toMillis(1));
      statsAvroGenericStoreClient.compute().project("name").execute(COMPUTE_REQUEST_KEYS).get();
      fail();
    } catch (Exception e) {
      // First compute request fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      assertTrue(e.getMessage().endsWith("At least one route did not complete"), e.getMessage());
      validateComputeRequestMetrics(false, false, RequestType.COMPUTE, false, 2, 2);

      try {
        // the second compute request is not going to find any routes (as the instances
        // are blocked) and fail instantly
        ComputeRequestBuilder requestBuilder = statsAvroGenericStoreClient.compute().project("name");
        requestBuilder.execute(COMPUTE_REQUEST_KEYS).get();
        fail();
      } catch (Exception e1) {
        assertTrue(e1.getMessage().endsWith("At least one route did not complete"), e1.getMessage());
        assertTrue(
            e1.getCause().getCause().getMessage().contains("No available route for store"),
            e1.getCause().getCause().getMessage());

        validateComputeRequestMetrics(false, false, RequestType.COMPUTE, true, 2, 2);
      }
    } finally {
      tearDown();
    }
  }

  /**
   * 1. 1st compute request (2 keys) will result in both the routes marked as
   *    blocked(routingPendingRequestCounterInstanceBlockThreshold is 1).
   * 2. 2nd compute request (2 keys) will result in both route getting no replica
   *    found leading to partial response.
   */
  @Test
  public void testStreamingComputeToUnreachableClient() throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(false, false, false, false, TimeUnit.SECONDS.toMillis(1));
      VeniceResponseMap<String, ComputeGenericRecord> response =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_KEYS)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 0);
      // First compute request fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      validateComputeRequestMetrics(false, false, RequestType.COMPUTE_STREAMING, false, 2, 2);

      // the second compute request is not going to find any routes (as the instances
      // are blocked) and fail instantly
      VeniceResponseMap<String, ComputeGenericRecord> response2 =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_KEYS)
              .get();
      assertFalse(response2.isFullResponse());
      assertEquals(response2.getTotalEntryCount(), 0);
      validateComputeRequestMetrics(false, false, RequestType.COMPUTE_STREAMING, true, 2, 2);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingComputeWithExceptionFromTransportLayer()
      throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(true, false, false);
      VeniceResponseMap<String, ComputeGenericRecord> response =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_KEYS)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 0);
      validateComputeRequestMetrics(false, false, RequestType.COMPUTE_STREAMING, false, 2, 2);
    } finally {
      tearDown();
    }
  }

  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingComputeWithExceptionFromTransportLayerForOneRoute()
      throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(false, true, false);
      VeniceResponseMap<String, ComputeGenericRecord> response =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_KEYS)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 1);
      assertEquals(
          response.get("test_key_1").get("name").toString(),
          COMPUTE_REQUEST_VALUE_RESPONSE.get("test_key_1").get("name"));
      validateComputeRequestMetrics(false, true /*partialHealthyRequest*/, RequestType.COMPUTE_STREAMING, false, 2, 1);
    } finally {
      tearDown();
    }
  }

  /**
   * Conditions to test: streaming compute API returns partial results in case of future.get(timeout)
   * In this test:
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: this test calls compute().streamingExecute().get() without timeout, so waits till routingLeakedRequestCleanupThresholdMS
   *    times out and returns a partial response.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingComputeWithTimeoutV1() throws IOException, ExecutionException, InterruptedException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      VeniceResponseMap<String, ComputeGenericRecord> response =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_KEYS)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 1);
      assertEquals(
          response.get("test_key_1").get("name").toString(),
          COMPUTE_REQUEST_VALUE_RESPONSE.get("test_key_1").get("name"));
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--compute_streaming_request.OccurrenceRate").value() > 0);
          });
      validateComputeRequestMetrics(false, true, RequestType.COMPUTE_STREAMING, false, 2, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * Condition to test: streaming compute API returns partial results in case of future.get(timeout)
   * In this test:
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: routingLeakedRequestCleanupThresholdMS times out before compute().streamingExecute().get(timeout),
   *    so returns a partial response.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingComputeWithTimeoutV2()
      throws IOException, ExecutionException, InterruptedException, TimeoutException {
    long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(1);
    try {
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      VeniceResponseMap<String, ComputeGenericRecord> response =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_KEYS)
              .get(2, TimeUnit.SECONDS);
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 1);
      assertEquals(
          response.get("test_key_1").get("name").toString(),
          COMPUTE_REQUEST_VALUE_RESPONSE.get("test_key_1").get("name"));
    } finally {
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--compute_streaming_request.OccurrenceRate").value() > 0);
          });
      validateComputeRequestMetrics(false, true, RequestType.COMPUTE_STREAMING, false, 2, 2);
      tearDown();
    }
  }

  /**
   * Condition to test: streaming compute API returns partial results in case of future.get(timeout)
   * setup: 1 key returns valid value and the other key doesn't return anything.
   * Behavior: streamingBatchGet().get(timeout) times out before routingLeakedRequestCleanupThresholdMS,
   *           so returns partial response.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingComputeWithTimeoutV3()
      throws IOException, ExecutionException, InterruptedException, TimeoutException {
    try {
      long routingLeakedRequestCleanupThresholdMS = TimeUnit.SECONDS.toMillis(2);
      setUpClient(false, false, true, true, routingLeakedRequestCleanupThresholdMS);
      ComputeRequestBuilder requestBuilder = statsAvroGenericStoreClient.compute().project("name");
      CompletableFuture<VeniceResponseMap<String, ComputeGenericRecord>> future =
          requestBuilder.streamingExecute(COMPUTE_REQUEST_KEYS);
      VeniceResponseMap<String, ComputeGenericRecord> value = future.get(1, TimeUnit.SECONDS);
      assertEquals(value.size(), 1);
      assertFalse(value.isFullResponse());
      Assert.assertEquals(
          value.get("test_key_1").get("name").toString(),
          COMPUTE_REQUEST_VALUE_RESPONSE.get("test_key_1").get("name"));
      // wait for routingLeakedRequestCleanupThresholdMS for the metrics to be increased
      TestUtils.waitForNonDeterministicAssertion(
          routingLeakedRequestCleanupThresholdMS + 1000,
          TimeUnit.MILLISECONDS,
          () -> {
            assertTrue(metrics.get("." + STORE_NAME + "--compute_streaming_request.OccurrenceRate").value() > 0);
          });
      validateComputeRequestMetrics(false, true, RequestType.COMPUTE_STREAMING, false, 2, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * 1. first compute().streamingExecute() with 1 key getting timed out leading to the route getting
   *    blocked (routingPendingRequestCounterInstanceBlockThreshold = 1)
   * 2. second compute().streamingExecute() with 2 keys (one key (same as above) failing with no available
   *    replica and one key getting timed out) => partial response.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingComputeToUnreachableClientV1() throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(false, false, false, false, TimeUnit.SECONDS.toMillis(1));
      VeniceResponseMap<String, ComputeGenericRecord> response =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_PARTIAL_KEYS_1)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 0);
      // First batchGet fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      validateComputeRequestMetrics(false, false, RequestType.COMPUTE_STREAMING, false, 1, 2);

      VeniceResponseMap<String, ComputeGenericRecord> response2 =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_KEYS)
              .get();
      assertFalse(response2.isFullResponse());
      assertEquals(response2.getTotalEntryCount(), 0);
      validateComputeRequestMetrics(false, false, RequestType.COMPUTE_STREAMING, true, 2, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * 1. first compute().streamingExecute() with 1 key getting timed out leading to the route getting
   *    blocked (routingPendingRequestCounterInstanceBlockThreshold = 1)
   * 2. second compute().streamingExecute() with 2 keys (one key (same as above) failing with no available
   *    replica and one key returning value) => no exception
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingComputeToUnreachableClientV2() throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(false, false, true, true, TimeUnit.SECONDS.toMillis(1));
      VeniceResponseMap<String, ComputeGenericRecord> response =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_PARTIAL_KEYS_2)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 0);
      validateComputeRequestMetrics(false, false, RequestType.COMPUTE_STREAMING, false, 1, 2);
      // First compute fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      validateComputeRequestMetrics(false, false, RequestType.COMPUTE_STREAMING, false, 1, 2);
      CompletableFuture<VeniceResponseMap<String, ComputeGenericRecord>> future =
          statsAvroGenericStoreClient.compute().project("name").streamingExecute(COMPUTE_REQUEST_KEYS);
      VeniceResponseMap<String, ComputeGenericRecord> value = future.get();
      assertFalse(value.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 0);
      // TODO metric validation: 1st get increments unhealthy metrics and the second get increments healthy
      // metrics
      // validateMultiGetMetrics(true, true, true, true, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * same as testStreamingComputeToUnreachableClientV2: transportClientThrowsPartialException instead of
   * transportClientPartialIncomplete.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingComputeToUnreachableClientV3() throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(false, true, false, true, TimeUnit.SECONDS.toMillis(1));
      VeniceResponseMap<String, ComputeGenericRecord> response =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_KEYS)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 1);
      assertEquals(
          response.get("test_key_1").get("name").toString(),
          COMPUTE_REQUEST_VALUE_RESPONSE.get("test_key_1").get("name"));
      // First batchGet fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      validateComputeRequestMetrics(false, true, RequestType.COMPUTE_STREAMING, false, 2, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * same as testStreamingComputeToUnreachableClientV3 but the transport mock throws exception
   * for both the routes.
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testStreamingComputeToUnreachableClientV4() throws IOException, ExecutionException, InterruptedException {
    try {
      setUpClient(true, false, false, true, TimeUnit.SECONDS.toMillis(1));
      VeniceResponseMap<String, ComputeGenericRecord> response =
          (VeniceResponseMap<String, ComputeGenericRecord>) statsAvroGenericStoreClient.compute()
              .project("name")
              .streamingExecute(COMPUTE_REQUEST_KEYS)
              .get();
      assertFalse(response.isFullResponse());
      assertEquals(response.getTotalEntryCount(), 0);
      // First batchGet fails with unreachable host after timeout and this adds the hosts
      // as blocked due to setRoutingPendingRequestCounterInstanceBlockThreshold(1)
      validateComputeRequestMetrics(false, false, RequestType.COMPUTE_STREAMING, false, 2, 2);
    } finally {
      tearDown();
    }
  }

  /**
   * BUG REPRODUCTION: When an exception is thrown in
   * {@link DispatchingAvroGenericStoreClient#get(GetRequestContext, Object)} before the
   * {@code transportFuture.whenCompleteAsync(...)} callback is registered (or if
   * {@code transportClient.get(...)} itself throws synchronously), the catch block completes
   * {@code routeRequestFuture} but does NOT complete {@code valueFuture}. The returned
   * {@code valueFuture} remains incomplete forever.
   *
   * This can happen when:
   * - {@code metadata.trackHealthBasedOnRequestToInstance(...)} throws
   * - {@code composeURIForSingleGet(...)} throws
   * - {@code transportClient.get(...)} throws synchronously
   */
  @Test(timeOut = TEST_TIMEOUT)
  public void testGetValueFutureNeverCompletedWhenTransportClientThrowsSynchronously()
      throws IOException, InterruptedException, ExecutionException {
    try {
      setUpClient();

      // Simulate a synchronous failure from transportClient.get()
      TransportClient throwingTransportClient = mock(TransportClient.class);
      doThrow(new RuntimeException("Connection pool exhausted")).when(throwingTransportClient).get(any());

      DispatchingAvroGenericStoreClient bugClient =
          new DispatchingAvroGenericStoreClient(storeMetadata, clientConfig, throwingTransportClient);
      bugClient.start();
      bugClient.verifyMetadataInitialized();

      GetRequestContext getRequestContext = new GetRequestContext();
      CompletableFuture<GenericRecord> result = bugClient.get(getRequestContext, "test_key");

      try {
        // If the bug exists, this will timeout because valueFuture was never completed
        // The catch block only completes routeRequestFuture, not valueFuture
        result.get(2, TimeUnit.SECONDS);
        fail("Expected an exception to be thrown");
      } catch (TimeoutException e) {
        // BUG CONFIRMED: valueFuture was never completed
        fail(
            "BUG: valueFuture hangs forever when transportClient.get() throws synchronously. "
                + "The catch block in DispatchingAvroGenericStoreClient#get(...) that handles synchronous "
                + "exceptions completes routeRequestFuture.completeExceptionally(e) "
                + "but does NOT complete valueFuture. The returned future remains incomplete forever.");
      } catch (ExecutionException e) {
        // CORRECT: valueFuture was completed with the exception
        assertTrue(e.getCause() instanceof RuntimeException || e.getCause() instanceof VeniceClientException);
      }
    } finally {
      tearDown();
    }
  }
}
