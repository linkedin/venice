package com.linkedin.venice.fastclient.utils;

import com.linkedin.r2.transport.common.Client;
import com.linkedin.r2.transport.common.TransportClientFactory;
import com.linkedin.r2.transport.common.bridge.client.TransportClientAdapter;
import com.linkedin.r2.transport.http.client.HttpClientFactory;
import com.linkedin.r2.transport.http.common.HttpProtocolVersion;
import com.linkedin.venice.client.stats.BasicClientStats;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceUnsupportedOperationException;
import com.linkedin.venice.fastclient.meta.StoreMetadataFetchMode;
import com.linkedin.venice.fastclient.stats.FastClientMetricEntity;
import com.linkedin.venice.fastclient.transport.HttpClient5BasedR2Client;
import com.linkedin.venice.read.RequestType;
import com.linkedin.venice.security.SSLFactory;
import com.linkedin.venice.stats.ClientType;
import com.linkedin.venice.stats.VeniceMetricsConfig;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.stats.VeniceOpenTelemetryMetricsRepository;
import com.linkedin.venice.stats.metrics.MetricEntity;
import com.linkedin.venice.utils.SslUtils;
import com.linkedin.venice.utils.metrics.MetricsRepositoryUtils;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.data.PointData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;


public class ClientTestUtils {
  public enum FastClientHTTPVariant {
    HTTP_1_1_BASED_R2_CLIENT, HTTP_2_BASED_R2_CLIENT, HTTP_2_BASED_HTTPCLIENT5
  }

  public static final Object[] FASTCLIENT_HTTP_VARIANTS = { FastClientHTTPVariant.HTTP_1_1_BASED_R2_CLIENT,
      FastClientHTTPVariant.HTTP_2_BASED_R2_CLIENT, FastClientHTTPVariant.HTTP_2_BASED_HTTPCLIENT5 };

  // Small => No explicit "_STREAMING" RequestTypes
  public static final Object[] REQUEST_TYPES_SMALL =
      { RequestType.SINGLE_GET, RequestType.MULTI_GET, RequestType.COMPUTE };

  public static final Object[] STORE_METADATA_FETCH_MODES = { StoreMetadataFetchMode.SERVER_BASED_METADATA };

  private static Client setupTransportClientFactory(FastClientHTTPVariant fastClientHTTPVariant) {
    /**
     * 'setUsePipelineV2' is required to force http2 for all types of request.
     */
    TransportClientFactory transportClientFactory = new HttpClientFactory.Builder().setUsePipelineV2(true).build();
    SSLFactory sslFactory = SslUtils.getVeniceLocalSslFactory();
    final Map<String, Object> properties = new HashMap();
    properties.put(HttpClientFactory.HTTP_SSL_CONTEXT, sslFactory.getSSLContext());
    properties.put(HttpClientFactory.HTTP_SSL_PARAMS, sslFactory.getSSLParameters());
    if (fastClientHTTPVariant == FastClientHTTPVariant.HTTP_2_BASED_R2_CLIENT) {
      properties.put(HttpClientFactory.HTTP_PROTOCOL_VERSION, HttpProtocolVersion.HTTP_2.toString());
    }

    return new TransportClientAdapter(transportClientFactory.getClient(properties));
  }

  public static Client getR2Client() throws Exception {
    return getR2Client(FastClientHTTPVariant.HTTP_1_1_BASED_R2_CLIENT);
  }

  public static Client getR2Client(FastClientHTTPVariant fastClientHTTPVariant) throws Exception {
    switch (fastClientHTTPVariant) {
      case HTTP_1_1_BASED_R2_CLIENT:
      case HTTP_2_BASED_R2_CLIENT:
        return setupTransportClientFactory(fastClientHTTPVariant);

      case HTTP_2_BASED_HTTPCLIENT5:
        return HttpClient5BasedR2Client.getR2Client(SslUtils.getVeniceLocalSslFactory().getSSLContext(), 8, 5000);

      default:
        throw new VeniceException("Unsupported Http type: " + fastClientHTTPVariant);
    }
  }

  public static String getMetricPrefix(String storeName, RequestType requestType) {
    String metricPrefix = "." + storeName;
    switch (requestType) {
      case MULTI_GET:
        metricPrefix += "--" + RequestType.MULTI_GET_STREAMING.getMetricPrefix();
        break;
      case COMPUTE:
        metricPrefix += "--" + RequestType.COMPUTE_STREAMING.getMetricPrefix();
        break;
      case MULTI_GET_STREAMING:
      case COMPUTE_STREAMING:
      case SINGLE_GET:
        metricPrefix += "--" + requestType.getMetricPrefix();
        break;
      default:
        throw new VeniceUnsupportedOperationException("Request type: " + requestType);
    }
    return metricPrefix;
  }

  public static Set<String> getAllMetricPrefixes(String storeName) {
    Set<String> allMetricPrefixes = new HashSet<>();
    for (RequestType requestType: RequestType.values()) {
      for (int i = 0; i < 2; i++) {
        allMetricPrefixes.add(getMetricPrefix(storeName, requestType));
      }
    }
    return allMetricPrefixes;
  }

  /** Thin-client metric entities plus the Fast Client ones, so Fast Client histograms use exponential buckets. */
  public static Set<MetricEntity> getFastClientMetricEntities() {
    Set<MetricEntity> metricEntities = new HashSet<>(BasicClientStats.CLIENT_METRIC_ENTITIES);
    for (FastClientMetricEntity entity: FastClientMetricEntity.values()) {
      metricEntities.add(entity.getMetricEntity());
    }
    return metricEntities;
  }

  /** OTel-enabled Fast Client repository that also exports to {@code reader}; Tehuti stays single-threaded. */
  public static VeniceMetricsRepository createFastClientOtelMetricsRepository(InMemoryMetricReader reader) {
    return new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setServiceName(ClientType.FAST_CLIENT.getName())
            .setMetricPrefix(ClientType.FAST_CLIENT.getMetricsPrefix())
            .setMetricEntities(getFastClientMetricEntities())
            .setEmitOtelMetrics(true)
            .setOtelAdditionalMetricsReader(reader)
            .setTehutiMetricConfig(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig())
            .build());
  }

  /** Every data point of a Fast Client OTel metric in {@code metricsData}, across all attribute sets. */
  public static List<PointData> getFastClientMetricPoints(Collection<MetricData> metricsData, MetricEntity entity) {
    String name = VeniceOpenTelemetryMetricsRepository.DEFAULT_METRIC_PREFIX + ClientType.FAST_CLIENT.getMetricsPrefix()
        + "." + entity.getMetricName();
    List<PointData> points = new ArrayList<>();
    for (MetricData data: metricsData) {
      if (data.getName().equals(name)) {
        points.addAll(data.getData().getPoints());
      }
    }
    return points;
  }

  /** Values of every series of a Fast Client long gauge or counter; an extra value means an extra (leaked) series. */
  public static List<Long> getFastClientLongValues(Collection<MetricData> metricsData, MetricEntity entity) {
    List<Long> values = new ArrayList<>();
    for (PointData point: getFastClientMetricPoints(metricsData, entity)) {
      values.add(((LongPointData) point).getValue());
    }
    return values;
  }
}
