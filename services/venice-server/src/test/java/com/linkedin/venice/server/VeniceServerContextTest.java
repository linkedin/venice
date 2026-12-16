package com.linkedin.venice.server;

import static com.linkedin.venice.stats.VeniceMetricsConfig.VENICE_META_STORE_METRICS_ENABLED;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;

import com.linkedin.davinci.config.VeniceConfigLoader;
import com.linkedin.venice.acl.DynamicAccessController;
import com.linkedin.venice.acl.StaticAccessController;
import com.linkedin.venice.client.store.ClientConfig;
import com.linkedin.venice.security.SSLFactory;
import com.linkedin.venice.service.ICProvider;
import com.linkedin.venice.stats.AggServerQuotaUsageStats;
import com.linkedin.venice.utils.VeniceProperties;
import com.linkedin.venice.utils.metrics.MetricsRepositoryUtils;
import io.tehuti.metrics.MetricsRepository;
import java.util.Collections;
import java.util.Map;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class VeniceServerContextTest {
  @DataProvider
  public Object[][] metaStoreMetricsSettings() {
    return new Object[][] { { VeniceProperties.empty(), false },
        { new VeniceProperties(Map.of(VENICE_META_STORE_METRICS_ENABLED, "false")), false },
        { new VeniceProperties(Map.of(VENICE_META_STORE_METRICS_ENABLED, "true")), true } };
  }

  @Test(dataProvider = "metaStoreMetricsSettings")
  public void testProcessConfigControlsMetricsForAllMetaStoresAndKeepsTotals(
      VeniceProperties properties,
      boolean emitMetaStoreMetrics) {
    VeniceConfigLoader configLoader = mock(VeniceConfigLoader.class);
    when(configLoader.getCombinedProperties()).thenReturn(properties);
    MetricsRepository metrics = new VeniceServerContext.Builder().setVeniceConfigLoader(configLoader)
        .build(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig())
        .getMetricsRepository();
    try {
      String metaStore = "venice_system_store_meta_store_example";
      String anotherMetaStore = "venice_system_store_meta_store_another_example";
      String pushStatusStore = "venice_system_store_davinci_push_status_store_example";
      AggServerQuotaUsageStats quotaStats = new AggServerQuotaUsageStats("test-cluster", metrics);
      quotaStats.recordAllowedUnintentionally(metaStore, 1, 1);
      quotaStats.recordAllowedUnintentionally(anotherMetaStore, 1, 1);
      quotaStats.recordAllowedUnintentionally("example", 1, 1);
      quotaStats.recordAllowedUnintentionally(pushStatusStore, 1, 1);
      String metric = "--quota_unintentionally_allowed_key_count.Count";
      for (String store: new String[] { metaStore, anotherMetaStore }) {
        assertEquals(metrics.getMetric("." + store + metric) != null, emitMetaStoreMetrics);
      }
      assertEquals(metrics.getMetric(".total" + metric).value(), 4.0);
      assertEquals(metrics.getMetric(".example" + metric).value(), 1.0);
      assertEquals(metrics.getMetric("." + pushStatusStore + metric).value(), 1.0);
    } finally {
      metrics.close();
    }
  }

  @Test
  public void testVeniceServerContextCanSetDefaults() {
    VeniceServerContext veniceServerContext = new VeniceServerContext.Builder().build();
    assertNotNull(veniceServerContext.getMetricsRepository());
    assertNotNull(veniceServerContext.getServiceDiscoveryAnnouncers());
    assertEquals(veniceServerContext.getServiceDiscoveryAnnouncers(), Collections.emptyList());
  }

  @Test
  public void testVeniceServerContextCanSetValues() {
    VeniceConfigLoader veniceConfigLoaderMock = mock(VeniceConfigLoader.class);
    SSLFactory sslFactoryMock = mock(SSLFactory.class);
    StaticAccessController routerAccessControllerMock = mock(StaticAccessController.class);
    DynamicAccessController storeAccessControllerMock = mock(DynamicAccessController.class);
    ClientConfig clientConfigForConsumerMock = mock(ClientConfig.class);
    ICProvider icProviderMock = mock(ICProvider.class);

    VeniceServerContext veniceServerContext =
        new VeniceServerContext.Builder().setVeniceConfigLoader(veniceConfigLoaderMock)
            .setSslFactory(sslFactoryMock)
            .setRouterAccessController(routerAccessControllerMock)
            .setStoreAccessController(storeAccessControllerMock)
            .setClientConfigForConsumer(clientConfigForConsumerMock)
            .setIcProvider(icProviderMock)
            .setMetricsRepository(null)
            .setServiceDiscoveryAnnouncers(null)
            .build();

    assertEquals(veniceServerContext.getVeniceConfigLoader(), veniceConfigLoaderMock);
    assertNull(veniceServerContext.getMetricsRepository());
    assertNull(veniceServerContext.getServiceDiscoveryAnnouncers());
    assertEquals(veniceServerContext.getSslFactory(), sslFactoryMock);
    assertEquals(veniceServerContext.getRouterAccessController(), routerAccessControllerMock);
    assertEquals(veniceServerContext.getStoreAccessController(), storeAccessControllerMock);
    assertEquals(veniceServerContext.getClientConfigForConsumer(), clientConfigForConsumerMock);
    assertEquals(veniceServerContext.getIcProvider(), icProviderMock);
  }
}
