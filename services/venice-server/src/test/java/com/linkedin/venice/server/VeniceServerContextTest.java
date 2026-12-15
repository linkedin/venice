package com.linkedin.venice.server;

import static com.linkedin.venice.stats.VeniceMetricsConfig.VENICE_META_STORE_METRICS_ENABLED;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.davinci.config.VeniceConfigLoader;
import com.linkedin.venice.acl.DynamicAccessController;
import com.linkedin.venice.acl.StaticAccessController;
import com.linkedin.venice.client.store.ClientConfig;
import com.linkedin.venice.security.SSLFactory;
import com.linkedin.venice.service.ICProvider;
import com.linkedin.venice.utils.VeniceProperties;
import io.tehuti.metrics.MetricsRepository;
import java.util.Collections;
import java.util.Map;
import org.testng.annotations.Test;


public class VeniceServerContextTest {
  @Test
  public void testDefaultRepositoryHonorsMetaStoreMetricsOptOut() {
    VeniceConfigLoader configLoader = mock(VeniceConfigLoader.class);
    when(configLoader.getCombinedProperties())
        .thenReturn(new VeniceProperties(Map.of(VENICE_META_STORE_METRICS_ENABLED, "false")));
    MetricsRepository metrics =
        new VeniceServerContext.Builder().setVeniceConfigLoader(configLoader).build().getMetricsRepository();
    try {
      String metaStoreMetric = ".venice_system_store_meta_store_example--requests.Count";
      String regularStoreMetric = ".example--requests.Count";
      metrics.addMetric(metaStoreMetric, (config, time) -> 1);
      metrics.addMetric(regularStoreMetric, (config, time) -> 1);
      assertFalse(metrics.metrics().containsKey(metaStoreMetric));
      assertTrue(metrics.metrics().containsKey(regularStoreMetric));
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
