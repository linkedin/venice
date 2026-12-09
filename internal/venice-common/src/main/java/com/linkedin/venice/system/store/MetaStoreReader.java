package com.linkedin.venice.system.store;

import static com.linkedin.venice.system.store.MetaStoreWriter.KEY_STRING_CLUSTER_NAME;
import static com.linkedin.venice.system.store.MetaStoreWriter.KEY_STRING_STORE_NAME;

import com.linkedin.d2.balancer.D2Client;
import com.linkedin.venice.client.store.AvroSpecificStoreClient;
import com.linkedin.venice.client.store.ClientConfig;
import com.linkedin.venice.client.store.ClientFactory;
import com.linkedin.venice.common.VeniceSystemStoreUtils;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.ZKStore;
import com.linkedin.venice.systemstore.schemas.StoreMetaKey;
import com.linkedin.venice.systemstore.schemas.StoreMetaValue;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


public class MetaStoreReader {
  private static final Logger LOGGER = LogManager.getLogger(MetaStoreReader.class);
  private static final int DEFAULT_HEARTBEAT_READ_TIMEOUT_SECONDS = 3;
  private final D2Client d2Client;
  private final String clusterDiscoveryD2ServiceName;

  public MetaStoreReader(D2Client d2Client, String clusterDiscoveryD2ServiceName) {
    this.d2Client = d2Client;
    this.clusterDiscoveryD2ServiceName = clusterDiscoveryD2ServiceName;
  }

  public long getHeartbeat(String storeName) {
    StoreMetaKey key =
        MetaStoreDataType.HEARTBEAT.getStoreMetaKey(Collections.singletonMap(KEY_STRING_STORE_NAME, storeName));
    try (AvroSpecificStoreClient<StoreMetaKey, StoreMetaValue> client = getVeniceClient(storeName)) {
      StoreMetaValue value = client.get(key).get(DEFAULT_HEARTBEAT_READ_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      if (value == null) {
        return 0;
      } else {
        return value.timestamp;
      }
    } catch (Exception e) {
      throw new VeniceException(e);
    }
  }

  /**
   * A recovery probe must read current store properties from the metadata data plane as well as a fresh heartbeat.
   * An ONLINE version or a successful controller/ZK read alone does not establish that its snapshot was rebuilt.
   */
  public long getHeartbeat(String clusterName, Store expectedStore) {
    String storeName = expectedStore.getName();
    Map<String, String> keyParts = new HashMap<>();
    keyParts.put(KEY_STRING_STORE_NAME, storeName);
    keyParts.put(KEY_STRING_CLUSTER_NAME, clusterName);
    StoreMetaKey propertiesKey = MetaStoreDataType.STORE_PROPERTIES.getStoreMetaKey(keyParts);
    StoreMetaKey heartbeatKey =
        MetaStoreDataType.HEARTBEAT.getStoreMetaKey(Collections.singletonMap(KEY_STRING_STORE_NAME, storeName));
    try (AvroSpecificStoreClient<StoreMetaKey, StoreMetaValue> client = getVeniceClient(storeName)) {
      StoreMetaValue properties =
          client.get(propertiesKey).get(DEFAULT_HEARTBEAT_READ_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      // Use the canonical Store copy/equality path, including legacy leader/follower defaults and Utf8 map keys.
      // ReadOnlyStore.cloneStoreProperties is a request payload projection, not the persisted record representation.
      if (properties == null || properties.storeProperties == null
          || !new ZKStore(properties.storeProperties).equals(expectedStore.cloneStore())) {
        throw new VeniceException("Metadata store properties are absent or stale for " + storeName);
      }
      StoreMetaValue heartbeat = client.get(heartbeatKey).get(DEFAULT_HEARTBEAT_READ_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      return heartbeat == null ? 0 : heartbeat.timestamp;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new VeniceException("Interrupted reading recovered metadata for " + storeName, e);
    } catch (ExecutionException | TimeoutException e) {
      throw new VeniceException("Cannot read recovered metadata for " + storeName, e);
    }
  }

  ClientConfig getClientConfig(String storeName) {
    return ClientConfig.defaultGenericClientConfig(VeniceSystemStoreUtils.getMetaStoreName(storeName))
        .setD2Client(d2Client)
        .setD2ServiceName(clusterDiscoveryD2ServiceName)
        .setStatTrackingEnabled(false)
        .setSpecificValueClass(StoreMetaValue.class);
  }

  AvroSpecificStoreClient<StoreMetaKey, StoreMetaValue> getVeniceClient(String storeName) {
    return ClientFactory.getAndStartSpecificAvroClient(getClientConfig(storeName));
  }
}
