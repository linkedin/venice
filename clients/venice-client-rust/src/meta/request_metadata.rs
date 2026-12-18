//! RequestBasedMetadata - Server-based metadata fetching implementation
//!
//! This module provides the main implementation for fetching and managing Venice store metadata.
//! It queries Venice servers via HTTP to retrieve schema information, routing tables, and version details.
//!
//! # Architecture
//!
//! The metadata system follows these principles:
//! - **Server-based fetching**: Metadata is fetched from the store's Venice servers over HTTP
//! - **Background refresh**: Periodic updates in background tasks (default: every 60 seconds)
//! - **Atomic updates**: Field updates use atomic operations for lock-free reads
//! - **Cache consistency**: Multiple concurrent caches managed with DashMap
//!
//! # Response schema
//!
//! A metadata response is decoded with the `com.linkedin.venice.metadata.response`
//! `MetadataResponseRecord` version the server reports. Versions 2 to 6 are embedded, and a newer
//! one is fetched from the routers.
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.fastclient.meta.RequestBasedMetadata`
//! Location: `/venice/clients/venice-client/src/main/java/com/linkedin/venice/fastclient/meta/RequestBasedMetadata.java`
//!
//! **Complete method mapping to Java implementation documented in each method's doc comment.**

use crate::client::request_context::{GetRequestContext, MultiKeyRequestContext};
use crate::client::retriable_client::RangeBasedRetryThreshold;
use crate::compression::{CompressorFactory, VeniceCompressor};
use crate::error::{VeniceError, VeniceResult};
use crate::meta::d2_service_discovery::D2ServiceDiscovery;
use crate::meta::helix_group_routing_strategy::{
    ClientRoutingStrategy, HelixGroupRoutingStrategy, HelixLeastLoadedGroupRoutingStrategy,
};
use crate::meta::instance_health_monitor::InstanceHealthMonitor;
use crate::meta::least_loaded_routing_strategy::LeastLoadedRoutingStrategy;
use crate::meta::metadata_extension::MetadataExtension;
use crate::meta::metadata_response::MetadataResponseRecord;
use crate::meta::schema_data::{SchemaData, SchemaEntry};
use crate::meta::store_listeners::{
    ExternalStorageReadMode, StorageMode, StoreChanges, StoreConfigChangeListener,
    StoreConfigSnapshot, StoreListeners, StoreVersionSwitchListener,
};
use crate::partitioner::DEFAULT_PARTITIONER_CLASS;
use crate::schema::{load_multi_get_request_schema, load_multi_get_response_schema};
use crate::transport::{CompressionStrategy, TransportClient, TransportClientResponse};
use apache_avro::Schema;
use arc_swap::{ArcSwap, ArcSwapOption};
use dashmap::DashMap;
use log::{debug, error, info, warn};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{Mutex, Notify, RwLock};
use tokio::task::JoinHandle;

/// Request ID generator for routing
/// Java: `private static final AtomicLong REQUEST_ID_GENERATOR = new AtomicLong();` (AbstractStoreMetadata.java line 41)
static REQUEST_ID_GENERATOR: AtomicI64 = AtomicI64::new(0);

/// A future that returns a panic in the future it wraps as `Err`, so a refresh that panics fails
/// the way one that errors does. The crate has no `futures` dependency for its `catch_unwind`.
struct CatchUnwind<F>(Pin<Box<F>>);

impl<F: Future> Future for CatchUnwind<F> {
    type Output = std::thread::Result<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.0.as_mut().poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Err(panic) => Poll::Ready(Err(panic)),
        }
    }
}

/// The warmup timeout to use. Java falls back to its 20-second default for a timeout that is not
/// positive (RequestBasedMetadata.java lines 184-186); a zero one would end every warmup at once.
fn effective_warmup_timeout(configured: Duration) -> Duration {
    if configured.is_zero() {
        crate::config::client_config::DEFAULT_CONN_WARMUP_TIMEOUT
    } else {
        configured
    }
}

/// Default batch get limit
/// Java: `Store.DEFAULT_BATCH_GET_LIMIT = 500` (Store.java)
const DEFAULT_BATCH_GET_LIMIT: i32 = 500;

/// Query action path segment for compression dictionary fetches.
/// Java: `QueryAction.DICTIONARY.toString().toLowerCase()` → `"dictionary"`
pub(crate) const TYPE_DICTIONARY: &str = "dictionary";

/// Java: `INITIAL_METADATA_FETCH_REFRESH_INTERVAL_IN_SECONDS = 5` (line 92)
const INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS: u64 = 5;

/// Java: `ZSTD_DICT_FETCH_TIMEOUT_IN_SECONDS = 10` (line 88)
const ZSTD_DICT_FETCH_TIMEOUT_SECS: u64 = 10;

/// Most replicas one dictionary fetch tries.
/// Java: `MAX_DICTIONARY_FETCH_ATTEMPTS = 3`
const MAX_DICTIONARY_FETCH_ATTEMPTS: usize = 3;

/// Java: `VERSION_PARTITION_SEPARATOR = "_"` (line 85)
const VERSION_PARTITION_SEPARATOR: &str = "_";

/// The store whose value schemas are the `MetadataResponseRecord` versions. Routers serve them like
/// the value schemas of any other store.
///
/// **Java**: `AvroProtocolDefinition.SERVER_METADATA_RESPONSE.getSystemStoreName()`
const METADATA_RESPONSE_SCHEMA_STORE: &str = "venice_system_store_SERVER_METADATA_RESPONSE";

/// The fields of a router's `value_schema/<store>/<id>` answer that a schema lookup reads.
///
/// **Java**: `com.linkedin.venice.controllerapi.SchemaResponse`, as `RouterBackedSchemaReader`
/// reads it.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct RouterSchemaResponse {
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    schema_str: Option<String>,
}

/// A cluster's advertised retry policy, kept with the cluster it came from.
///
/// **Java**: `RequestBasedMetadata.RetryPolicySnapshot`
/// The transport for metadata and dictionary fetches.
struct MetadataTransport {
    /// The server service the transport was created for, or `None` when a test injected it
    /// with `set_metadata_transport_client`, which discovery then keeps.
    service: Option<String>,
    client: Arc<dyn TransportClient>,
}

#[derive(Debug, Default)]
struct RetryPolicySnapshot {
    cluster: String,
    policy: Option<Arc<RangeBasedRetryThreshold>>,
}

/// Main RequestBasedMetadata implementation matching Java class structure
///
/// **Java class**: `com.linkedin.venice.fastclient.meta.RequestBasedMetadata`
/// Location: `/venice/clients/venice-client/src/main/java/com/linkedin/venice/fastclient/meta/RequestBasedMetadata.java`
///
/// Methods name the Java methods they port, with their line numbers.
pub struct RequestBasedMetadata {
    // Configuration
    /// **Java**: `ClientConfig clientConfig` parameter (`RequestBasedMetadata.java` constructor, line 165)
    config: crate::config::ClientConfig,
    pub(crate) store_name: String,

    // HTTP client for cluster D2 service discovery, dropped by `close()`.
    // **Java**: `d2TransportClient` (`RequestBasedMetadata.java` lines 132, 187)
    cluster_discovery_client: Arc<std::sync::RwLock<Option<Arc<dyn TransportClient>>>>,

    // Atomic fields for lock-free reads
    /// **Java**: `private final AtomicInteger currentVersion` (line 116)
    pub(crate) current_version: Arc<AtomicI32>,

    /// **Java**: `private final AtomicInteger latestSuperSetValueSchemaId` (line 117)
    latest_super_set_value_schema_id: Arc<AtomicI32>,

    /// **Java**: `private final AtomicInteger batchGetLimit` (line 139)
    batch_get_limit: Arc<AtomicI32>,

    /// The store's external storage read mode as the last metadata response sent it, decoded when
    /// a snapshot is built.
    /// **Java**: `private int externalStorageReadModeRaw`
    external_storage_read_mode: Arc<AtomicI32>,

    /// Storage mode per version, from the metadata of each version the servers reported as current.
    /// **Java**: `private final Map<Integer, StorageMode> versionStorageModeMap`
    version_storage_mode_map: Arc<DashMap<i32, StorageMode>>,

    /// The snapshot the last successful refresh built, written under `update_cache_mutex`.
    /// **Java**: `private StoreConfigSnapshot lastStoreConfigSnapshot`
    last_store_config_snapshot: Arc<std::sync::Mutex<Option<StoreConfigSnapshot>>>,

    /// Listeners told about version switches and store configuration changes.
    listeners: Arc<StoreListeners>,

    /// **Java**: `private volatile boolean isReady` (line 156)
    is_ready: Arc<AtomicBool>,

    /// Set by `close()`. A closed instance starts no refresh loop, and a `start()` that is
    /// waiting for readiness returns.
    /// **Java**: `private volatile boolean closed`
    closed: Arc<AtomicBool>,

    /// The Venice cluster that serves the store, from the `cluster` field of the discovery
    /// response. Request metrics and the retry policy are keyed on it.
    ///
    /// **Java**: `private AtomicReference<String> serverClusterName`, set to
    /// `discoveryResponse.getCluster()`
    ///
    /// Published via atomic Arc swap so readers on the hot path never block
    /// against background refresh / re-discovery.
    server_cluster_name: Arc<ArcSwap<String>>,

    /// The batch-get and compute retry thresholds the cluster advertises, and the cluster they
    /// came from. Published once per successful refresh.
    ///
    /// **Java**: `private volatile RetryPolicySnapshot retryPolicySnapshot`
    retry_policy: Arc<ArcSwap<RetryPolicySnapshot>>,

    /// The cluster an invalid retry policy was last warned about, and when, so a cluster that
    /// keeps advertising one warns once a minute rather than on every refresh.
    ///
    /// **Java**: the `RedundantExceptionFilter` check in `parseRetryPolicy`
    invalid_retry_policy_warned: Arc<std::sync::Mutex<Option<(String, std::time::Instant)>>>,

    // Concurrent caches matching Java's VeniceConcurrentHashMap
    /// **Java**: `private final AtomicReference<SchemaData> schemas` (line 118)
    ///
    /// Published via atomic Arc swap. Refresh builds a new immutable
    /// `SchemaData` snapshot (cloned + mutated) and swaps it in; readers
    /// (`get_key_schema`, `get_value_schema`, ...) see a consistent snapshot
    /// with zero synchronization. Writes are serialized by
    /// `update_cache_mutex`, so no RCU loop is needed.
    schemas: Arc<ArcSwap<SchemaData>>,

    /// **Java**: `private final Map<String, List<String>> readyToServeInstancesMap` (line 119)
    pub(crate) ready_to_serve_instances_map: Arc<DashMap<String, Vec<String>>>,

    /// **Java**: `private final Map<Integer, VenicePartitioner> versionPartitionerMap` (line 121)
    version_partitioner_map: Arc<DashMap<i32, Arc<dyn crate::partitioner::VenicePartitioner>>>,

    /// **Java**: `private final Map<Integer, Integer> versionPartitionCountMap` (line 122)
    pub(crate) version_partition_count_map: Arc<DashMap<i32, i32>>,

    /// **Java**: `private final Map<Integer, ByteBuffer> versionZstdDictionaryMap` (line 123)
    version_zstd_dictionary_map: Arc<DashMap<i32, Vec<u8>>>,

    /// Transport for requests to the store's replicas, which take absolute URLs: the client's
    /// HTTP transport, as for reads.
    /// **Java**: `r2TransportClient`
    replica_transport: Arc<std::sync::RwLock<Arc<dyn TransportClient>>>,

    /// `MetadataResponseRecord` schemas this client does not embed, fetched from the routers by
    /// schema id.
    ///
    /// **Java**: `RouterBackedSchemaReader metadataResponseSchemaReader` (line 154)
    metadata_response_schemas: Arc<DashMap<i32, Arc<Schema>>>,

    /// Compression strategy per version, populated by `update_cache()`.
    /// Used to determine whether a dictionary should be expected for a given version.
    version_compression_strategy_map: Arc<DashMap<i32, CompressionStrategy>>,

    /// Factory for creating and caching compressor instances.
    ///
    /// **Java equivalent**: `CompressorFactory compressorFactory` (AbstractStoreMetadata.java)
    compressor_factory: Arc<CompressorFactory>,

    /// Retry counter for version switching failures
    /// Used for better logging when partition resources aren't ready
    version_switch_retry_count: Arc<AtomicI32>,

    /// Cluster-level OTel metrics (version updates, metadata staleness).
    /// **Java equivalent**: `ClusterStats clusterStats` (RequestBasedMetadata.java line 136)
    cluster_metrics: crate::metrics::ClusterMetrics,

    /// Active warmup entries for connection warmup tracking and cleanup
    warmup_futures: Arc<DashMap<String, crate::meta::connection_warmup::WarmupEntry>>,

    // Refresh task management
    /// **Java**: `private ScheduledExecutorService scheduler` (line 98)
    refresh_task: Arc<RwLock<Option<JoinHandle<()>>>>,

    /// Sync handle onto the same task as `refresh_task`.
    ///
    /// `stop_refresh_loop` is the ordered path and takes the async lock, but a
    /// caller being dropped cannot await. `AbortHandle::abort` is sync and
    /// non-blocking, so a `Drop` can reach the loop through this without
    /// blocking the thread it runs on.
    refresh_abort: Arc<std::sync::Mutex<Option<tokio::task::AbortHandle>>>,

    /// **Java**: Notify equivalent to `CountDownLatch isReadyLatch` (line 157)
    ready_notify: Arc<Notify>,

    /// **Java**: updateCache synchronization
    update_cache_mutex: Arc<Mutex<()>>,

    /// Refresh interval in seconds
    /// **Java**: `private long refreshIntervalInSeconds` (line 94)
    refresh_interval_secs: Arc<AtomicU64>,

    /// Routing strategy for replica selection
    /// **Java**: `protected volatile AbstractClientRoutingStrategy routingStrategy` (line 44)
    /// Initialized in constructor via `getRoutingStrategy(clientRoutingStrategyType)`.
    routing_strategy: Arc<dyn ClientRoutingStrategy>,

    /// Instance health monitor for tracking replica health
    /// **Java**: `private final InstanceHealthMonitor instanceHealthMonitor` (line 43)
    instance_health_monitor: Arc<InstanceHealthMonitor>,

    /// Transport for metadata and dictionary fetches, targeting the discovered server service.
    /// `discover_d2_service()` replaces it when the store moves to another service.
    ///
    /// **Java**: `d2TransportClient.setServiceName(serverD2ServiceName)` on every discovery
    metadata_transport: Arc<ArcSwapOption<MetadataTransport>>,

    /// Pre-parsed Avro schema for multi-get request serialization.
    /// Initialized once during `update_cache`, reused for every batch-get call.
    /// Wrapped in `Arc<Schema>` so callers clone a ref-count, not the schema tree.
    ///
    /// **Java**: `private static final RecordSerializer<MultiGetRouterRequestKeyV1> MULTI_GET_REQUEST_SERIALIZER`
    multi_get_request_schema: Arc<std::sync::OnceLock<Arc<Schema>>>,

    /// Pre-parsed Avro schema for multi-get response deserialization.
    /// Initialized once during `update_cache`, reused for every batch-get call.
    /// Wrapped in `Arc<Schema>` so callers clone a ref-count, not the schema tree.
    ///
    /// **Java**: `private static final RecordDeserializer<MultiGetResponseRecordV1>`
    multi_get_response_schema: Arc<std::sync::OnceLock<Arc<Schema>>>,

    /// Per-store extension created by `ClientConfig::metadata_extension_factory`,
    /// notified after every refresh (step 13 of `update_cache`) and consulted
    /// for a key transcoder when serializing keys.
    extension: Option<Arc<dyn MetadataExtension>>,
}

impl RequestBasedMetadata {
    /// Factory method to construct RequestBasedMetadata from ClientConfig
    ///
    /// This follows the Java factory pattern from `ClientFactory.constructStoreMetadataReader()`
    ///
    /// **Java equivalent**: `ClientFactory.constructStoreMetadataReader(ClientConfig clientConfig)`
    /// (ClientFactory.java lines 77-86)
    ///
    /// # Arguments
    /// * `config` - Client configuration containing store name, D2 client, and other settings
    ///
    /// # Returns
    /// `RequestBasedMetadata` instance configured for server-based metadata fetching
    ///
    /// # Java Implementation
    /// ```java
    /// private static StoreMetadata constructStoreMetadataReader(ClientConfig clientConfig) {
    ///     if (clientConfig.getStoreMetadataFetchMode() == SERVER_BASED_METADATA) {
    ///       Objects.requireNonNull(clientConfig.getClusterDiscoveryD2Service());
    ///       Objects.requireNonNull(clientConfig.getD2Client());  // ← From config!
    ///       return new RequestBasedMetadata(
    ///           clientConfig,
    ///           new D2TransportClient(clientConfig.getClusterDiscoveryD2Service(), clientConfig.getD2Client()));
    ///     }
    ///     throw new VeniceUnsupportedOperationException(...);
    /// }
    /// ```
    pub async fn from_config(config: impl Into<crate::config::ClientConfig>) -> VeniceResult<Self> {
        let config = config.into();

        // The builder rejects both, but the fields are public, so a config changed after `build()`
        // would otherwise run without the feature it asked for.
        if config.vson_store {
            return Err(VeniceError::ConfigError(
                "vson_store is not supported".to_string(),
            ));
        }
        if !config.har_clusters.is_empty() {
            return Err(VeniceError::ConfigError(
                "har_clusters is not supported: this client does not switch to HelixAssisted \
                 routing for the clusters in it"
                    .to_string(),
            ));
        }

        // Validate required fields
        // **Java**: Lines 49-50 (Objects.requireNonNull)
        if config.cluster_discovery_d2_service.is_empty() {
            return Err(VeniceError::ConfigError(
                "cluster_discovery_d2_service is required for ServerBased metadata fetch mode"
                    .to_string(),
            ));
        }

        // The builder rejects these too, but the fields are public and can change after
        // build(). A sub-second refresh interval truncates to zero seconds and refreshes
        // continuously, and a zero heartbeat interval panics `tokio::time::interval`.
        if config.metadata_refresh_interval < Duration::from_secs(1) {
            return Err(VeniceError::ConfigError(format!(
                "metadata_refresh_interval must be at least one second, got {:?}",
                config.metadata_refresh_interval
            )));
        }
        if config
            .instance_health_monitor_config
            .heartbeat_interval_secs
            == 0
        {
            return Err(VeniceError::ConfigError(
                "instance_health_monitor_config.heartbeat_interval_secs must be at least one"
                    .to_string(),
            ));
        }

        let service_transport_factory =
            config.service_transport_factory.as_ref().ok_or_else(|| {
                VeniceError::ConfigError(
                    "service_transport_factory is required for ServerBased metadata fetch mode. \
                 Use ClientConfigBuilder::service_transport_factory() to provide it."
                        .to_string(),
                )
            })?;

        // Create the transport for cluster discovery
        // **Java**: new D2TransportClient(clusterDiscoveryD2ServiceName, d2TransportClient.getD2Client())
        // (RequestBasedMetadata.java line 196)
        let cluster_discovery_client = service_transport_factory
            .create(
                &config.cluster_discovery_d2_service,
                Arc::clone(&config.http_client) as Arc<dyn TransportClient>,
            )
            .await?;

        Ok(Self::init(config, cluster_discovery_client))
    }

    /// Internal constructor that builds the struct from an already-created transport.
    /// Used by `from_config()` and by the test-only `set_cluster_discovery_client()` helper.
    fn init(
        config: crate::config::ClientConfig,
        cluster_discovery_client: Arc<dyn TransportClient>,
    ) -> Self {
        // Extract values from ClientConfig
        // **Java**: Lines 121-133
        let store_name = config.store_name.clone();
        let refresh_interval_secs = config.metadata_refresh_interval.as_secs();

        // Create instance health monitor
        // **Java**: RequestBasedMetadata(clientConfig, d2TransportClient) builds
        // `new InstanceHealthMonitor(clientConfig.getInstanceHealthMonitorConfig())`, so each
        // metadata owns its monitor and the live-instance pruning of one store cannot clear
        // another store's health state.
        let instance_health_monitor = Arc::new(InstanceHealthMonitor::new(
            config.instance_health_monitor_config.clone(),
            Arc::clone(&config.http_client),
        ));

        // Initialize routing strategy based on config
        // **Java**: this.storeName = clientConfig.getStoreName(); (AbstractStoreMetadata.java line 65)
        // **Java**: ClientRoutingStrategyType clientRoutingStrategyType = clientConfig.getClientRoutingStrategyType(); (line 67)
        // **Java**: LOGGER.info("Chose the following routing strategy: {} for store: {}", clientRoutingStrategyType, storeName);

        // **Java**: this.routingStrategy = getRoutingStrategy(clientRoutingStrategyType); (`AbstractStoreMetadata.java` line 73)
        // Note: In Java, getRoutingStrategy(clientRoutingStrategyType) accesses this.clientConfig and this.storeName
        // In Rust, we pass them explicitly since we're calling during construction before self exists
        let routing_strategy = Self::get_routing_strategy(
            &config,
            &store_name,
            config.client_routing_strategy_type,
            Arc::clone(&instance_health_monitor),
        );

        let extension = config
            .metadata_extension_factory
            .as_ref()
            .map(|factory| factory.create(&store_name));
        let server_cluster_name = Arc::new(ArcSwap::from_pointee(String::new()));
        let cluster_metrics = crate::metrics::ClusterMetrics::with_settings(
            &store_name,
            crate::metrics::ClusterNameDimension::new(Arc::clone(&server_cluster_name)),
            &config.metrics_settings(),
        );
        let replica_transport = Arc::clone(&config.http_client) as Arc<dyn TransportClient>;

        Self {
            store_name: store_name.clone(),
            config,
            cluster_discovery_client: Arc::new(std::sync::RwLock::new(Some(
                cluster_discovery_client,
            ))),
            current_version: Arc::new(AtomicI32::new(-1)),
            latest_super_set_value_schema_id: Arc::new(AtomicI32::new(-1)),
            batch_get_limit: Arc::new(AtomicI32::new(0)),
            external_storage_read_mode: Arc::new(AtomicI32::new(
                ExternalStorageReadMode::VeniceOnly as i32,
            )),
            version_storage_mode_map: Arc::new(DashMap::new()),
            last_store_config_snapshot: Arc::new(std::sync::Mutex::new(None)),
            listeners: Arc::new(StoreListeners::default()),
            is_ready: Arc::new(AtomicBool::new(false)),
            closed: Arc::new(AtomicBool::new(false)),
            server_cluster_name,
            retry_policy: Arc::new(ArcSwap::from_pointee(RetryPolicySnapshot::default())),
            invalid_retry_policy_warned: Arc::new(std::sync::Mutex::new(None)),
            cluster_metrics,
            schemas: Arc::new(ArcSwap::from_pointee(SchemaData::new(store_name))),
            ready_to_serve_instances_map: Arc::new(DashMap::new()),
            version_partitioner_map: Arc::new(DashMap::new()),
            version_partition_count_map: Arc::new(DashMap::new()),
            version_zstd_dictionary_map: Arc::new(DashMap::new()),
            replica_transport: Arc::new(std::sync::RwLock::new(replica_transport)),
            metadata_response_schemas: Arc::new(DashMap::new()),
            version_compression_strategy_map: Arc::new(DashMap::new()),
            compressor_factory: Arc::new(CompressorFactory::new()),
            version_switch_retry_count: Arc::new(AtomicI32::new(0)),
            warmup_futures: Arc::new(DashMap::new()),
            refresh_task: Arc::new(RwLock::new(None)),
            refresh_abort: Arc::new(std::sync::Mutex::new(None)),
            ready_notify: Arc::new(Notify::new()),
            update_cache_mutex: Arc::new(Mutex::new(())),
            refresh_interval_secs: Arc::new(AtomicU64::new(refresh_interval_secs)),
            routing_strategy,
            instance_health_monitor,
            metadata_transport: Arc::new(ArcSwapOption::empty()),
            multi_get_request_schema: Arc::new(std::sync::OnceLock::new()),
            multi_get_response_schema: Arc::new(std::sync::OnceLock::new()),
            extension,
        }
    }

    /// Create a routing strategy for the specified type.
    ///
    /// **Java method**: `private AbstractClientRoutingStrategy getRoutingStrategy(ClientRoutingStrategyType clientRoutingStrategyType)`
    /// (AbstractStoreMetadata.java lines 101-132)
    ///
    /// This method accesses `self.config` and `self.store_name` directly, matching Java's access to
    /// `this.clientConfig` and `this.storeName` (via `getStoreName()`).
    ///
    /// # Arguments
    ///
    /// * `client_routing_strategy_type` - The type of routing strategy to create
    ///
    /// # Returns
    ///
    /// Arc-wrapped routing strategy trait object
    fn get_routing_strategy(
        config: &crate::config::ClientConfig,
        store_name: &str,
        client_routing_strategy_type: crate::meta::ClientRoutingStrategyType,
        instance_health_monitor: Arc<InstanceHealthMonitor>,
    ) -> Arc<dyn ClientRoutingStrategy> {
        use crate::meta::ClientRoutingStrategyType;

        match client_routing_strategy_type {
            ClientRoutingStrategyType::HelixAssisted => {
                // Java case HELIX_ASSISTED: (line 103)
                if config.is_least_loaded_routing_strategy_for_helix_group_routing() {
                    // Java: new HelixLeastLoadedGroupRoutingStrategy(instanceHealthMonitor, metricsRepository, getStoreName())
                    Arc::new(HelixLeastLoadedGroupRoutingStrategy::with_metrics_settings(
                        instance_health_monitor,
                        store_name.to_string(),
                        &config.metrics_settings(),
                    )) as Arc<dyn ClientRoutingStrategy>
                } else {
                    // Java: new HelixGroupRoutingStrategy(instanceHealthMonitor, metricsRepository, getStoreName())
                    Arc::new(HelixGroupRoutingStrategy::with_metrics_settings(
                        instance_health_monitor,
                        store_name.to_string(),
                        &config.metrics_settings(),
                    )) as Arc<dyn ClientRoutingStrategy>
                }
            }
            ClientRoutingStrategyType::LeastLoaded => {
                // Java case LEAST_LOADED: (AbstractStoreMetadata.java line 127)
                // Java: return new LeastLoadedClientRoutingStrategy(this.instanceHealthMonitor);
                Arc::new(LeastLoadedRoutingStrategy::new(instance_health_monitor))
                    as Arc<dyn ClientRoutingStrategy>
            }
        }
    }

    /// Get the instance health monitor.
    ///
    /// **Java method**: `protected InstanceHealthMonitor getInstanceHealthMonitor()`
    /// (AbstractStoreMetadata.java lines 189-191)
    ///
    /// # Returns
    ///
    /// Reference to the instance health monitor
    pub fn get_instance_health_monitor(&self) -> Arc<InstanceHealthMonitor> {
        Arc::clone(&self.instance_health_monitor)
    }

    /// Get the cluster-level metrics instance.
    pub(crate) fn get_cluster_metrics(&self) -> &crate::metrics::ClusterMetrics {
        &self.cluster_metrics
    }

    /// The name of the store this metadata is for.
    ///
    /// **Java method**: `StoreMetadata.getStoreName()`
    pub fn get_store_name(&self) -> &str {
        &self.store_name
    }

    /// Get the cluster name
    ///
    /// **Java method**: `public String getClusterName()`
    /// (RequestBasedMetadata.java lines 224-226)
    ///
    /// Lock-free: loads the current snapshot via atomic Arc swap.
    /// The store's cluster as a metric dimension, following each discovery.
    pub(crate) fn cluster_name_dimension(&self) -> crate::metrics::ClusterNameDimension {
        crate::metrics::ClusterNameDimension::new(Arc::clone(&self.server_cluster_name))
    }

    pub fn get_cluster_name(&self) -> String {
        (**self.server_cluster_name.load()).clone()
    }

    /// Get current store version
    ///
    /// **Java method**: `public int getCurrentStoreVersion()`
    /// (RequestBasedMetadata.java lines 226-231)
    ///
    /// Throws error if metadata is not ready yet.
    pub fn get_current_store_version(&self) -> VeniceResult<i32> {
        if !self.is_ready() {
            return Err(VeniceError::MetadataError(format!(
                "{} metadata is not ready yet, retry in sometime",
                self.store_name
            )));
        }
        Ok(self.current_version.load(Ordering::Acquire))
    }

    /// Get partition ID for a key in a specific version
    ///
    /// **Java method**: `public int getPartitionId(int version, ByteBuffer key)`
    /// (RequestBasedMetadata.java lines 237-243)
    ///
    /// # Arguments
    /// * `version` - The store version number
    /// * `key` - The key bytes
    ///
    /// # Returns
    /// Partition ID for the given key in the specified version
    ///
    /// # Errors
    /// Returns error if version is unknown or partition count is missing
    pub fn get_partition_id(&self, version: i32, key: &[u8]) -> VeniceResult<i32> {
        // Java: VenicePartitioner partitioner = versionPartitionerMap.get(version);
        let partitioner = self.version_partitioner_map.get(&version).ok_or_else(|| {
            VeniceError::ClientException(format!(
                "Unknown version number: {} for store: {}",
                version, self.store_name
            ))
        })?;

        // Java: return partitioner.getPartitionId(key, versionPartitionCountMap.get(version));
        let partition_count = self
            .version_partition_count_map
            .get(&version)
            .ok_or_else(|| {
                VeniceError::ClientException(format!(
                    "Partition count not found for version: {} in store: {}",
                    version, self.store_name
                ))
            })?;

        Ok(partitioner.get_partition_id(key, *partition_count))
    }

    /// Create a partitioner based on class name and parameters
    ///
    /// **Java equivalent**: `PartitionUtils.getVenicePartitioner()`
    /// (PartitionUtils.java lines 128-137)
    ///
    /// # Arguments
    /// * `partitioner_class` - Fully qualified class name (e.g., "com.linkedin.venice.partitioner.DefaultVenicePartitioner")
    /// * `partitioner_params` - Parameters map for partitioner configuration
    ///
    /// # Returns
    /// Arc-wrapped partitioner implementing VenicePartitioner trait
    fn create_partitioner(
        &self,
        partitioner_class: &str,
        partitioner_params: &HashMap<String, String>,
    ) -> VeniceResult<Arc<dyn crate::partitioner::VenicePartitioner>> {
        // Java: VenicePartitioner partitioner = ReflectUtils.callConstructor(...)
        // Rust cannot load a class by name: the default partitioner is built in, and the
        // application registers a factory for any other class.
        if partitioner_class == DEFAULT_PARTITIONER_CLASS {
            // Create with properties
            let props = partitioner_params.clone();
            let partitioner = crate::partitioner::DefaultVenicePartitioner::with_properties(props);
            return Ok(Arc::new(partitioner));
        }
        if let Some(factory) = self.config.partitioner_factories.get(partitioner_class) {
            return factory(partitioner_params);
        }

        // Unknown partitioner class. No refresh can fix a factory the application did not
        // register, so this is a configuration error, which ends start().
        Err(VeniceError::ConfigError(format!(
            "Unknown or unsupported partitioner class '{}' while creating metadata partitioner. \
            Only '{}' is built in; register a factory for other classes with \
            ClientConfigBuilder::partitioner_factory. Partitioner params: {:?}",
            partitioner_class, DEFAULT_PARTITIONER_CLASS, partitioner_params
        )))
    }

    /// Select a replica for a given partition with routing strategy
    ///
    /// **Java method**: `public String getReplica(long requestId, int groupId, int version,
    ///     int partitionId, Set<String> excludedInstances)` (AbstractStoreMetadata.java line 161)
    ///
    /// This method:
    /// 1. Gets all replicas for the partition
    /// 2. Applies group-based routing if groupId is provided
    /// 3. Uses routing strategy to select best replica
    /// 4. Excludes unhealthy or blacklisted instances
    ///
    /// # Arguments
    /// * `request_id` - Unique request ID for routing decisions
    /// * `group_id` - Optional Helix group ID for group-aware routing
    /// * `version` - Store version number
    /// * `partition_id` - Partition ID to route to
    /// * `excluded_instances` - Set of instance URLs to exclude from selection
    ///
    /// # Returns
    /// Selected replica instance or error if no healthy replicas available
    ///
    /// Implement replica selection logic with:
    /// - RoutingStrategy integration (HelixGroupRoutingStrategy)
    /// - InstanceHealthMonitor integration
    /// - Group-aware routing support
    pub fn get_replica(
        &self,
        request_id: u64,
        group_id: Option<i32>,
        version: i32,
        partition_id: i32,
        excluded_instances: &std::collections::HashSet<String>,
    ) -> VeniceResult<String> {
        // Java: List<String> replicas = getReplicas(version, partitionId);
        // (AbstractStoreMetadata.java line 162)
        let replicas = self.get_replicas(version, partition_id);

        // Java: Filter out excluded instances
        // (AbstractStoreMetadata.java lines 165-174)
        let filtered_replicas: Vec<String> = if excluded_instances.is_empty() {
            replicas
        } else {
            replicas
                .into_iter()
                .filter(|replica| !excluded_instances.contains(replica))
                .collect()
        };

        if filtered_replicas.is_empty() {
            return Err(VeniceError::ClientException(format!(
                "No available replicas for store: {}, version: {}, partition: {} after filtering",
                self.store_name, version, partition_id
            )));
        }

        // Java: return routingStrategy.getReplicas(requestId, groupId, filteredReplicas);
        // (AbstractStoreMetadata.java line 176)

        // Java passes the group the caller already chose to the strategy as is. Only a caller that has
        // not chosen one gets a group picked here.
        let routing_strategy = &self.routing_strategy;
        let effective_group_id = match group_id {
            Some(group_id) => group_id,
            None => routing_strategy.get_helix_group_id(request_id as i64, -1),
        };

        let selected_replica = routing_strategy.get_replicas(
            request_id as i64,
            effective_group_id,
            &filtered_replicas,
        );

        match selected_replica {
            Some(replica) => Ok(replica),
            None => Err(VeniceError::ClientException(format!(
                "No healthy replica found for store: {}, version: {}, partition: {}",
                self.store_name, version, partition_id
            ))),
        }
    }

    /// Route a request to get partition ID and replica
    ///
    /// Route a request for a single GET operation.
    ///
    /// This method populates the GetRequestContext with all necessary routing information
    /// including server cluster name, instance health monitor, current version, request ID,
    /// helix group ID, partition ID, and replica route.
    ///
    /// **Java method**: `public <K> void routeRequest(RequestContext requestContext, RecordSerializer<K> keySerializer)`
    /// (AbstractStoreMetadata.java lines 239-327)
    ///
    /// # Arguments
    /// * `request_context` - Mutable reference to GetRequestContext to populate with routing info
    ///
    /// # Errors
    /// Returns error if:
    /// - Serialized key is not set
    /// - Partition ID cannot be determined
    /// - Invalid partition ID (< 0)
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use venice_client::meta::request_metadata::RequestBasedMetadata;
    /// # use venice_client::client::request_context::GetRequestContext;
    /// # use venice_client::client::VeniceKey;
    /// # async fn example(metadata: &RequestBasedMetadata) -> Result<(), Box<dyn std::error::Error>> {
    /// let mut request_context: GetRequestContext<VeniceKey<String>> = GetRequestContext::new();
    /// request_context.set_serialized_key(b"my_key".to_vec());
    ///
    /// metadata.route_request(&mut request_context).await?;
    ///
    /// assert!(request_context.get_partition_id() >= 0);
    /// assert!(!request_context.get_route().is_empty());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn route_request<K: crate::client::VeniceKeyBound>(
        &self,
        request_context: &mut GetRequestContext<K>,
    ) -> VeniceResult<()> {
        // 1. Set server cluster name
        // Java: requestContext.setServerClusterName(getClusterName()); (`AbstractStoreMetadata.java` line 240)
        let cluster_name = (**self.server_cluster_name.load()).clone();
        request_context
            .base_mut()
            .set_server_cluster_name(cluster_name);

        // 2. Note: Instance health monitor is available in RequestBasedMetadata,
        // not stored in request context in Rust implementation

        // 3. Determine current version
        // Java: int currentVersion = requestContext.getCurrentVersion(); if (currentVersion <= 0) { currentVersion = getCurrentStoreVersion(); } (lines 243-250)
        let mut current_version = request_context.base().get_current_version();
        if current_version <= 0 {
            // For retry request, the current version field should be setup by the caller already
            current_version = self.get_current_store_version()?;
            request_context
                .base_mut()
                .set_current_version(current_version);
        }

        // 4. Generate and set request ID
        // Java: requestContext.setRequestId(REQUEST_ID_GENERATOR.getAndIncrement()); (line 251)
        let request_id = REQUEST_ID_GENERATOR.fetch_add(1, Ordering::Relaxed);
        request_context.base_mut().set_request_id(request_id);

        // 5. Determine helix group ID using routing strategy
        // Java: int groupId = routingStrategy.getHelixGroupId(requestContext.getRequestId(),
        // requestContext.getHelixGroupId(), requestContext.getRoutingKeyCount()); (lines 252-255). The key
        // count is for latency-adaptive group selection, which this client does not support.
        let routing_strategy = &self.routing_strategy;
        let group_id = routing_strategy
            .get_helix_group_id(request_id, request_context.base().get_helix_group_id());
        request_context.base_mut().set_helix_group_id(group_id);

        // 6. Track request for metrics and load balancing
        // Java: routingStrategy.trackRequest(requestContext); (line 260)
        routing_strategy.track_request(request_context.base());

        // 7. Handle SINGLE_GET request type
        // Java: if (requestType.equals(RequestType.SINGLE_GET)) { ... } (line 263)

        // Serialize the key if not already done.
        // Java: byte[] serializedKey = getRequestContext.getSerializedKey();
        //       if (serializedKey == null) {
        //           serializedKey = keySerializer.serialize(getRequestContext.getKey()); (lines 265-269)
        //           getRequestContext.setSerializedKey(serializedKey);
        //       }
        if request_context.get_serialized_key().is_empty() {
            let key_serializer = self.build_key_serializer().await?;
            let serialized = {
                let key = request_context.get_key().ok_or_else(|| {
                    VeniceError::ClientException(
                        "Neither serialized key nor key object is set on request context"
                            .to_string(),
                    )
                })?;
                key.serialize_for_routing(&key_serializer)?
            };
            request_context.set_serialized_key(serialized);
        }
        let serialized_key = request_context.get_serialized_key();

        // 8. Get partition ID
        // Java: int partitionId = getRequestContext.getPartitionId(); if (partitionId < 0) { ... } (lines 266-274)
        let mut partition_id = request_context.get_partition_id();
        if partition_id < 0 {
            partition_id = self.get_partition_id(current_version, serialized_key)?;
            if partition_id < 0 {
                return Err(VeniceError::ClientException(format!(
                    "Invalid partition id found: {} for single key lookup",
                    partition_id
                )));
            }
            request_context.set_partition_id(partition_id);
        }

        // 9. Get replica using getReplica with routing strategy
        // Java: String route = getReplica(requestContext.getRequestId(), groupId, currentVersion, partitionId, getRequestContext.getRouteRequestMap().keySet()); (lines 282-287)
        let excluded_instances: std::collections::HashSet<String> = request_context
            .base()
            .get_route_request_map()
            .keys()
            .cloned()
            .collect();

        match self.get_replica(
            request_id as u64,
            Some(group_id), // pass the group_id determined in step 5
            current_version,
            partition_id,
            &excluded_instances,
        ) {
            Ok(route) => {
                // Java: getRequestContext.setRoute(route); (line 291)
                request_context.set_route(route);
            }
            Err(_) => {
                // Java: if (route == null) { getRequestContext.addNonAvailableReplicaPartition(partitionId); } (lines 289-290)
                request_context
                    .base_mut()
                    .add_non_available_replica_partition(partition_id);
            }
        }

        Ok(())
    }

    /// Route a batch-get (multi-key) request: assign each key to a partition
    /// and route, grouping keys by route for scatter-gather dispatch.
    ///
    /// Mirrors the `MULTI_GET_STREAMING` / `COMPUTE_STREAMING` branch of the
    /// Java `routeRequest` method.
    ///
    /// Steps (matching Java lines 219-248 in AbstractStoreMetadata.java):
    ///   1. Set server cluster name
    ///   2. Determine current version (retry contexts carry their own)
    ///   3. Generate request ID
    ///   4. Determine helix group ID via routing strategy
    ///   5. Track request for metrics / load balancing
    ///   6. For each key:
    ///      a. Compute partition ID via the version partitioner
    ///      b. Find or cache a route for that partition (partition → route map)
    ///      c. `add_key` on the context to group the key under its route
    ///   7. Set fanout size
    ///
    /// **Java method**: `void routeRequest(RequestContext, RecordSerializer<K>)` —
    /// `MULTI_GET_STREAMING` branch
    /// (`AbstractStoreMetadata.java` lines 288-317)
    pub async fn route_batch_request<K: crate::client::VeniceKeyBound>(
        &self,
        request_context: &mut MultiKeyRequestContext<K>,
        key_serializer: &crate::client::KeySerializer<'_>,
    ) -> VeniceResult<()> {
        // 1. Set server cluster name
        // Java: requestContext.setServerClusterName(getClusterName()); (line 240)
        let cluster_name = (**self.server_cluster_name.load()).clone();
        request_context
            .base_mut()
            .set_server_cluster_name(cluster_name);

        // 2. Determine current version
        // Java: int currentVersion = requestContext.getCurrentVersion();
        //       if (currentVersion <= 0) { currentVersion = getCurrentStoreVersion(); } (lines 243-250)
        let mut current_version = request_context.base().get_current_version();
        if current_version <= 0 {
            current_version = self.get_current_store_version()?;
            request_context
                .base_mut()
                .set_current_version(current_version);
        }

        // 3. Generate and set request ID
        // Java: requestContext.setRequestId(REQUEST_ID_GENERATOR.getAndIncrement()); (line 251)
        let request_id = REQUEST_ID_GENERATOR.fetch_add(1, Ordering::Relaxed);
        request_context.base_mut().set_request_id(request_id);

        // 4. Determine helix group ID
        // Java: int groupId = routingStrategy.getHelixGroupId(...); (lines 252-255)
        let routing_strategy = &self.routing_strategy;
        let group_id = routing_strategy
            .get_helix_group_id(request_id, request_context.base().get_helix_group_id());
        request_context.base_mut().set_helix_group_id(group_id);

        // 5. Track request for metrics and load balancing
        // Java: routingStrategy.trackRequest(requestContext); (line 260)
        routing_strategy.track_request(request_context.base());

        // 6. Route each key: partition → route, group by route
        // Java: Map<Integer, String> partitionRouteMap = new HashMap<>(); (line 299)
        // Cache partition → route so keys on the same partition reuse the
        // same route without a replica lookup.  `Arc<str>` avoids cloning the
        // full String on every cache hit — only the ref-count is bumped.
        let mut partition_route_map: HashMap<i32, Arc<str>> = HashMap::new();

        // Java: Set<K> keys = multiKeyRequestContext.getKeys(); (line 297)
        // Take keys out to avoid borrow conflict with add_key, then restore
        // them after the loop so that get_keys() still returns the original
        // key set (matching Java's reference-based iteration which leaves the
        // Set<K> intact).
        let keys = request_context.take_keys();
        let keys_snapshot = keys.clone();

        // Only time key transcoding when a key transcoder serializes the keys; skip
        // it otherwise to avoid 2x Instant::now() syscalls per key in large batches.
        let time_transcode = matches!(key_serializer, crate::client::KeySerializer::Transcoder(_));

        for key in keys {
            // Java: byte[] keyBytes = keySerializer.serialize(key); (line 302)
            let transcode_start = if time_transcode {
                Some(tokio::time::Instant::now())
            } else {
                None
            };
            let key_bytes = key.serialize_for_routing(key_serializer)?;
            if let Some(start) = transcode_start {
                request_context
                    .base_mut()
                    .add_transcode_time_ns(start.elapsed().as_nanos() as i64);
            }
            let partition_id = self.get_partition_id(current_version, &key_bytes)?;

            // Java: String route = partitionRouteMap.computeIfAbsent(
            //           partitionId,
            //           (ignored) -> getReplica(...,
            //               multiKeyRequestContext.getRoutesForPartitionMapping()
            //                   .getOrDefault(partitionId, Collections.emptySet())));
            //       (lines 306-314)
            let route = if let Some(cached_route) = partition_route_map.get(&partition_id) {
                Some(Arc::clone(cached_route))
            } else {
                let excluded = request_context
                    .get_routes_for_partition_mapping()
                    .get(&partition_id)
                    .cloned()
                    .unwrap_or_default();
                match self.get_replica(
                    request_id as u64,
                    Some(group_id),
                    current_version,
                    partition_id,
                    &excluded,
                ) {
                    Ok(route) => {
                        let route: Arc<str> = Arc::from(route);
                        partition_route_map.insert(partition_id, Arc::clone(&route));
                        Some(route)
                    }
                    Err(_) => None,
                }
            };

            match route {
                Some(route) => {
                    // Java: multiKeyRequestContext.addKey(route, key, keyBytes, partitionId);
                    //       (line 321)
                    request_context.add_key(route.to_string(), key, key_bytes, partition_id);
                }
                None => {
                    // Java: multiKeyRequestContext.addNonAvailableReplicaPartition(partitionId);
                    //       (line 318)
                    request_context
                        .base_mut()
                        .add_non_available_replica_partition(partition_id);
                }
            }
        }

        // Restore the original key set so callers can still use get_keys().
        request_context.set_keys(keys_snapshot);

        // 7. Set fanout size
        // Java: multiKeyRequestContext.setFanoutSize(multiKeyRequestContext.getRoutes().size());
        //       (line 323)
        let fanout = request_context.get_routes().count();
        request_context.set_fanout_size(fanout);

        Ok(())
    }

    /// Track health based on a request to an instance.
    ///
    /// Delegates to `InstanceHealthMonitor::track_health_based_on_request_to_instance`.
    /// Returns a `RequestTracker` that must be completed with the HTTP status code
    /// when the request finishes. If the tracker is dropped without being completed,
    /// the request is treated as a 503 (Service Unavailable).
    ///
    /// **Java method**: `protected CompletableFuture<Integer> trackHealthBasedOnRequestToInstance(
    ///     String instanceName)` (AbstractStoreMetadata.java lines 180-186)
    ///
    /// # Arguments
    ///
    /// * `instance_name` - The instance URL to track (e.g., "http://host1:8080")
    ///
    /// # Returns
    ///
    /// A `RequestTracker` that the caller must complete with the HTTP status code.
    pub fn track_health_based_on_request_to_instance(
        &self,
        instance_name: &str,
    ) -> crate::meta::instance_health_monitor::RequestTracker {
        self.instance_health_monitor
            .track_health_based_on_request_to_instance(instance_name)
    }

    /// Get replicas list for a specific version and partition
    ///
    /// Note: This is different from `get_replica()` which selects a single replica.
    /// This method returns all replicas for diagnostics/routing purposes.
    ///
    /// **Java method**: `public List<String> getReplicas(int version, int partitionId)`
    /// (RequestBasedMetadata.java lines 243-246)
    pub fn get_replicas(&self, version: i32, partition_id: i32) -> Vec<String> {
        let key = Self::get_version_partition_map_key(version, partition_id);
        self.ready_to_serve_instances_map
            .get(&key)
            .map(|entry| entry.value().clone())
            .unwrap_or_default()
    }

    /// Start metadata fetching and periodic refresh
    ///
    /// **Java method**: `public void start()`
    /// (RequestBasedMetadata.java lines 266-289)
    ///
    /// This combines:
    /// 1. Service discovery (discoverD2Service)
    /// 2. Initial metadata fetch (refresh)
    /// 3. Waiting for ready state (isReadyLatch.await)
    pub async fn start(&self) -> VeniceResult<()> {
        self.check_not_closed()?;
        // Java starts the heartbeat when the monitor is created; here it runs from start() to
        // close(), so a client created outside a Tokio runtime still gets one.
        self.instance_health_monitor.start_heartbeat();

        // 1. Discover the server D2 service
        // Java: discoverD2Service() (line 268)
        self.discover_d2_service().await?;

        // 2. Start the periodic refresh, held until the initial refresh below has finished. Java's
        // refresh() schedules the next one whatever happened (RequestBasedMetadata.java lines
        // 870-876), so the loop also runs when start() is dropped before the initial refresh
        // finishes, for example by a timeout around it. It keeps retrying a failed initial
        // refresh until the metadata is ready. A second start() reuses the loop the first one
        // started.
        let (initial_refresh_done, initial_refresh) = tokio::sync::oneshot::channel::<()>();
        let started_loop = self.start_refresh_loop_after(Some(initial_refresh)).await;

        // 3. Initial metadata fetch
        // Java: refresh() (line 272). A configuration error ends start() instead of waiting for
        // metadata that will not come, as Java's start() throws a ConfigurationException when
        // the servers refuse the store's metadata (HTTP 403).
        match self.refresh_catching_panics().await {
            Err(e @ VeniceError::ConfigError(_)) => {
                if started_loop {
                    self.stop_refresh_loop().await;
                }
                return Err(e);
            }
            Err(e) => self.log_refresh_failure(&e),
            Ok(()) => {}
        }
        drop(initial_refresh_done);

        // 4. Wait for ready
        // Java: isReadyLatch.await() (line 281)
        self.wait_until_ready().await;
        if !self.is_ready() {
            // `close()` ended the wait: no refresh loop will make the metadata ready.
            return self.check_not_closed();
        }

        Ok(())
    }

    /// The cluster discovery transport, until `close()` drops it.
    fn cluster_discovery_client(&self) -> VeniceResult<Arc<dyn TransportClient>> {
        self.cluster_discovery_client
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| self.closed_error())
    }

    fn closed_error(&self) -> VeniceError {
        VeniceError::ClientException(format!(
            "The client for store {} has been closed",
            self.store_name
        ))
    }

    /// Fails once `close()` has been called.
    fn check_not_closed(&self) -> VeniceResult<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(self.closed_error());
        }
        Ok(())
    }

    /// Close and cleanup resources
    ///
    /// **Java method**: `public void close() throws IOException`
    /// (RequestBasedMetadata.java lines 899-927)
    pub async fn close(&self) {
        // Set before stopping the loop: `start_refresh_loop` checks it under the same lock that
        // `stop_refresh_loop` takes, so a concurrent `start()` either sees it and starts no loop
        // or starts one that is then stopped here.
        self.closed.store(true, Ordering::Release);
        // Release a `start()` that is waiting for readiness.
        self.ready_notify.notify_waiters();

        // Stop scheduler
        self.stop_refresh_loop().await;
        // Java: AbstractStoreMetadata.close() closes the monitor it owns.
        self.instance_health_monitor.stop_heartbeat();
        // Java shuts its warmup executor down (RequestBasedMetadata.java line 911). The two
        // transports go too: with ZooKeeper discovery, each keeps a watch task running until it
        // is dropped.
        for entry in self.warmup_futures.iter() {
            entry.value().handle.abort();
        }
        self.warmup_futures.clear();
        *self
            .cluster_discovery_client
            .write()
            .unwrap_or_else(|e| e.into_inner()) = None;
        self.metadata_transport.store(None);

        // Clear caches. Java closes its compressor factory (RequestBasedMetadata.java line 924).
        self.remove_compressors(|_| true);
        self.ready_to_serve_instances_map.clear();
        self.version_partitioner_map.clear();
        self.version_partition_count_map.clear();
        self.version_zstd_dictionary_map.clear();
        self.version_compression_strategy_map.clear();
        self.version_storage_mode_map.clear();
    }

    /// Get compressor for a given version and compression strategy
    ///
    /// **Java method**: `protected Compressor getCompressor(
    ///     CompressionStrategy compressionStrategy, int version,
    ///     CompressorFactory compressorFactory,
    ///     Map<Integer, ByteBuffer> versionZstdDictionaryMap)`
    /// (AbstractStoreMetadata.java lines 207-232)
    ///
    /// Also: `public VeniceCompressor getCompressor(CompressionStrategy compressionStrategy, int version)`
    /// (RequestBasedMetadata.java lines 1098-1100)
    ///
    /// This method handles different compression strategies:
    /// - NO_OP: No compression
    /// - GZIP: Standard gzip compression
    /// - ZSTD: not supported, returns an error
    /// - ZSTD_WITH_DICT: Zstandard with dictionary (fetches from versionZstdDictionaryMap)
    ///
    /// # Arguments
    /// * `compression_strategy` - The compression strategy to use
    /// * `version` - Store version (needed for ZSTD_WITH_DICT)
    ///
    /// # Returns
    /// Compressor instance, or an error if the strategy is unsupported or the
    /// ZSTD dictionary for the requested version is not yet available.
    pub fn get_compressor(
        &self,
        strategy: CompressionStrategy,
        version: i32,
    ) -> VeniceResult<Arc<dyn VeniceCompressor>> {
        // **Java**: AbstractStoreMetadata.getCompressor(strategy, version, compressorFactory, versionZstdDictionaryMap)
        // (AbstractStoreMetadata.java lines 207-232)
        match strategy {
            CompressionStrategy::ZstdWithDict => {
                let resource_name = self.compressor_resource_name(version);

                // Dictionary must already be present (fetched during metadata refresh).
                // **Java**: versionZstdDictionaryMap.get(version) (line 216)
                let dict = self
                    .version_zstd_dictionary_map
                    .get(&version)
                    .ok_or_else(|| {
                        VeniceError::ClientException(format!(
                            "No dictionary available for decompressing zstd payload \
                             for store {} version {}",
                            self.store_name, version
                        ))
                    })?;

                // create_version_specific_compressor_if_not_exist uses DashMap::entry()
                // internally, so it atomically returns the cached compressor or creates
                // a new one — no separate get-then-create needed.
                // **Java**: compressorFactory.createVersionSpecificCompressorIfNotExist(...) (line 224-228)
                self.compressor_factory
                    .create_version_specific_compressor_if_not_exist(
                        strategy,
                        &resource_name,
                        dict.value(),
                    )
            }
            // **Java**: compressorFactory.getCompressor(compressionStrategy) (line 230)
            _ => self.compressor_factory.get_compressor(strategy),
        }
    }

    /// Get key schema
    ///
    /// **Java method**: `public Schema getKeySchema()`
    /// (RequestBasedMetadata.java lines 1114-1116)
    ///
    /// Lock-free: loads the current snapshot via atomic Arc swap.
    pub fn get_key_schema(&self) -> Option<Arc<Schema>> {
        self.schemas.load().key_schema_arc()
    }

    /// Get value schema for a specific ID
    ///
    /// **Java method**: `public Schema getValueSchema(int id)`
    /// (RequestBasedMetadata.java lines 1119-1121)
    ///
    /// Lock-free: loads the current snapshot via atomic Arc swap.
    pub fn get_value_schema(&self, id: i32) -> Option<Arc<Schema>> {
        self.schemas.load().value_schema_arc(id)
    }

    /// Get value schema string for a specific ID.
    ///
    /// Lock-free: loads the current snapshot via atomic Arc swap.
    pub fn get_value_schema_str(&self, id: i32) -> Option<Arc<String>> {
        self.schemas.load().value_schema_str_arc(id)
    }

    /// The id of a value schema. Schemas that differ only in defaults or docs share a canonical
    /// form, so this follows Java's rule for choosing among them: an exact match first, and the
    /// largest id.
    ///
    /// **Java method**: `public int getValueSchemaId(Schema schema)`
    /// (RequestBasedMetadata.java lines 1124-1127)
    ///
    /// Lock-free: loads the current snapshot via atomic Arc swap.
    pub fn get_value_schema_id(&self, schema: &Schema) -> Option<i32> {
        self.schemas.load().get_schema_id(schema)
    }

    /// Get latest value schema
    ///
    /// **Java method**: `public Schema getLatestValueSchema()`
    /// (RequestBasedMetadata.java lines 1130-1132)
    pub fn get_latest_value_schema(&self) -> Option<Arc<Schema>> {
        let latest_id = self.get_latest_value_schema_id();
        self.get_value_schema(latest_id)
    }

    /// Get latest value schema ID.
    ///
    /// Returns `latestSuperSetValueSchemaId` if set, otherwise falls back to
    /// the max value schema ID from the schemas map. Returns -1 only if no
    /// value schemas have been loaded.
    ///
    /// **Java method**: `public Integer getLatestValueSchemaId()`
    /// (RequestBasedMetadata.java lines 1130-1136)
    ///
    /// Lock-free: atomic load, plus (fallback only) a snapshot load.
    pub fn get_latest_value_schema_id(&self) -> i32 {
        let latest = self
            .latest_super_set_value_schema_id
            .load(Ordering::Acquire);
        if latest != -1 {
            return latest;
        }
        // Fallback: some stores don't set latestSuperSetValueSchemaId.
        // Use the max schema ID from the value schemas map.
        self.schemas.load().get_max_value_schema_id()
    }

    /// Get update schema (not supported)
    ///
    /// **Java method**: `public Schema getUpdateSchema(int valueSchemaId)`
    /// (RequestBasedMetadata.java lines 1144-1147)
    /// Throws VeniceUnsupportedOperationException in Java
    pub fn get_update_schema(&self, _value_schema_id: i32) -> VeniceResult<Schema> {
        Err(VeniceError::ClientException(
            "getUpdateSchema is not supported".to_string(),
        ))
    }

    /// Get latest update schema (not supported)
    ///
    /// **Java method**: `public DerivedSchemaEntry getLatestUpdateSchema()`
    /// (RequestBasedMetadata.java lines 1150-1153)
    /// Throws VeniceUnsupportedOperationException in Java
    pub fn get_latest_update_schema(&self) -> VeniceResult<()> {
        Err(VeniceError::ClientException(
            "getLatestUpdateSchema is not supported".to_string(),
        ))
    }

    /// Check if metadata is ready
    ///
    /// **Java method**: `public boolean isReady()`
    /// (RequestBasedMetadata.java lines 1156-1158)
    pub fn is_ready(&self) -> bool {
        self.is_ready.load(Ordering::Acquire)
    }

    /// Get batch get limit for the current version
    ///
    /// **Java method**: `protected int getBatchGetLimit()`
    /// (AbstractStoreMetadata.java lines 194-196)
    ///
    /// Also: `public int getBatchGetLimit()`
    /// (RequestBasedMetadata.java lines 1161-1163)
    ///
    /// Returns the maximum number of keys allowed in a batch get request.
    ///
    /// # Returns
    /// Batch get limit from server, or DEFAULT_BATCH_GET_LIMIT (500) if not set
    pub fn get_batch_get_limit(&self) -> i32 {
        let limit = self.batch_get_limit.load(Ordering::Acquire);
        if limit == 0 {
            DEFAULT_BATCH_GET_LIMIT
        } else {
            limit
        }
    }

    /// Return the multi-get request schema, or `None` if `update_cache()` hasn't run yet.
    pub fn get_multi_get_request_schema(&self) -> Option<Arc<Schema>> {
        self.multi_get_request_schema.get().cloned()
    }

    /// Return the multi-get response schema, or `None` if `update_cache()` hasn't run yet.
    pub fn get_multi_get_response_schema(&self) -> Option<Arc<Schema>> {
        self.multi_get_response_schema.get().cloned()
    }

    /// Return the compression strategy recorded for `version`, or `None` if
    /// `update_cache()` has not yet processed that version.
    pub fn get_compression_strategy(&self, version: i32) -> Option<CompressionStrategy> {
        self.version_compression_strategy_map
            .get(&version)
            .map(|r| *r)
    }

    /// Return `true` if a ZstdWithDict dictionary has been fetched and cached
    /// for `version` by `fetch_compression_dictionary`.
    pub fn has_compression_dictionary(&self, version: i32) -> bool {
        self.version_zstd_dictionary_map.contains_key(&version)
    }

    /// Return the raw dictionary bytes stored in `version_zstd_dictionary_map`
    /// for `version`, or `None` if no dictionary has been fetched yet.
    pub fn get_compression_dictionary(&self, version: i32) -> Option<Vec<u8>> {
        self.version_zstd_dictionary_map
            .get(&version)
            .map(|r| r.clone())
    }

    /// Return the version-specific compressor that has been created and cached
    /// in `compressor_factory` for `version`, or `None` if it has not been
    /// created yet.
    ///
    /// The compressor is cached the first time [`Self::get_compressor`] is
    /// called for a `ZstdWithDict` version (which happens inside
    /// `decompress_record` on the first successful `get()` for that version).
    pub fn get_version_specific_compressor(
        &self,
        version: i32,
    ) -> Option<Arc<dyn VeniceCompressor>> {
        self.compressor_factory
            .get_version_specific_compressor(&self.compressor_resource_name(version))
    }

    /// The name a version's compressor is cached under in `compressor_factory`.
    fn compressor_resource_name(&self, version: i32) -> String {
        format!("{}_v{}", self.store_name, version)
    }

    /// Free the cached compressors of the versions `retired` accepts. Each ZSTD compressor holds
    /// a level-22 dictionary.
    fn remove_compressors(&self, retired: impl Fn(i32) -> bool) {
        let versions: std::collections::HashSet<i32> = self
            .version_compression_strategy_map
            .iter()
            .map(|entry| *entry.key())
            .chain(
                self.version_zstd_dictionary_map
                    .iter()
                    .map(|entry| *entry.key()),
            )
            .filter(|&version| retired(version))
            .collect();
        for version in versions {
            self.compressor_factory
                .remove_version_specific_compressor(&self.compressor_resource_name(version));
        }
    }

    /// Wait for metadata to become ready
    ///
    /// This is a convenience method that waits asynchronously until the initial
    /// metadata fetch completes. Equivalent to Java's `isReadyLatch.await()`.
    ///
    /// **Java equivalent**: `isReadyLatch.await()` (RequestBasedMetadata.java line 281)
    ///
    /// Also returns, without the metadata being ready, once the metadata is closed.
    pub async fn wait_until_ready(&self) {
        loop {
            // Register before checking: `notify_waiters` stores no permit, so a waiter that
            // registered only after a refresh set readiness and notified would wait forever. A
            // `Notified` receives `notify_waiters` wakeups from the moment it is created.
            let notified = self.ready_notify.notified();
            if self.is_ready() || self.closed.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    // ========== Private/Package Methods ==========

    /// Discover D2 service
    ///
    /// **Java method**: `void discoverD2Service()`
    /// (RequestBasedMetadata.java lines 304-327)
    ///
    /// Asks the Venice discovery service where the store lives:
    /// `GET /discover_cluster/{store_name}` on the cluster discovery service's transport.
    ///
    /// # Discovery Flow
    ///
    /// 1. Find the server service and the Venice cluster that serve the store
    /// 2. Point metadata and dictionary fetches at that service, creating a transport through
    ///    the `ServiceTransportFactory` when there is none for it yet
    /// 3. Publish the cluster, which keys request metrics and the retry policy
    /// 4. Log discovery result
    ///
    /// A refresh that fails runs discovery again, so a store that moved is followed.
    ///
    /// # Error Handling
    ///
    /// - Returns `NoStoreException` if the routers answer that the store does not exist
    /// - Returns `ServiceDiscovery` if every discovery attempt fails or the response can't be parsed
    /// - Returns `ServiceDiscovery` if the server service is missing or empty
    ///
    /// # Java Differences
    ///
    /// - Java throws `ServiceDiscoveryException` on error
    /// - Java uses SLF4J logger for INFO/ERROR level logging
    /// - Rust uses the `log` facade for logging (via the `log` crate)
    async fn discover_d2_service(&self) -> VeniceResult<()> {
        // Use D2ServiceDiscovery to find the server D2 service
        // **Java**: D2ServiceDiscoveryResponse discoveryResponse = d2ServiceDiscovery.find(d2TransportClient,
        // storeName, true); (RequestBasedMetadata.java line 313)
        let discovery = D2ServiceDiscovery::new();
        let discovery_response = discovery
            .find(self.cluster_discovery_client()?, &self.store_name)
            .await?;

        // Extract and validate server D2 service name
        // **Java**: String serverD2ServiceName = discoveryResponse.getServerD2Service();
        // (RequestBasedMetadata.java line 314)
        let server_d2_service_name =
            discovery_response.get_server_d2_service().ok_or_else(|| {
                VeniceError::ServiceDiscovery(format!(
                    "D2 service discovery response missing 'serverD2Service' field for store '{}'. \
                 Discovery service '{}' may be misconfigured.",
                    self.store_name, self.config.cluster_discovery_d2_service
                ))
            })?;

        if server_d2_service_name.is_empty() {
            return Err(VeniceError::ServiceDiscovery(format!(
                "D2 service discovery returned empty serverD2Service for store '{}'. \
                 Discovery service '{}' may be misconfigured.",
                self.store_name, self.config.cluster_discovery_d2_service
            )));
        }

        // The Venice cluster keys request metrics and the retry policy. A response without one
        // falls back to the server service, so the metrics still name where the store lives.
        // **Java**: serverClusterName.set(discoveryResponse.getCluster())
        let cluster = discovery_response
            .get_cluster()
            .ok()
            .filter(|cluster| !cluster.is_empty())
            .unwrap_or_else(|| server_d2_service_name.to_string());

        // Point metadata and dictionary fetches at the discovered server service, replacing the
        // transport when the store has moved. A transport a test injected stays.
        // **Java**: d2TransportClient.setServiceName(serverD2ServiceName)
        let current = self.metadata_transport.load_full();
        let previous_service = current.as_ref().and_then(|t| t.service.clone());
        let keep = current.as_ref().is_some_and(|t| {
            t.service
                .as_deref()
                .is_none_or(|s| s == server_d2_service_name)
        });
        if !keep {
            let factory = self
                .config
                .service_transport_factory
                .clone()
                .ok_or_else(|| {
                    VeniceError::ConfigError(
                    "service_transport_factory is required to create the transport for metadata \
                     fetches"
                        .to_string(),
                )
                })?;
            let http_client = Arc::clone(&self.config.http_client) as Arc<dyn TransportClient>;
            // A configuration error (e.g. a factory missing its settings) surfaces as is; any
            // other failure to build the transport is reported as a client exception.
            let client = factory
                .create(server_d2_service_name, http_client)
                .await
                .map_err(|e| match e {
                    VeniceError::ConfigError(_) => e,
                    other => VeniceError::ClientException(other.to_string()),
                })?;
            self.metadata_transport
                .store(Some(Arc::new(MetadataTransport {
                    service: Some(server_d2_service_name.to_string()),
                    client,
                })));
        }

        // Atomic publish: readers (`get_cluster_name`, `route_request`,
        // `route_batch_request`) see a consistent snapshot with zero
        // synchronization.
        let old_cluster = self.server_cluster_name.swap(Arc::new(cluster.clone()));
        match previous_service.as_deref() {
            None => info!(
                "[D2 Discovery] Discovered server service '{}' in cluster '{}' for store '{}'",
                server_d2_service_name, cluster, self.store_name
            ),
            Some(previous) if previous != server_d2_service_name || *old_cluster != cluster => {
                warn!(
                    "[D2 Discovery] Store '{}' moved from service '{}' in cluster '{}' to service '{}' \
                     in cluster '{}'",
                    self.store_name, previous, old_cluster, server_d2_service_name, cluster
                )
            }
            Some(_) => info!(
                "[D2 Discovery] Confirmed server service '{}' in cluster '{}' for store '{}'",
                server_d2_service_name, cluster, self.store_name
            ),
        }

        Ok(())
    }

    /// Warmup connections to instances
    ///
    /// **Java method**: `private void warmupConnectionToInstances(int currentFetchedVersion, int partitionCount)`
    /// (RequestBasedMetadata.java lines 341-461)
    async fn warmup_connection_to_instances(
        &self,
        version: i32,
        partition_count: i32,
    ) -> VeniceResult<()> {
        // Reuse the HTTP client from config (shared with InstanceHealthMonitor)
        // instead of creating a separate one. Java: r2TransportClient.get(url).get()
        // (RequestBasedMetadata.java line 415)
        let transport_client: Arc<dyn TransportClient> =
            Arc::clone(&self.config.http_client) as Arc<dyn TransportClient>;

        crate::meta::connection_warmup::warmup_connection_to_instances(
            &self.store_name,
            version,
            partition_count,
            &self.warmup_futures,
            &transport_client,
            effective_warmup_timeout(self.config.metadata_conn_warmup_timeout),
            &|v, p| self.get_replicas(v, p),
        )
        .await
    }

    /// Update local cache with fetched metadata
    ///
    /// **Java method**: `synchronized void updateCache(boolean onDemandRefresh)`
    /// (RequestBasedMetadata.java lines 498-730)
    ///
    /// This is the core metadata update logic. It:
    /// 1. Fetches metadata from server
    /// 2. Updates all caches (partitioners, routing, schemas, helix info)
    /// 3. Fetches compression dictionaries if needed
    /// 4. Warms up connections
    /// 5. Evicts inactive versions
    /// 6. Switches current version if appropriate
    ///
    /// Returns the changes to tell the listeners about. The caller tells them once readiness is
    /// set and this method has released its lock, so a listener can read the new state, as
    /// Java's `refresh()` runs the callbacks `updateCache` returns.
    pub(crate) async fn update_cache(&self, on_demand_refresh: bool) -> VeniceResult<StoreChanges> {
        // Synchronized update - only one update at a time
        let _lock = self.update_cache_mutex.lock().await;
        // Java: long currentTimeMs = System.currentTimeMillis(); (line 500). The staleness gauge
        // counts from when the refresh began, so a refresh's own time is part of it.
        let refresh_started = tokio::time::Instant::now();

        // 1. Fetch metadata from server
        // Java: fetchMetadata().get() (line 504)
        let transport_response = match self.fetch_metadata().await {
            Ok(resp) => resp,
            Err(e) => {
                if !on_demand_refresh {
                    // Retry with service rediscovery on failure.
                    // Java: lines 707-720
                    //
                    // Drop the mutex guard BEFORE the recursive call.  Holding it
                    // across the recursive `update_cache(true)` would cause a
                    // self-deadlock because `tokio::sync::Mutex` is not re-entrant.
                    drop(_lock);
                    self.discover_d2_service().await?;
                    return Box::pin(self.update_cache(true)).await;
                } else {
                    // **Java**: clusterStats.recordVersionUpdateFailure(); (line 723)
                    self.cluster_metrics.record_version_update_failure();
                    return Err(e);
                }
            }
        };

        // 1b. Deserialize metadata response
        // Java: lines 504-511
        // - Get schema ID from transport response
        // - Deserialize body (Use the Avro schema to deserialization)
        let response = self
            .deserialize_metadata_response(&transport_response)
            .await?;
        // Java: the policy is parsed against the cluster that answered, and published only once
        // the whole refresh has succeeded.
        let policy_cluster = (**self.server_cluster_name.load()).clone();
        let candidate_retry_policy = self.parse_retry_policy(
            &response.multi_key_long_tail_retry_thresholds_in_ms,
            policy_cluster,
        );

        // 2. Extract version metadata
        let version_properties = response.version_properties.ok_or_else(|| {
            VeniceError::InvalidMetadataResponse("Missing versionMetadata".to_string())
        })?;

        let fetched_current_version = version_properties.current_version;
        let partition_count = version_properties.partition_count;

        // A version with no partitions can't be routed, and a compression strategy this client
        // does not know would fail every read of the version. Java fails the refresh on the latter
        // (`CompressionStrategy.valueOf`, RequestBasedMetadata.java lines 528-529). Both are
        // checked before anything is recorded, so the client stays on the metadata it has.
        if partition_count <= 0 {
            return Err(VeniceError::InvalidMetadataResponse(format!(
                "version {fetched_current_version} has partition count {partition_count}"
            )));
        }
        let compression_strategy = CompressionStrategy::from_i32(
            version_properties.compression_strategy,
        )
        .ok_or_else(|| {
            VeniceError::InvalidMetadataResponse(format!(
                "version {fetched_current_version} uses compression strategy {}, which this \
                 client does not know",
                version_properties.compression_strategy
            ))
        })?;

        // 3. Update batch get limit
        // Java: batchGetLimit.set(metadataResponse.getBatchGetLimit()) (line 516)
        self.batch_get_limit
            .store(response.batch_get_limit, Ordering::Release);
        // Java: externalStorageReadModeRaw = metadataResponse.getExternalStorageReadMode()
        self.external_storage_read_mode
            .store(response.external_storage_read_mode, Ordering::Release);

        // 4. Record the compression strategy for this version. A ZstdWithDict dictionary is
        // fetched below, from the replicas this response names.
        self.version_compression_strategy_map
            .insert(fetched_current_version, compression_strategy);
        // Java: versionStorageModeMap.put(fetchedCurrentVersion, decodeStorageMode(...))
        self.version_storage_mode_map.insert(
            fetched_current_version,
            self.decode_storage_mode(version_properties.storage_mode),
        );

        // 5. Update partition count map
        // Java: versionPartitionCountMap.put(fetchedCurrentVersion, partitionCount) (line 527)
        self.version_partition_count_map
            .insert(fetched_current_version, partition_count);

        // 5a. Update partitioner map
        // Java: versionPartitionerMap.put(fetchedCurrentVersion, partitioner) (lines 520-526)
        // Create partitioner based on class name and params
        let partitioner = self.create_partitioner(
            &version_properties.partitioner_class,
            &version_properties.partitioner_params,
        )?;
        self.version_partitioner_map
            .insert(fetched_current_version, partitioner);

        // 6. Update readyToServeInstancesMap
        // Java: lines 532-558. A partition with no ready-to-serve replica loses its entry: the
        // eviction below is by version, so an entry left here would keep routing requests to
        // replicas that stopped serving the partition for as long as the version stays active.
        let routing_info = response.routing_info.as_ref();
        if let Some(routing_info) = routing_info {
            let route_count: usize = routing_info.values().map(Vec::len).sum();
            let sample_routes: Vec<&str> = routing_info
                .values()
                .flat_map(|replicas| replicas.iter().map(String::as_str))
                .take(5)
                .collect();
            debug!(
                "[Metadata] Store '{}' version {} has {} partitions, {} route entries; sample routes: {:?}",
                self.store_name,
                fetched_current_version,
                partition_count,
                route_count,
                sample_routes
            );
        }
        for partition_id in 0..partition_count {
            let key = Self::get_version_partition_map_key(fetched_current_version, partition_id);
            match routing_info.and_then(|routes| routes.get(&partition_id.to_string())) {
                Some(replicas) if !replicas.is_empty() => {
                    self.ready_to_serve_instances_map
                        .insert(key, replicas.clone());
                }
                _ => {
                    self.ready_to_serve_instances_map.remove(&key);
                }
            }
        }

        // 7. Update schemas
        // Java: lines 570-583. The snapshot is built from this response alone, so a schema the
        // servers stop advertising leaves it, and it is published only once every advertised
        // schema has parsed; a schema that does not parse fails the refresh and keeps the
        // previous snapshot, as Java's SchemaEntry constructor throws.
        //
        // An entry whose definition did not change is reused, so its `Arc<Schema>`, and the
        // address of the `Schema` it hands out, survive the refresh. Transcoders downstream key
        // their decode-plan caches on that address, so reallocating an identical schema frees
        // the old one and lets a later schema inherit its address along with its cached plan.
        // Writes to `schemas` are serialized by `update_cache_mutex`, and readers never block
        // on this refresh.
        let previous = self.schemas.load();
        let mut schemas = SchemaData::new(self.store_name.clone());

        // Venice stores have exactly one key schema, so this map has exactly one entry.
        if let Some(key_schema_map) = response.key_schema.as_ref()
            && let Some((id_str, schema_str)) = key_schema_map.iter().last()
        {
            let id = Self::parse_schema_id("key", id_str)?;
            let entry = match previous.key_schema.as_ref() {
                Some(entry) if entry.get_id() == id && entry.get_schema_str() == schema_str => {
                    entry.clone()
                }
                _ => Self::parse_schema_entry("key", id, schema_str)?,
            };
            schemas.set_key_schema(entry);
        }
        if let Some(value_schemas_map) = response.value_schemas.as_ref() {
            for (id_str, schema_str) in value_schemas_map {
                let id = Self::parse_schema_id("value", id_str)?;
                let entry = match previous.value_schemas.get(&id) {
                    Some(entry) if entry.get_schema_str() == schema_str => entry.clone(),
                    _ => Self::parse_schema_entry("value", id, schema_str)?,
                };
                schemas.add_value_schema(entry);
            }
        }
        drop(previous);
        let max_value_schema_id = schemas.max_value_schema_id;
        // Atomic publish: readers on other tasks now see the new snapshot.
        self.schemas.store(Arc::new(schemas));

        // 7a. Initialize multi-get request/response schemas (once).
        // Parsed on first update_cache call, reused for every batch-get thereafter.
        if self.multi_get_request_schema.get().is_none() {
            let schema = Arc::new(load_multi_get_request_schema()?);
            let _ = self.multi_get_request_schema.set(schema);
        }
        if self.multi_get_response_schema.get().is_none() {
            let schema = Arc::new(load_multi_get_response_schema()?);
            let _ = self.multi_get_response_schema.set(schema);
        }

        // Compute protocol schemas (ComputeRouterRequestKeyV1,
        // ComputeResponseRecordV1, StreamingFooterRecordV1) are embedded in
        // the crate and parsed once per process (`compute_protocol_schemas()`)
        // — no per-store cache needed here.

        // 8. Update helix group info
        // Java: lines 585-590
        if let Some(helix_info) = response.helix_group_info {
            // Java: routingStrategy.updateHelixGroupInfo(helixGroupInfo) (implied in AbstractStoreMetadata)
            self.routing_strategy.update_helix_group_info(helix_info);
        }

        // 9. Update latest superset value schema ID
        // Java: latestSuperSetValueSchemaId.set(...) (line 592)
        self.latest_super_set_value_schema_id
            .store(response.latest_super_set_value_schema_id, Ordering::Release);

        // 9a. Fetch the compression dictionary if the strategy is ZstdWithDict and it is not yet
        // cached. A server answers from the versions it hosts, so the request goes to the
        // replicas of this version that the response names.
        // Java: fetchCompressionDictionary(fetchedCurrentVersion, collectReplicas(routingInfo)),
        // awaited for ZSTD_DICT_FETCH_TIMEOUT_IN_SECONDS before the warmup
        if compression_strategy == CompressionStrategy::ZstdWithDict
            && !self
                .version_zstd_dictionary_map
                .contains_key(&fetched_current_version)
        {
            let replicas = Self::collect_replicas(response.routing_info.as_ref());
            self.fetch_compression_dictionary_with_timeout(fetched_current_version, replicas)
                .await?;
        }

        // 10. Warmup connections if enabled
        // Java: `RequestBasedMetadata.java` lines 622-625
        if self.config.is_metadata_conn_warmup_enabled {
            let _ = self
                .warmup_connection_to_instances(fetched_current_version, partition_count)
                .await;
        }

        // 11. Evict inactive versions
        // Java: `RequestBasedMetadata.java` lines 627-637
        let active_versions: std::collections::HashSet<i32> =
            response.versions.into_iter().collect();
        // Java evicts versionCompressionStrategyMap too (line 634). It keeps retired versions'
        // compressors until close(); they are freed here, with the dictionaries they were built
        // from.
        self.remove_compressors(|version| !active_versions.contains(&version));
        self.version_compression_strategy_map
            .retain(|&version, _| active_versions.contains(&version));
        self.ready_to_serve_instances_map
            .retain(|key, _| active_versions.contains(&Self::get_version_from_key(key)));
        self.version_partitioner_map
            .retain(|&version, _| active_versions.contains(&version));
        self.version_partition_count_map
            .retain(|&version, _| active_versions.contains(&version));
        self.version_zstd_dictionary_map
            .retain(|&version, _| active_versions.contains(&version));
        self.version_storage_mode_map
            .retain(|&version, _| active_versions.contains(&version));

        // Reconcile instance-health tracking with the live serving set (all active versions'
        // replicas) so departed hosts stop being tracked and heartbeated.
        // **Java**: `getInstanceHealthMonitor().updateLiveInstanceSet(liveInstances)`
        // (RequestBasedMetadata.java)
        let live_instances: std::collections::HashSet<String> = self
            .ready_to_serve_instances_map
            .iter()
            .flat_map(|entry| entry.value().clone())
            .collect();
        self.instance_health_monitor
            .update_live_instance_set(live_instances);

        let mut changes = StoreChanges::default();

        // 12. Check whether to switch to fetched version
        // Java: whetherToSwitchToFetchedCurrentVersion(...) (lines 649-655)
        let routing_info_map: HashMap<i32, Vec<String>> = response
            .routing_info
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(k, v)| k.parse::<i32>().ok().map(|id| (id, v)))
            .collect();

        if Self::whether_to_switch_to_fetched_current_version(
            &self.store_name,
            &active_versions,
            self.current_version.load(Ordering::Acquire),
            fetched_current_version,
            partition_count,
            &routing_info_map,
        ) {
            let previous_version = self
                .current_version
                .swap(fetched_current_version, Ordering::AcqRel);
            // **Java**: clusterStats.updateCurrentVersion(fetchedCurrentVersion); (line 665)
            self.cluster_metrics
                .record_current_version(fetched_current_version);
            // Reset retry counter on successful switch
            self.version_switch_retry_count.store(0, Ordering::Release);
            // Java: pendingCallbacks.add(buildVersionSwitchCallback(previousVersion, ...))
            changes.version_switch = Some((previous_version, fetched_current_version));
        } else if self.current_version.load(Ordering::Acquire) != fetched_current_version {
            // Version not switched - increment retry counter and log
            let retries = self
                .version_switch_retry_count
                .fetch_add(1, Ordering::AcqRel)
                + 1;
            if retries > 5 {
                warn!(
                    "Current version for store: {} not updated to fetched version: {} after {} retries. \
                     Current version: {}. Partition resources may not be ready.",
                    self.store_name,
                    fetched_current_version,
                    retries,
                    self.current_version.load(Ordering::Acquire)
                );
            } else {
                info!(
                    "Current version for store: {} not updated to fetched version: {}. \
                     Current version: {}. Will retry in next metadata fetch.",
                    self.store_name,
                    fetched_current_version,
                    self.current_version.load(Ordering::Acquire)
                );
            }
        }

        // 13. Notify the metadata extension (if any) so it can refresh state
        // derived from the value schemas, e.g. when the max value schema ID changed.
        if let Some(extension) = &self.extension {
            extension.on_metadata_refreshed(max_value_schema_id).await;
        }

        // **Java**: clientStats.updateCacheTimestamp(currentTimeMs); (line 691)
        // Update after all metadata updates succeed.
        self.cluster_metrics.update_cache_timestamp(refresh_started);

        // Java queues the store-config callback last, so its listeners see the committed cache.
        let snapshot = self.build_store_config_snapshot();
        let previous_snapshot = self
            .last_store_config_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(snapshot);
        if previous_snapshot != Some(snapshot) {
            changes.store_config_change = Some((previous_snapshot, snapshot));
        }

        // **Java**: `retryPolicySnapshot = candidateRetryPolicy;`
        self.retry_policy.store(Arc::new(candidate_retry_policy));

        Ok(changes)
    }

    /// Parse the retry policy a refresh fetched from `cluster`.
    ///
    /// An empty value means the cluster advertises none. An invalid one is not trusted: the
    /// previous policy is kept only if it came from the same cluster, so a bad value cannot
    /// clear a good one and a policy never carries over to another cluster.
    ///
    /// **Java**: `RequestBasedMetadata.parseRetryPolicy(String, String)`
    fn parse_retry_policy(&self, ranges: &str, cluster: String) -> RetryPolicySnapshot {
        if ranges.is_empty() {
            return RetryPolicySnapshot {
                cluster,
                policy: None,
            };
        }
        match RangeBasedRetryThreshold::parse_server_policy(ranges) {
            Ok(policy) => RetryPolicySnapshot {
                cluster,
                policy: Some(Arc::new(policy)),
            },
            Err(e) => {
                self.warn_invalid_retry_policy(&cluster, &e);
                let previous = self.retry_policy.load();
                let policy = if previous.cluster == cluster {
                    previous.policy.clone()
                } else {
                    None
                };
                RetryPolicySnapshot { cluster, policy }
            }
        }
    }

    /// Warn about an invalid retry policy at most once a minute per cluster.
    ///
    /// **Java**: `RedundantExceptionFilter`, whose window is 60 seconds.
    fn warn_invalid_retry_policy(&self, cluster: &str, error: &VeniceError) {
        const INTERVAL: Duration = Duration::from_secs(60);
        let now = std::time::Instant::now();
        let mut warned = self
            .invalid_retry_policy_warned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if warned
            .as_ref()
            .is_some_and(|(c, at)| c == cluster && now.duration_since(*at) < INTERVAL)
        {
            return;
        }
        *warned = Some((cluster.to_string(), now));
        warn!(
            "Invalid multi-key retry policy for store {} in cluster {}; retaining only the last \
             valid policy from the same cluster: {}",
            self.store_name, cluster, error
        );
    }

    /// Make `spec` the policy the current cluster advertises, as a successful refresh would.
    #[cfg(test)]
    pub(crate) fn set_multi_key_retry_policy_for_test(&self, spec: &str) {
        let cluster = (**self.server_cluster_name.load()).clone();
        let snapshot = self.parse_retry_policy(spec, cluster);
        self.retry_policy.store(Arc::new(snapshot));
    }

    /// The batch-get and compute retry thresholds the current cluster advertises, if any.
    ///
    /// A policy fetched from another cluster is never returned: discovery can move the store
    /// before the first successful refresh against the new cluster.
    ///
    /// **Java**: `RequestBasedMetadata.getMultiKeyLongTailRetryThresholds()`
    pub(crate) fn multi_key_long_tail_retry_thresholds(
        &self,
    ) -> Option<Arc<RangeBasedRetryThreshold>> {
        let snapshot = self.retry_policy.load();
        if **self.server_cluster_name.load() == snapshot.cluster {
            snapshot.policy.clone()
        } else {
            None
        }
    }

    /// Determine whether to switch to the fetched current version
    ///
    /// **Java method**: `public static boolean whetherToSwitchToFetchedCurrentVersion(...)`
    /// (RequestBasedMetadata.java lines 753-792)
    pub fn whether_to_switch_to_fetched_current_version(
        _store_name: &str,
        active_versions: &std::collections::HashSet<i32>,
        current_version: i32,
        fetched_current_version: i32,
        partition_count: i32,
        routing_info: &HashMap<i32, Vec<String>>,
    ) -> bool {
        // Already same
        if fetched_current_version == current_version {
            return false;
        }

        let is_partition_ready = Self::is_partition_resources_ready(
            fetched_current_version,
            partition_count,
            routing_info,
        );
        let is_current_active = active_versions.contains(&current_version);

        // Switch if current is not active OR partition resources are ready
        !is_current_active || is_partition_ready
    }

    /// Check if partition resources are ready for a version
    ///
    /// **Java method**: `public static boolean isPartitionResourcesReady(...)`
    /// (RequestBasedMetadata.java lines 789-823)
    pub fn is_partition_resources_ready(
        _version: i32,
        partition_count: i32,
        routing_info: &HashMap<i32, Vec<String>>,
    ) -> bool {
        if partition_count <= 0 {
            return false;
        }
        if routing_info.is_empty() {
            return false;
        }
        if routing_info.len() != partition_count as usize {
            return false;
        }

        // Check all partitions have at least one replica
        for partition_id in 0..partition_count {
            if let Some(replicas) = routing_info.get(&partition_id) {
                if replicas.is_empty() {
                    return false;
                }
            } else {
                return false;
            }
        }

        true
    }

    /// Internal refresh implementation
    ///
    /// **Java method**: `private void refresh()`
    /// (RequestBasedMetadata.java lines 830-888)
    async fn refresh_internal(&self) -> VeniceResult<()> {
        let changes = self.update_cache(false).await?;
        if !self.is_ready() {
            self.is_ready.store(true, Ordering::Release);
            self.ready_notify.notify_waiters();
        }
        // Java: the deferred listener callbacks run once isReady is set.
        self.listeners.notify(&self.store_name, changes);
        Ok(())
    }

    /// `refresh_internal`, with a panic in it returned as a failed refresh. Java catches every
    /// exception a refresh throws, so the periodic refresh does not break on one
    /// (RequestBasedMetadata.java lines 867-868). A refresh runs application code: the
    /// partitioner, transport and extension factories, and the transport and its middleware.
    async fn refresh_catching_panics(&self) -> VeniceResult<()> {
        match CatchUnwind(Box::pin(self.refresh_internal())).await {
            Ok(result) => result,
            Err(panic) => {
                let message = panic
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                    .unwrap_or("a payload that is not a string");
                Err(VeniceError::ClientException(format!(
                    "the refresh panicked: {message}"
                )))
            }
        }
    }

    /// The store-level configuration the cache holds now.
    ///
    /// **Java method**: `private StoreConfigSnapshot buildStoreConfigSnapshot()`
    fn build_store_config_snapshot(&self) -> StoreConfigSnapshot {
        let raw_read_mode = self.external_storage_read_mode.load(Ordering::Acquire);
        let external_storage_read_mode = ExternalStorageReadMode::from_i32(raw_read_mode)
            .unwrap_or_else(|| {
                warn!(
                    "Unknown externalStorageReadMode value {raw_read_mode} from metadata response \
                     for store: {}; coercing to VENICE_ONLY. This client may be behind the \
                     server's ExternalStorageReadMode enum.",
                    self.store_name
                );
                ExternalStorageReadMode::VeniceOnly
            });
        // Java resolves the storage mode of the version being served, not the fetched one,
        // since the switch to a fetched version can wait for its partitions to be ready.
        let current_version_storage_mode = self
            .version_storage_mode_map
            .get(&self.current_version.load(Ordering::Acquire))
            .map(|mode| *mode)
            .unwrap_or_default();
        StoreConfigSnapshot {
            batch_get_limit: self.get_batch_get_limit(),
            external_storage_read_mode,
            current_version_storage_mode,
        }
    }

    /// The storage mode with wire value `raw`, [`StorageMode::Internal`] for a value this client
    /// does not know, so reads never treat an unknown mode as one that uses external storage.
    ///
    /// **Java method**: `private StorageMode decodeStorageMode(int raw)`
    fn decode_storage_mode(&self, raw: i32) -> StorageMode {
        StorageMode::from_i32(raw).unwrap_or_else(|| {
            warn!(
                "Unknown current-version storageMode value {raw} from metadata response for \
                 store: {}; coercing to INTERNAL. This client may be behind the server's \
                 StorageMode enum.",
                self.store_name
            );
            StorageMode::Internal
        })
    }

    /// Tell `listener` whenever a metadata refresh switches the store's current version.
    ///
    /// Register before `start()` to be told about the first refresh's switch, from version `-1`.
    /// A listener registered later is told only about later switches. Registering the same
    /// listener again does nothing. See [`StoreVersionSwitchListener`] for when and where
    /// listeners run.
    ///
    /// **Java method**: `public void registerVersionSwitchListener(StoreVersionSwitchListener listener)`
    pub fn register_version_switch_listener(&self, listener: Arc<dyn StoreVersionSwitchListener>) {
        self.listeners.register_version_switch(listener);
    }

    /// Tell `listener` whenever a metadata refresh observes a change in the store-level
    /// configuration, the [`StoreConfigSnapshot`].
    ///
    /// Register before `start()` to be told about the first refresh's snapshot, with no previous
    /// one. A listener registered later is told only about later changes. Registering the same
    /// listener again does nothing. See [`StoreConfigChangeListener`] for when and where
    /// listeners run.
    ///
    /// **Java method**: `public void registerStoreConfigChangeListener(StoreConfigChangeListener listener)`
    pub fn register_store_config_change_listener(
        &self,
        listener: Arc<dyn StoreConfigChangeListener>,
    ) {
        self.listeners.register_store_config_change(listener);
    }

    fn log_refresh_failure(&self, e: &VeniceError) {
        error!(
            "Metadata refresh for store {} failed: {}. Will retry in {} seconds",
            self.store_name,
            e,
            self.next_refresh_delay_secs()
        );
    }

    /// Seconds until the next refresh: the configured interval once ready, at least one second
    /// because `set_cluster_discovery_client` takes the config unvalidated, and the initial
    /// fetch interval before that.
    fn next_refresh_delay_secs(&self) -> u64 {
        if self.is_ready() {
            self.refresh_interval_secs.load(Ordering::Acquire).max(1)
        } else {
            INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS
        }
    }

    /// The id of a schema the metadata response advertises.
    fn parse_schema_id(kind: &str, id: &str) -> VeniceResult<i32> {
        id.parse().map_err(|_| {
            VeniceError::SchemaError(format!(
                "the metadata response advertises a {kind} schema with id '{id}', which is not a number"
            ))
        })
    }

    /// A schema the metadata response advertises, parsed.
    fn parse_schema_entry(kind: &str, id: i32, definition: &str) -> VeniceResult<SchemaEntry> {
        let schema = Schema::parse_str(definition).map_err(|e| {
            VeniceError::SchemaError(format!(
                "the metadata response advertises {kind} schema {id}, which does not parse: {e}"
            ))
        })?;
        Ok(SchemaEntry::new(id, definition.to_string(), schema))
    }

    /// Get the transport client for metadata/dictionary fetches.
    ///
    /// Returns the transport that `discover_d2_service()` created (through the
    /// configured `ServiceTransportFactory`) for the discovered server service.
    fn get_metadata_client(&self) -> VeniceResult<Arc<dyn TransportClient>> {
        self.metadata_transport
            .load()
            .as_ref()
            .map(|transport| Arc::clone(&transport.client))
            .ok_or_else(|| {
                VeniceError::MetadataError(
                    "Cannot fetch metadata: D2 service discovery has not been completed yet"
                        .to_string(),
                )
            })
    }

    /// Fetch metadata from server
    ///
    /// **Java method**: `private CompletableFuture<TransportClientResponse> fetchMetadata()`
    /// (RequestBasedMetadata.java lines 929-944)
    async fn fetch_metadata(&self) -> VeniceResult<TransportClientResponse> {
        // Get the metadata transport client created during discover_d2_service()
        // **Java**: d2TransportClient.get("metadata/" + storeName)
        // (RequestBasedMetadata.java lines 923-939)
        let transport_client = self.get_metadata_client()?;

        let path = format!("/metadata/{}", self.store_name);

        // Java logs this at DEBUG (RequestBasedMetadata.java line 933): it runs on every refresh.
        debug!(
            "Fetching metadata for store {} path {}",
            self.store_name, path
        );

        transport_client
            .get(&path)
            .await
            .map_err(|e| match e {
                VeniceError::KeyNotFound => VeniceError::MetadataError(format!(
                    "Metadata not found for store '{}' at path '{}'",
                    self.store_name, path
                )),
                // Servers refuse metadata with a 403, usually for a store without storage-node
                // read quota, and also for a plaintext request on an SSL port or a static ACL
                // rejection. Java's `start()` reports it as a `ConfigurationException`, so it is
                // a configuration error here too, which `start()` returns instead of retrying.
                VeniceError::HttpStatus { status: 403, .. } => VeniceError::ConfigError(format!(
                    "servers refused metadata for store '{}' (HTTP 403 for '{}'), usually because \
                     the store does not have storage-node read quota enabled",
                    self.store_name, path
                )),
                // A transport's configuration error, such as https hosts for a client without
                // TLS, stays one, so start() returns it instead of retrying.
                e @ VeniceError::ConfigError(_) => e,
                other => VeniceError::MetadataError(format!(
                    "Failed to fetch metadata for store '{}' at path '{}': {}",
                    self.store_name, path, other
                )),
            })
            .inspect(|_| {
                debug!(
                    "Successfully fetched metadata for store {}",
                    self.store_name
                );
            })
    }

    /// Fetch the ZstdWithDict compression dictionary for `version` with a
    /// `ZSTD_DICT_FETCH_TIMEOUT_SECS` deadline.
    ///
    /// On success the bytes are stored in `version_zstd_dictionary_map` and
    /// can be retrieved with [`Self::get_compression_dictionary`].
    ///
    /// **Java equivalent**: `dictionaryFetchFuture.get(ZSTD_DICT_FETCH_TIMEOUT_IN_SECONDS, TimeUnit.SECONDS)`
    /// (RequestBasedMetadata.java lines 594-620)
    pub async fn fetch_compression_dictionary_with_timeout(
        &self,
        version: i32,
        replicas: Vec<String>,
    ) -> VeniceResult<()> {
        debug!(
            "Fetching compression dictionary for store {}, version {}",
            self.store_name, version
        );

        // Java: dictionaryFetchFuture.get(ZSTD_DICT_FETCH_TIMEOUT_IN_SECONDS, TimeUnit.SECONDS)
        // Propagate the error so start() fails fast on timeout; the refresh loop
        // logs and retries on the next cycle (mirrors Java's VeniceException throw).
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(ZSTD_DICT_FETCH_TIMEOUT_SECS),
            self.fetch_compression_dictionary(version, replicas),
        )
        .await;

        if let Err(e) = &result {
            warn!(
                "Dictionary fetch timed out after {}s for store {}, version {}. \
                Will be retried on next refresh. Error: {}",
                ZSTD_DICT_FETCH_TIMEOUT_SECS, self.store_name, version, e
            );
        } else if let Ok(Ok(())) = &result {
            info!(
                "Successfully fetched compression dictionary for store {}, version {}",
                self.store_name, version
            );
        }
        // fetch_compression_dictionary() already logs on failure

        result.map_err(|e| {
            // throw exception to make the start() blocking till the dictionary is fetched in case
            // of initial fetch. For other cases: returning an exception doesn't make any difference.
            VeniceError::ClientException(format!(
                "Dictionary fetch timed out after {}s for store {}, version {}: {}",
                ZSTD_DICT_FETCH_TIMEOUT_SECS, self.store_name, version, e
            ))
        })?
    }

    /// The distinct replicas in `routing_info`, in a random order, so that refreshes across a
    /// fleet of clients do not all send their dictionary fetches to the same replica.
    ///
    /// **Java**: `collectReplicas(routingInfo)`
    fn collect_replicas(routing_info: Option<&HashMap<String, Vec<String>>>) -> Vec<String> {
        let mut replicas: Vec<String> = routing_info
            .into_iter()
            .flat_map(HashMap::values)
            .flatten()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        // Fisher-Yates over the sorted replicas, so the order is random only by this shuffle.
        let state = AtomicU64::new(crate::meta::load_controller::next_rng_seed());
        for i in (1..replicas.len()).rev() {
            let j = (crate::meta::load_controller::next_random(&state) * (i + 1) as f64) as usize;
            replicas.swap(i, j.min(i));
        }
        replicas
    }

    /// Fetch the ZstdWithDict dictionary of `version` from one of `replicas`, the replicas
    /// that host the version.
    ///
    /// A server answers a dictionary request from the versions it hosts and returns 404 for
    /// any other, so the request goes to the replicas in order, moving to the next after a
    /// failure or an empty dictionary, up to `MAX_DICTIONARY_FETCH_ATTEMPTS` replicas.
    /// `fetch_compression_dictionary_with_timeout` bounds the whole fetch by its deadline.
    ///
    /// **Java method**: `fetchCompressionDictionary(int version, List<String> replicas)`
    async fn fetch_compression_dictionary(
        &self,
        version: i32,
        replicas: Vec<String>,
    ) -> VeniceResult<()> {
        if replicas.is_empty() {
            return Err(VeniceError::ClientException(format!(
                "Cannot fetch the zstd compression dictionary for store {}, version {}: the \
                 metadata response names no ready-to-serve replica",
                self.store_name, version
            )));
        }
        let transport = Arc::clone(
            &self
                .replica_transport
                .read()
                .unwrap_or_else(|e| e.into_inner()),
        );
        let attempts = replicas.len().min(MAX_DICTIONARY_FETCH_ATTEMPTS);
        let mut last_failure = None;
        for (attempt, replica) in replicas.iter().take(attempts).enumerate() {
            // Java: replica + "/" + QueryAction.DICTIONARY + "/" + storeName + "/" + version
            let url = format!("{replica}/{TYPE_DICTIONARY}/{}/{version}", self.store_name);
            debug!("Fetching compression dictionary for version {version} from URL {url}");
            let failure = match transport.get(&url).await {
                Ok(response) if !response.body.is_empty() => {
                    // Java: versionZstdDictionaryMap.put(version, ByteBuffer.wrap(dictionary));
                    self.version_zstd_dictionary_map
                        .insert(version, response.body.to_vec());
                    return Ok(());
                }
                Ok(_) => VeniceError::ClientException(format!(
                    "Received an empty zstd compression dictionary from URL {url} for store {}, \
                     version {version}",
                    self.store_name
                )),
                Err(e) => e,
            };
            warn!(
                "Problem fetching zstd compression dictionary from URL {url} for store {}, \
                 version {version} (attempt {}/{attempts}): {failure}",
                self.store_name,
                attempt + 1
            );
            last_failure = Some(failure);
        }
        Err(last_failure.unwrap_or_else(|| {
            VeniceError::ClientException(format!(
                "No attempt was made to fetch the zstd compression dictionary for store {}, \
                 version {version}",
                self.store_name
            ))
        }))
    }

    /// Deserialize MetadataResponseRecord from transport response
    ///
    /// **Java code**: Lines 505-511 in updateCache()
    ///
    /// This method supports both Avro and JSON deserialization:
    /// - If response has a valid schema ID, uses Avro deserialization
    /// - Otherwise, falls back to JSON deserialization
    async fn deserialize_metadata_response(
        &self,
        response: &TransportClientResponse,
    ) -> VeniceResult<MetadataResponseRecord> {
        // Try Avro deserialization first if we have a valid schema ID
        let avro_error = if response.is_schema_id_valid() {
            match self.decode_avro_metadata_response(response).await {
                Ok(metadata) => return Ok(metadata),
                Err(e) => {
                    warn!(
                        "[Metadata] Avro deserialization failed (schema ID: {}), falling back to JSON: {}",
                        response.schema_id, e
                    );
                    Some(e)
                }
            }
        } else {
            None
        };

        // Fall back to JSON deserialization for backwards compatibility
        serde_json::from_slice(&response.body).map_err(|json_err| {
            if let Some(avro_err) = avro_error {
                VeniceError::InvalidMetadataResponse(format!(
                    "Avro deserialization failed: {}; JSON fallback also failed: {}",
                    avro_err, json_err
                ))
            } else {
                VeniceError::InvalidMetadataResponse(json_err.to_string())
            }
        })
    }

    /// Reads an Avro metadata response with the schema it was written with. A version the client
    /// does not embed is fetched from the routers and read into the newest embedded version.
    ///
    /// **Java**: lines 506-511 read every response this way, with
    /// `FastSerializerDeserializerFactory.getFastAvroSpecificDeserializer(writerSchema, ...)`.
    async fn decode_avro_metadata_response(
        &self,
        response: &TransportClientResponse,
    ) -> VeniceResult<MetadataResponseRecord> {
        if let Some(writer) = crate::schema::embedded_metadata_response_schema(response.schema_id)?
        {
            return crate::schema::deserialize_metadata_response(&response.body, &writer, None);
        }
        let writer = self
            .fetch_metadata_response_schema(response.schema_id)
            .await?;
        let reader = crate::schema::newest_embedded_metadata_response_schema()?;
        crate::schema::deserialize_metadata_response(&response.body, &writer, Some(&reader))
    }

    /// The `MetadataResponseRecord` schema with this id, from the routers, which serve it as a
    /// value schema of [`METADATA_RESPONSE_SCHEMA_STORE`]. A fetched schema is kept for the life of
    /// the client; a failed fetch is retried at the next refresh.
    ///
    /// **Java**: `metadataResponseSchemaReader.getValueSchema(writerSchemaId)` (line 507)
    async fn fetch_metadata_response_schema(&self, schema_id: i32) -> VeniceResult<Arc<Schema>> {
        if let Some(schema) = self.metadata_response_schemas.get(&schema_id) {
            return Ok(Arc::clone(schema.value()));
        }
        let path = format!("/value_schema/{METADATA_RESPONSE_SCHEMA_STORE}/{schema_id}");
        let response = self
            .cluster_discovery_client()?
            .get(&path)
            .await
            .map_err(|e| match e {
                VeniceError::KeyNotFound => VeniceError::SchemaError(format!(
                    "the routers have no metadata response schema {schema_id} ('{path}' was not found)"
                )),
                other => VeniceError::SchemaError(format!(
                    "failed to fetch metadata response schema {schema_id} from the routers at '{path}': {other}"
                )),
            })?;
        let answer: RouterSchemaResponse = serde_json::from_slice(&response.body).map_err(|e| {
            VeniceError::SchemaError(format!("invalid answer from the routers for '{path}': {e}"))
        })?;
        if let Some(error) = answer.error {
            return Err(VeniceError::SchemaError(format!(
                "the routers answered '{path}' with an error: {error}"
            )));
        }
        let text = answer.schema_str.ok_or_else(|| {
            VeniceError::SchemaError(format!("the routers answered '{path}' without a schema"))
        })?;
        let schema = Arc::new(Schema::parse_str(&text).map_err(|e| {
            VeniceError::SchemaError(format!(
                "invalid metadata response schema {schema_id} from the routers: {e}"
            ))
        })?);
        info!("Fetched metadata response schema {schema_id} from the routers");
        self.metadata_response_schemas
            .insert(schema_id, Arc::clone(&schema));
        Ok(schema)
    }

    /// Start background refresh loop
    ///
    /// **Java**: Scheduled via `scheduler.schedule(this::refresh, ...)` (RequestBasedMetadata.java line 873)
    ///
    /// Starts at most one loop: a call while a loop is running, or after `close()`, does
    /// nothing.
    pub async fn start_refresh_loop(&self) {
        self.start_refresh_loop_after(None).await;
    }

    /// Start the background refresh loop unless one is running or the client is closed, and
    /// return whether this call started it. With a `gate`, the loop waits until the gate's
    /// sender is used or dropped before it schedules its first refresh.
    async fn start_refresh_loop_after(
        &self,
        gate: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> bool {
        // Held until the new task is stored, so `stop_refresh_loop` either sees no loop and
        // `closed` already set, or sees and stops this one.
        let mut refresh_task = self.refresh_task.write().await;
        if self.closed.load(Ordering::Acquire)
            || refresh_task
                .as_ref()
                .is_some_and(|task| !task.is_finished())
        {
            return false;
        }
        let metadata_clone = Self::clone_for_task(self);

        let task = tokio::spawn(async move {
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            loop {
                tokio::time::sleep(Duration::from_secs(
                    metadata_clone.next_refresh_delay_secs(),
                ))
                .await;
                if let Err(e) = metadata_clone.refresh_catching_panics().await {
                    metadata_clone.log_refresh_failure(&e);
                }
            }
        });

        *self.refresh_abort.lock().unwrap_or_else(|e| e.into_inner()) = Some(task.abort_handle());
        *refresh_task = Some(task);
        true
    }

    /// Stop the background refresh loop without awaiting.
    ///
    /// For callers that cannot await. `stop_refresh_loop` is the ordered equivalent and
    /// additionally clears the stored handle.
    pub fn abort_refresh_loop(&self) {
        if let Some(handle) = self
            .refresh_abort
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.abort();
        }
    }

    /// Stop background refresh loop
    pub async fn stop_refresh_loop(&self) {
        let _ = self
            .refresh_abort
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let mut refresh_task = self.refresh_task.write().await;
        if let Some(task) = refresh_task.take() {
            task.abort();
        }
    }

    /// Get version-partition map key
    ///
    /// **Java method**: `private String getVersionPartitionMapKey(int version, int partition)`
    /// (RequestBasedMetadata.java lines 251-253)
    pub(crate) fn get_version_partition_map_key(version: i32, partition: i32) -> String {
        format!("{}{}{}", version, VERSION_PARTITION_SEPARATOR, partition)
    }

    /// Get version from version-partition key
    ///
    /// **Java method**: `private int getVersionFromKey(String key)`
    /// (RequestBasedMetadata.java lines 261-263)
    fn get_version_from_key(key: &str) -> i32 {
        key.split(VERSION_PARTITION_SEPARATOR)
            .next()
            .and_then(|s| s.parse().ok())
            .unwrap_or(-1)
    }

    /// Clone for background task
    fn clone_for_task(&self) -> Self {
        Self {
            config: self.config.clone(),
            store_name: self.store_name.clone(),
            cluster_discovery_client: Arc::clone(&self.cluster_discovery_client),
            current_version: Arc::clone(&self.current_version),
            latest_super_set_value_schema_id: Arc::clone(&self.latest_super_set_value_schema_id),
            batch_get_limit: Arc::clone(&self.batch_get_limit),
            external_storage_read_mode: Arc::clone(&self.external_storage_read_mode),
            version_storage_mode_map: Arc::clone(&self.version_storage_mode_map),
            last_store_config_snapshot: Arc::clone(&self.last_store_config_snapshot),
            listeners: Arc::clone(&self.listeners),
            is_ready: Arc::clone(&self.is_ready),
            closed: Arc::clone(&self.closed),
            server_cluster_name: Arc::clone(&self.server_cluster_name),
            retry_policy: Arc::clone(&self.retry_policy),
            invalid_retry_policy_warned: Arc::clone(&self.invalid_retry_policy_warned),
            schemas: Arc::clone(&self.schemas),
            ready_to_serve_instances_map: Arc::clone(&self.ready_to_serve_instances_map),
            version_partitioner_map: Arc::clone(&self.version_partitioner_map),
            version_partition_count_map: Arc::clone(&self.version_partition_count_map),
            version_zstd_dictionary_map: Arc::clone(&self.version_zstd_dictionary_map),
            replica_transport: Arc::clone(&self.replica_transport),
            metadata_response_schemas: Arc::clone(&self.metadata_response_schemas),
            version_compression_strategy_map: Arc::clone(&self.version_compression_strategy_map),
            compressor_factory: Arc::clone(&self.compressor_factory),
            version_switch_retry_count: Arc::clone(&self.version_switch_retry_count),
            cluster_metrics: self.cluster_metrics.clone(),
            warmup_futures: Arc::clone(&self.warmup_futures),
            refresh_task: Arc::clone(&self.refresh_task),
            refresh_abort: Arc::clone(&self.refresh_abort),
            ready_notify: Arc::clone(&self.ready_notify),
            update_cache_mutex: Arc::clone(&self.update_cache_mutex),
            refresh_interval_secs: Arc::clone(&self.refresh_interval_secs),
            routing_strategy: Arc::clone(&self.routing_strategy),
            instance_health_monitor: Arc::clone(&self.instance_health_monitor),
            metadata_transport: Arc::clone(&self.metadata_transport),
            multi_get_request_schema: Arc::clone(&self.multi_get_request_schema),
            multi_get_response_schema: Arc::clone(&self.multi_get_response_schema),
            extension: self.extension.clone(),
        }
    }

    /// Build the appropriate [`KeySerializer`] for the current store.
    ///
    /// Returns [`KeySerializer::Transcoder`] if the metadata extension provides
    /// a key transcoder, otherwise falls back to [`KeySerializer::Schema`]
    /// using the key Avro schema.
    ///
    /// [`KeySerializer`]: crate::client::KeySerializer
    /// [`KeySerializer::Transcoder`]: crate::client::KeySerializer::Transcoder
    /// [`KeySerializer::Schema`]: crate::client::KeySerializer::Schema
    pub(crate) async fn build_key_serializer(
        &self,
    ) -> VeniceResult<crate::client::KeySerializer<'_>> {
        if let Some(key_transcoder) = self
            .extension
            .as_ref()
            .and_then(|extension| extension.key_transcoder())
        {
            return Ok(crate::client::KeySerializer::Transcoder(key_transcoder));
        }
        let schema = self.get_key_schema().ok_or_else(|| {
            VeniceError::SchemaError("Key schema not available for serialization".to_string())
        })?;
        Ok(crate::client::KeySerializer::Schema(schema))
    }

    /// The extension created by `ClientConfig::metadata_extension_factory`
    /// for this instance, if one was configured.
    pub fn extension(&self) -> Option<&Arc<dyn MetadataExtension>> {
        self.extension.as_ref()
    }

    // ========== Test-only methods ==========

    /// Set refresh interval (for testing)
    ///
    /// **Java method**: `public void setRefreshIntervalInSeconds(long refreshIntervalInSeconds)`
    /// (RequestBasedMetadata.java lines 1246-1248)
    #[cfg(test)]
    pub fn set_refresh_interval_secs(&self, secs: u64) {
        self.refresh_interval_secs.store(secs, Ordering::Release);
    }

    /// Get refresh interval (for testing)
    ///
    /// **Java method**: `public long getRefreshIntervalInSeconds()`
    /// (RequestBasedMetadata.java lines 1250-1252)
    #[cfg(test)]
    pub fn get_refresh_interval_secs(&self) -> u64 {
        self.refresh_interval_secs.load(Ordering::Acquire)
    }

    /// Send requests to the store's replicas, such as dictionary fetches, through `client`.
    ///
    /// **Test-only.** Production code uses the client's HTTP transport, as reads do.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn set_replica_transport(&self, client: Arc<dyn TransportClient>) {
        *self
            .replica_transport
            .write()
            .unwrap_or_else(|e| e.into_inner()) = client;
    }

    /// Inject a metadata transport client after construction.
    ///
    /// **Test-only.** Production code should rely on the transport client resolved during
    /// cluster discovery. Discovery keeps an injected transport instead of creating one, so a
    /// store migration is not followed.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn set_metadata_transport_client(&self, client: Arc<dyn TransportClient>) {
        self.metadata_transport
            .store(Some(Arc::new(MetadataTransport {
                service: None,
                client,
            })));
    }

    /// Create a `RequestBasedMetadata` with a caller-supplied cluster discovery transport client.
    ///
    /// **Test-only.** Production code should use `from_config()` which builds the
    /// transport client from configuration automatically, and checks the config this skips.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn set_cluster_discovery_client(
        config: impl Into<crate::config::ClientConfig>,
        cluster_discovery_client: Arc<dyn TransportClient>,
    ) -> Self {
        Self::init(config.into(), cluster_discovery_client)
    }
}

impl Drop for RequestBasedMetadata {
    fn drop(&mut self) {
        // Stop refresh task on drop
        if let Some(task) = self
            .refresh_task
            .try_write()
            .ok()
            .and_then(|mut t| t.take())
        {
            task.abort();
        }

        // Cancel all warmup futures
        for entry in self.warmup_futures.iter() {
            entry.value().handle.abort();
        }
    }
}

/// Test-only helpers for setting up routing state without going through the full
/// metadata-fetch lifecycle. This lets unit tests in other modules (e.g.
/// `avro_generic_store_client`) drive `RequestBasedMetadata` without spawning
/// background tasks or making network calls.
#[cfg(any(test, feature = "test-util"))]
#[doc(hidden)]
impl RequestBasedMetadata {
    /// Set the store's cluster as discovery would.
    pub fn set_cluster_name_for_test(&self, cluster: &str) {
        self.server_cluster_name
            .store(Arc::new(cluster.to_string()));
    }

    /// Mark the metadata as ready and set the current store version.
    pub fn set_ready_with_version(&self, version: i32) {
        self.current_version.store(version, Ordering::Release);
        self.is_ready.store(true, Ordering::Release);
    }

    /// Register a partitioner and partition count for the given version.
    pub fn insert_version_partitioner(
        &self,
        version: i32,
        partition_count: i32,
        partitioner: Arc<dyn crate::partitioner::VenicePartitioner>,
    ) {
        self.version_partitioner_map.insert(version, partitioner);
        self.version_partition_count_map
            .insert(version, partition_count);
    }

    /// Register replicas for a specific version/partition pair.
    pub fn insert_replicas_for_test(&self, version: i32, partition_id: i32, replicas: Vec<String>) {
        let key = Self::get_version_partition_map_key(version, partition_id);
        self.ready_to_serve_instances_map.insert(key, replicas);
    }

    /// Update the helix group info on the routing strategy.
    pub fn update_helix_group_info_for_test(&self, info: HashMap<String, i32>) {
        self.routing_strategy.update_helix_group_info(info);
    }

    /// Insert a value schema string for testing (parses and stores it).
    ///
    /// Clones the current `SchemaData` snapshot, mutates it, and atomically
    /// publishes the new snapshot — same pattern as `update_cache`.
    pub fn insert_value_schema_str_for_test(&self, id: i32, schema_str: String) {
        let schema = Schema::parse_str(&schema_str).expect("invalid value schema");
        let mut schemas: SchemaData = (**self.schemas.load()).clone();
        schemas.add_value_schema(SchemaEntry::new(id, schema_str, schema));
        self.schemas.store(Arc::new(schemas));
    }

    /// Set the latest superset value schema id for testing.
    pub fn set_latest_value_schema_id_for_test(&self, id: i32) {
        self.latest_super_set_value_schema_id
            .store(id, Ordering::Release);
    }

    /// Set key schema for testing.
    pub fn set_key_schema_for_test(&self, schema_str: &str) {
        let schema = Schema::parse_str(schema_str).expect("invalid key schema");
        let mut schemas: SchemaData = (**self.schemas.load()).clone();
        schemas.set_key_schema(SchemaEntry::new(1, schema_str.to_string(), schema));
        self.schemas.store(Arc::new(schemas));
    }

    /// Insert a raw ZSTD dictionary for `version` so that `get_compressor` can
    /// build a `ZstdWithDictCompressor` without performing a network fetch.
    pub fn insert_zstd_dictionary_for_test(&self, version: i32, dictionary: Vec<u8>) {
        self.version_zstd_dictionary_map.insert(version, dictionary);
    }

    /// Initialize the multi-get request/response Avro schemas for testing.
    pub fn init_multi_get_schemas_for_test(&self) {
        self.multi_get_request_schema.get_or_init(|| {
            Arc::new(
                load_multi_get_request_schema()
                    .expect("MultiGetRouterRequestKeyV1 schema must be valid"),
            )
        });
        self.multi_get_response_schema.get_or_init(|| {
            Arc::new(
                load_multi_get_response_schema()
                    .expect("MultiGetResponseRecordV1 schema must be valid"),
            )
        });
    }

    /// Initialize multi-get schemas with a deliberately wrong request schema
    /// so that `serialize_multi_get_request` fails. The response schema is valid.
    pub fn init_multi_get_schemas_with_bad_request_schema_for_test(&self) {
        self.multi_get_request_schema.get_or_init(|| {
            // A primitive "string" schema will cause to_avro_datum to fail
            // when given a Record value.
            Arc::new(Schema::parse_str("\"string\"").unwrap())
        });
        self.multi_get_response_schema.get_or_init(|| {
            Arc::new(
                load_multi_get_response_schema()
                    .expect("MultiGetResponseRecordV1 schema must be valid"),
            )
        });
    }
}

#[cfg(test)]
#[path = "request_metadata_tests.rs"]
mod tests;
