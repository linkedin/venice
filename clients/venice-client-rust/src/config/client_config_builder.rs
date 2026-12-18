// ClientConfigBuilder - Builder pattern for ClientConfig
//
// Migrated from: com.linkedin.venice.fastclient.ClientConfig.ClientConfigBuilder

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::config::client_config::{
    ClientConfig, DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME, DEFAULT_GET_CLIENT_POOL_SIZE,
    DEFAULT_HTTP1_MAX_IDLE_CONNECTIONS_PER_HOST,
    DEFAULT_LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_BATCH_GET,
    DEFAULT_LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_COMPUTE,
    DEFAULT_LONG_TAIL_RETRY_BUDGET_ENFORCEMENT_WINDOW_MS, DEFAULT_MAX_RESPONSE_SIZE,
    DEFAULT_POST_CLIENT_POOL_SIZE, DEFAULT_REFRESH_INTERVAL_SECS, DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_RETRY_BUDGET_PERCENTAGE, StoreMetadataFetchMode,
};
use crate::error::VeniceResult;
use crate::meta::instance_health_monitor_config::InstanceHealthMonitorConfig;
use crate::meta::{ClientRoutingStrategyType, MetadataExtensionFactory};
use crate::metrics::{DEFAULT_METER_NAME, MeterFactory, MetricNamingFormat};
use crate::partitioner::{
    DEFAULT_PARTITIONER_CLASS, VenicePartitioner, VenicePartitionerFactory, VeniceProperties,
};
use crate::transport::{
    ExecutionContextProvider, HttpClientOptions, HttpMiddleware, HttpProtocol, HyperHttpClient,
    ServiceTransportFactory,
};

/// Error type for configuration errors
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("Missing required field: {0}")]
    MissingField(String),

    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),
}

/// Builder for constructing ClientConfig instances
///
/// This builder uses the consuming builder pattern where methods take ownership
/// of self and return it, allowing for method chaining.
///
/// # Example
/// ```
/// use venice_client::config::{ClientConfig, ClientConfigBuilder};
/// use std::time::Duration;
///
/// let config = ClientConfigBuilder::default()
///     .store_name("my-store")
///     .metadata_refresh_interval_secs(60)
///     .long_tail_retry_enabled_for_single_get(true)
///     .build()
///     .expect("Failed to build config");
/// ```
#[derive(Default)]
pub struct ClientConfigBuilder {
    // Basic configuration
    store_name: Option<String>,
    metadata_refresh_interval: Option<Duration>,
    vson_store: Option<bool>,

    // Long-tail retry configuration
    long_tail_retry_threshold_for_single_get: Option<Duration>,
    long_tail_retry_threshold_for_batch_get: Option<Duration>,
    long_tail_retry_enabled_for_single_get: Option<bool>,
    long_tail_retry_enabled_for_batch_get: Option<bool>,
    long_tail_retry_budget_enforcement_window_ms: Option<u64>,
    retry_budget_percentage: Option<f64>,
    long_tail_range_based_retry_threshold_for_batch_get: Option<String>,
    long_tail_range_based_retry_threshold_for_compute: Option<String>,
    long_tail_retry_enabled_for_compute: Option<bool>,
    projection_field_validation_enabled: Option<bool>,

    // D2 configuration
    cluster_discovery_d2_service: Option<String>,
    service_transport_factory: Option<Arc<dyn ServiceTransportFactory>>,
    execution_context_provider: Option<Arc<dyn ExecutionContextProvider>>,

    // Metadata configuration
    store_metadata_fetch_mode: Option<StoreMetadataFetchMode>,
    is_metadata_conn_warmup_enabled: Option<bool>,
    metadata_conn_warmup_timeout: Option<Duration>,

    // HAR configuration
    har_clusters: Option<HashSet<String>>,
    partitioner_factories: HashMap<String, VenicePartitionerFactory>,

    // Routing configuration
    client_routing_strategy_type: Option<ClientRoutingStrategyType>,
    least_loaded_routing_strategy_for_helix_group_routing: Option<bool>,

    // Load controller configuration
    store_load_controller_enabled: Option<bool>,
    load_controller_enabled: Option<bool>,
    load_controller_window_size_secs: Option<u64>,
    load_controller_rejection_ratio_update_interval_secs: Option<u64>,
    load_controller_max_rejection_ratio: Option<f64>,
    load_controller_accept_multiplier: Option<f64>,
    store_load_controller_window_size: Option<Duration>,
    store_load_controller_rejection_ratio_update_interval: Option<Duration>,
    store_load_controller_max_rejection_ratio: Option<f64>,
    store_load_controller_accept_multiplier: Option<f64>,

    // HTTP client for direct HTTP/HTTPS requests (health checks, connection warmup, etc.).
    // Java: `r2Client` (ClientConfig.java)
    http_client: Option<Arc<HyperHttpClient>>,
    tls_config: Option<rustls::ClientConfig>,
    http_middleware: Option<Arc<dyn HttpMiddleware>>,
    metadata_extension_factory: Option<Arc<dyn MetadataExtensionFactory>>,

    // Health monitoring configuration
    routing_request_default_timeout: Option<Duration>,
    routing_pending_request_counter_instance_block_threshold: Option<u32>,
    routing_timed_out_request_counter_reset_delay: Option<Duration>,
    heartbeat_interval: Option<Duration>,
    heartbeat_request_timeout: Option<Duration>,
    request_timeout: Option<Duration>,

    // Hyper HTTP client pool sizing and protocol
    get_client_pool_size: Option<usize>,
    post_client_pool_size: Option<usize>,
    http_protocol: Option<HttpProtocol>,
    http1_max_idle_connections_per_host: Option<usize>,
    max_response_size: Option<usize>,

    // Metrics configuration
    metric_naming_format: Option<MetricNamingFormat>,
    meter_name: Option<String>,
    meter_factory: Option<MeterFactory>,
    disable_route_metrics: Option<bool>,
}

impl ClientConfigBuilder {
    /// Create a new ClientConfigBuilder with default values
    pub fn new() -> Self {
        Self::default()
    }

    // Basic configuration methods

    /// Set the store name (required)
    pub fn store_name(mut self, store_name: impl Into<String>) -> Self {
        self.store_name = Some(store_name.into());
        self
    }

    /// Set the metadata refresh interval. It is kept in whole seconds, and `build()` rejects an
    /// interval below one second.
    pub fn metadata_refresh_interval(mut self, interval: Duration) -> Self {
        self.metadata_refresh_interval = Some(interval);
        self
    }

    /// Set the metadata refresh interval in seconds. `build()` rejects zero.
    pub fn metadata_refresh_interval_secs(mut self, seconds: u64) -> Self {
        self.metadata_refresh_interval = Some(Duration::from_secs(seconds));
        self
    }

    /// Set whether this is a VSON store. VSON stores are not supported, so `build()` rejects
    /// `true`.
    pub fn vson_store(mut self, is_vson: bool) -> Self {
        self.vson_store = Some(is_vson);
        self
    }

    // Long-tail retry configuration methods

    /// Set the long-tail retry threshold for single get operations. Defaults to 1 ms, as in Java.
    /// `build()` rejects zero while single-get retry is enabled, as Java does.
    pub fn long_tail_retry_threshold_for_single_get(mut self, threshold: Duration) -> Self {
        self.long_tail_retry_threshold_for_single_get = Some(threshold);
        self
    }

    /// Set the long-tail retry threshold for single get operations in microseconds
    pub fn long_tail_retry_threshold_for_single_get_micros(mut self, micros: u64) -> Self {
        self.long_tail_retry_threshold_for_single_get = Some(Duration::from_micros(micros));
        self
    }

    /// Set a flat long-tail retry threshold for batch get operations. Defaults to zero, as in Java,
    /// which takes the threshold from
    /// [`long_tail_range_based_retry_threshold_for_batch_get`](Self::long_tail_range_based_retry_threshold_for_batch_get)
    /// by key count instead; a positive value replaces that range.
    pub fn long_tail_retry_threshold_for_batch_get(mut self, threshold: Duration) -> Self {
        self.long_tail_retry_threshold_for_batch_get = Some(threshold);
        self
    }

    /// Set the long-tail retry threshold for batch get operations in microseconds
    pub fn long_tail_retry_threshold_for_batch_get_micros(mut self, micros: u64) -> Self {
        self.long_tail_retry_threshold_for_batch_get = Some(Duration::from_micros(micros));
        self
    }

    /// Enable or disable long-tail retry. Enabled by default, as in Java. As in Java, any one of
    /// the three `long_tail_retry_enabled_for_*` flags adds the retry layer, which then retries
    /// single gets, batch gets and compute alike; this one also requires a positive single-get
    /// threshold.
    pub fn long_tail_retry_enabled_for_single_get(mut self, enabled: bool) -> Self {
        self.long_tail_retry_enabled_for_single_get = Some(enabled);
        self
    }

    /// Enable or disable long-tail retry. Enabled by default, as in Java. As in Java, any one of
    /// the three `long_tail_retry_enabled_for_*` flags adds the retry layer, which then retries
    /// single gets, batch gets and compute alike.
    pub fn long_tail_retry_enabled_for_batch_get(mut self, enabled: bool) -> Self {
        self.long_tail_retry_enabled_for_batch_get = Some(enabled);
        self
    }

    /// Set the range-based retry threshold config for batch-get.
    /// Format: `"1-10:20,11-50:50,51-200:80,201-:1000"`
    ///
    /// Left unset, the default range applies only while the store's cluster advertises no
    /// thresholds of its own in the metadata it serves. Setting it, even to the default, keeps
    /// this range in force over the cluster's, as in Java.
    pub fn long_tail_range_based_retry_threshold_for_batch_get(
        mut self,
        spec: impl Into<String>,
    ) -> Self {
        self.long_tail_range_based_retry_threshold_for_batch_get = Some(spec.into());
        self
    }

    /// Set the range-based retry threshold config for compute.
    /// Format: `"1-10:20,11-50:50,51-200:80,201-:1000"`
    ///
    /// Left unset, the default range applies only while the store's cluster advertises no
    /// thresholds of its own in the metadata it serves. Setting it, even to the default, keeps
    /// this range in force over the cluster's, as in Java.
    pub fn long_tail_range_based_retry_threshold_for_compute(
        mut self,
        spec: impl Into<String>,
    ) -> Self {
        self.long_tail_range_based_retry_threshold_for_compute = Some(spec.into());
        self
    }

    /// Enable or disable long-tail retry. Disabled by default, as in Java. As in Java, any one of
    /// the three `long_tail_retry_enabled_for_*` flags adds the retry layer, which then retries
    /// single gets, batch gets and compute alike.
    pub fn long_tail_retry_enabled_for_compute(mut self, enabled: bool) -> Self {
        self.long_tail_retry_enabled_for_compute = Some(enabled);
        self
    }

    /// Set the window over which the long-tail retry budget is recomputed from the request rate.
    /// Defaults to 60 seconds, as in Java. Zero turns the budget off, so long-tail retries are not
    /// limited.
    ///
    /// **Java method**: `setLongTailRetryBudgetEnforcementWindowInMs(long)`
    pub fn long_tail_retry_budget_enforcement_window(mut self, window: Duration) -> Self {
        self.long_tail_retry_budget_enforcement_window_ms =
            Some(u64::try_from(window.as_millis()).unwrap_or(u64::MAX));
        self
    }

    /// Set the long-tail retry budget window in milliseconds. See
    /// [`long_tail_retry_budget_enforcement_window`](Self::long_tail_retry_budget_enforcement_window).
    pub fn long_tail_retry_budget_enforcement_window_millis(mut self, millis: u64) -> Self {
        self.long_tail_retry_budget_enforcement_window_ms = Some(millis);
        self
    }

    /// Set the long-tail retries allowed per window as a share of the requests, between 0.0 and
    /// 1.0. Defaults to 0.1, as in Java. Zero turns the budget off, so long-tail retries are not
    /// limited. `build()` rejects a value outside that range or not finite.
    ///
    /// **Java method**: `setRetryBudgetPercentage(double)`
    pub fn retry_budget_percentage(mut self, percentage: f64) -> Self {
        self.retry_budget_percentage = Some(percentage);
        self
    }

    /// Whether a read compute request that projects a field the store's latest value schema does
    /// not have fails, which it does by default. When off, such a field is left out of the request
    /// and its results, so a caller can name a field before the schema that adds it is the latest.
    ///
    /// **Java**: `setProjectionFieldValidationEnabled`, on by default
    pub fn projection_field_validation_enabled(mut self, enabled: bool) -> Self {
        self.projection_field_validation_enabled = Some(enabled);
        self
    }

    // D2 configuration methods

    /// Set the D2 service name for cluster discovery
    pub fn cluster_discovery_d2_service(mut self, service: impl Into<String>) -> Self {
        self.cluster_discovery_d2_service = Some(service.into());
        self
    }

    /// Set the factory that creates the transports for the cluster discovery
    /// service and the discovered server service (required for
    /// `ServerBased` metadata fetch mode).
    ///
    /// **Java method**: `public ClientConfigBuilder setD2Client(D2Client d2Client)`
    pub fn service_transport_factory(mut self, factory: Arc<dyn ServiceTransportFactory>) -> Self {
        self.service_transport_factory = Some(factory);
        self
    }

    /// Set the provider that captures the application's execution context when a read starts, so
    /// the client decodes the read's values under it, on the tasks and threads it runs them on.
    /// See [`ExecutionContextProvider`] for which work runs under the captured context.
    ///
    /// **Java method**: `public ClientConfigBuilder setExecutionContextProvider(ExecutionContextProvider)`
    pub fn execution_context_provider(
        mut self,
        provider: Arc<dyn ExecutionContextProvider>,
    ) -> Self {
        self.execution_context_provider = Some(provider);
        self
    }

    /// Set the HTTP client for direct HTTP/HTTPS requests (health checks, connection warmup, etc.).
    /// Java: `setR2Client(Client r2Client)` (ClientConfig.java)
    ///
    /// When set, [`tls_config`](Self::tls_config),
    /// [`http_middleware`](Self::http_middleware),
    /// [`http_protocol`](Self::http_protocol),
    /// [`request_timeout`](Self::request_timeout),
    /// [`http1_max_idle_connections_per_host`](Self::http1_max_idle_connections_per_host),
    /// [`max_response_size`](Self::max_response_size) and the pool sizes are not used.
    pub fn http_client(mut self, client: Arc<HyperHttpClient>) -> Self {
        self.http_client = Some(client);
        self
    }

    /// Set the TLS configuration for the HTTP client the builder constructs:
    /// certificates, trusted roots and client authentication. Its ALPN
    /// protocols are replaced by the ones [`http_protocol`](Self::http_protocol)
    /// calls for.
    ///
    /// Without one (and without an [`http_client`](Self::http_client)), only
    /// plain `http://` works: `https://` requests fail with an error that names
    /// this setter.
    pub fn tls_config(mut self, config: rustls::ClientConfig) -> Self {
        self.tls_config = Some(config);
        self
    }

    /// Set the middleware that wraps every request of the HTTP client the
    /// builder constructs (see [`HttpMiddleware`]).
    pub fn http_middleware(mut self, middleware: Arc<dyn HttpMiddleware>) -> Self {
        self.http_middleware = Some(middleware);
        self
    }

    /// Set the factory for the per-store
    /// [`MetadataExtension`](crate::meta::MetadataExtension).
    pub fn metadata_extension_factory(
        mut self,
        factory: Arc<dyn MetadataExtensionFactory>,
    ) -> Self {
        self.metadata_extension_factory = Some(factory);
        self
    }

    // Metadata configuration methods

    /// Set the store metadata fetch mode
    pub fn store_metadata_fetch_mode(mut self, mode: StoreMetadataFetchMode) -> Self {
        self.store_metadata_fetch_mode = Some(mode);
        self
    }

    /// Enable or disable metadata connection warmup
    pub fn is_metadata_conn_warmup_enabled(mut self, enabled: bool) -> Self {
        self.is_metadata_conn_warmup_enabled = Some(enabled);
        self
    }

    /// Set how long a metadata refresh waits for connection warmup. Defaults to 20 seconds. Zero
    /// also means the default, as Java treats a timeout that is not positive.
    ///
    /// **Java**: `connWarmupTimeoutInSeconds` (RequestBasedMetadata.java lines 184-186)
    pub fn metadata_conn_warmup_timeout(mut self, timeout: Duration) -> Self {
        self.metadata_conn_warmup_timeout = Some(timeout);
        self
    }

    // HAR configuration methods

    /// Set the HAR clusters. The Java client switches to `HelixAssisted` routing when the store's
    /// servers are in one of them. This client does not, so [`build`](Self::build) rejects a
    /// non-empty set. To get Helix-assisted routing, set
    /// [`client_routing_strategy_type`](Self::client_routing_strategy_type) to `HelixAssisted`.
    pub fn har_clusters(mut self, clusters: HashSet<String>) -> Self {
        self.har_clusters = Some(clusters);
        self
    }

    /// Set the HAR clusters from a comma-separated string. See [`Self::har_clusters`].
    pub fn har_clusters_from_string(mut self, clusters_str: &str) -> Self {
        let clusters = clusters_str
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        self.har_clusters = Some(clusters);
        self
    }

    /// Register the partitioner for stores whose metadata names partitioner class `class_name`.
    ///
    /// Stores use [`DefaultVenicePartitioner`](crate::partitioner::DefaultVenicePartitioner)
    /// unless they were created with another partitioner. For a store that names another class,
    /// the client calls `factory` with the partitioner parameters from the store's metadata at
    /// each metadata refresh, and routes keys with the partitioner it returns. That partitioner
    /// has to put every key in the partition the store's writers used. Without a factory for the
    /// class, [`start`](crate::client::AvroFastClient::start) fails with
    /// [`VeniceError::ConfigError`](crate::VeniceError::ConfigError), and a later metadata refresh
    /// that meets such a class fails and is retried, as any refresh failure is.
    ///
    /// **Java**: `PartitionUtils.getVenicePartitioner` loads the class named in the metadata. The
    /// default partitioner is built in, so [`build`](Self::build) rejects a factory for
    /// [`DEFAULT_PARTITIONER_CLASS`].
    pub fn partitioner_factory<F>(mut self, class_name: impl Into<String>, factory: F) -> Self
    where
        F: Fn(&VeniceProperties) -> VeniceResult<Arc<dyn VenicePartitioner>>
            + Send
            + Sync
            + 'static,
    {
        self.partitioner_factories
            .insert(class_name.into(), Arc::new(factory));
        self
    }

    // Routing configuration methods

    /// Set the client routing strategy type
    ///
    /// **Java method**: `setClientRoutingStrategyType(ClientRoutingStrategyType clientRoutingStrategyType)`
    /// (ClientConfig.ClientConfigBuilder.java line 512-515)
    ///
    /// Determines the high-level routing strategy:
    /// - `LeastLoaded` (default, as in Java): Use least-loaded routing based on pending requests
    /// - `HelixAssisted`: Use Helix group-aware routing
    ///
    /// # Arguments
    ///
    /// * `strategy_type` - The routing strategy type to use
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::config::ClientConfigBuilder;
    /// use venice_client::meta::ClientRoutingStrategyType;
    ///
    /// let config = ClientConfigBuilder::new()
    ///     .store_name("my_store")
    ///     .client_routing_strategy_type(ClientRoutingStrategyType::HelixAssisted)
    ///     .build()
    ///     .expect("Failed to build config");
    /// ```
    pub fn client_routing_strategy_type(
        mut self,
        strategy_type: ClientRoutingStrategyType,
    ) -> Self {
        self.client_routing_strategy_type = Some(strategy_type);
        self
    }

    /// Choose how `HelixAssisted` routing picks a Helix group for a request: `true` for a group
    /// with low recent multi-key latency, avoiding the original request's group on a retry, or
    /// `false` for round-robin across groups. Defaults to `true`, as in Java. With `LeastLoaded`
    /// routing the setting is not read.
    ///
    /// **Java**: `setEnableLeastLoadedRoutingStrategyForHelixGroupRouting`
    /// (`HelixLeastLoadedGroupRoutingStrategy`)
    pub fn least_loaded_routing_strategy_for_helix_group_routing(mut self, enabled: bool) -> Self {
        self.least_loaded_routing_strategy_for_helix_group_routing = Some(enabled);
        self
    }

    // Load controller configuration methods

    /// Enable per-instance load shedding, which throttles traffic to a replica that reports
    /// itself overloaded.
    pub fn load_controller_enabled(mut self, enabled: bool) -> Self {
        self.load_controller_enabled = Some(enabled);
        self
    }

    pub fn load_controller_window_size_secs(mut self, secs: u64) -> Self {
        self.load_controller_window_size_secs = Some(secs);
        self
    }

    pub fn load_controller_rejection_ratio_update_interval_secs(mut self, secs: u64) -> Self {
        self.load_controller_rejection_ratio_update_interval_secs = Some(secs);
        self
    }

    pub fn load_controller_max_rejection_ratio(mut self, ratio: f64) -> Self {
        self.load_controller_max_rejection_ratio = Some(ratio);
        self
    }

    pub fn load_controller_accept_multiplier(mut self, multiplier: f64) -> Self {
        self.load_controller_accept_multiplier = Some(multiplier);
        self
    }

    /// Enable or disable the store-level load controller. Off by default, as in Java.
    ///
    /// When enabled, every `429` the servers return because the store is over its read quota
    /// raises the share of later reads the client fails locally with
    /// [`VeniceError::RateExceeded`](crate::error::VeniceError::RateExceeded), before they reach a
    /// server. Other outcomes, success or failure, lower it. The controller sits in front of
    /// long-tail retry, so a read is admitted or shed once, however many attempts the retry then
    /// makes. This is separate from the per-instance
    /// controller, [`load_controller_enabled`](Self::load_controller_enabled), which reacts to a
    /// replica answering `529`.
    ///
    /// **Java**: `setStoreLoadControllerEnabled` (`LoadControlledAvroGenericStoreClient`)
    pub fn store_load_controller_enabled(mut self, enabled: bool) -> Self {
        self.store_load_controller_enabled = Some(enabled);
        self
    }

    /// Set the store load controller window size. Java takes whole seconds, so `build()` rejects a
    /// fraction of a second while the controller is enabled.
    pub fn store_load_controller_window_size(mut self, window_size: Duration) -> Self {
        self.store_load_controller_window_size = Some(window_size);
        self
    }

    /// Set the store load controller window size in seconds
    pub fn store_load_controller_window_size_secs(mut self, seconds: u64) -> Self {
        self.store_load_controller_window_size = Some(Duration::from_secs(seconds));
        self
    }

    /// Set the store load controller rejection ratio update interval. Java takes whole seconds, so
    /// `build()` rejects a fraction of a second while the controller is enabled.
    pub fn store_load_controller_rejection_ratio_update_interval(
        mut self,
        interval: Duration,
    ) -> Self {
        self.store_load_controller_rejection_ratio_update_interval = Some(interval);
        self
    }

    /// Set the store load controller rejection ratio update interval in seconds
    pub fn store_load_controller_rejection_ratio_update_interval_secs(
        mut self,
        seconds: u64,
    ) -> Self {
        self.store_load_controller_rejection_ratio_update_interval =
            Some(Duration::from_secs(seconds));
        self
    }

    /// Set the store load controller maximum rejection ratio (0.0 to 1.0)
    pub fn store_load_controller_max_rejection_ratio(mut self, ratio: f64) -> Self {
        self.store_load_controller_max_rejection_ratio = Some(ratio);
        self
    }

    /// Set the store load controller accept multiplier
    pub fn store_load_controller_accept_multiplier(mut self, multiplier: f64) -> Self {
        self.store_load_controller_accept_multiplier = Some(multiplier);
        self
    }

    // Health monitoring configuration methods

    /// Set the default timeout for routing requests
    pub fn routing_request_default_timeout(mut self, timeout: Duration) -> Self {
        self.routing_request_default_timeout = Some(timeout);
        self
    }

    /// Set the default timeout for routing requests in milliseconds
    pub fn routing_request_default_timeout_millis(mut self, millis: u64) -> Self {
        self.routing_request_default_timeout = Some(Duration::from_millis(millis));
        self
    }

    /// Set the threshold for blocking instance based on pending request count
    pub fn routing_pending_request_counter_instance_block_threshold(
        mut self,
        threshold: u32,
    ) -> Self {
        self.routing_pending_request_counter_instance_block_threshold = Some(threshold);
        self
    }

    /// Set the delay before resetting timed-out request counter
    pub fn routing_timed_out_request_counter_reset_delay(mut self, delay: Duration) -> Self {
        self.routing_timed_out_request_counter_reset_delay = Some(delay);
        self
    }

    /// Set the delay before resetting timed-out request counter in milliseconds
    pub fn routing_timed_out_request_counter_reset_delay_millis(mut self, millis: u64) -> Self {
        self.routing_timed_out_request_counter_reset_delay = Some(Duration::from_millis(millis));
        self
    }

    /// Set the heartbeat interval. It is kept in whole seconds, and `build()` rejects an interval
    /// below one second.
    pub fn heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = Some(interval);
        self
    }

    /// Set the heartbeat interval in seconds. `build()` rejects zero.
    pub fn heartbeat_interval_secs(mut self, seconds: u64) -> Self {
        self.heartbeat_interval = Some(Duration::from_secs(seconds));
        self
    }

    /// Set the heartbeat request timeout
    pub fn heartbeat_request_timeout(mut self, timeout: Duration) -> Self {
        self.heartbeat_request_timeout = Some(timeout);
        self
    }

    /// Set the heartbeat request timeout in milliseconds
    pub fn heartbeat_request_timeout_millis(mut self, millis: u64) -> Self {
        self.heartbeat_request_timeout = Some(Duration::from_millis(millis));
        self
    }

    /// Set the per-request HTTP timeout applied to all GET and POST calls by the
    /// [`HyperHttpClient`] the builder constructs. `build()` rejects zero. Ignored if an
    /// `http_client` is supplied, which keeps its own timeout.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    /// Set the per-request HTTP timeout in milliseconds. See [`request_timeout`](Self::request_timeout).
    pub fn request_timeout_millis(mut self, millis: u64) -> Self {
        self.request_timeout = Some(Duration::from_millis(millis));
        self
    }

    /// Set the GET-client pool size used when the builder constructs the
    /// underlying [`HyperHttpClient`]. Defaults to
    /// [`DEFAULT_GET_CLIENT_POOL_SIZE`]. Ignored if an `http_client` is
    /// supplied explicitly.
    pub fn get_client_pool_size(mut self, size: usize) -> Self {
        self.get_client_pool_size = Some(size);
        self
    }

    /// Set the POST-client pool size used when the builder constructs the
    /// underlying [`HyperHttpClient`]. Defaults to
    /// [`DEFAULT_POST_CLIENT_POOL_SIZE`]. Ignored if an `http_client` is
    /// supplied explicitly.
    pub fn post_client_pool_size(mut self, size: usize) -> Self {
        self.post_client_pool_size = Some(size);
        self
    }

    /// Set the HTTP version the builder's [`HyperHttpClient`] speaks. Defaults
    /// to [`HttpProtocol::Auto`]: HTTP/2 when a TLS server negotiates it,
    /// HTTP/1.1 otherwise, including over plaintext. Ignored if an
    /// `http_client` is supplied explicitly.
    pub fn http_protocol(mut self, protocol: HttpProtocol) -> Self {
        self.http_protocol = Some(protocol);
        self
    }

    /// Set how many idle HTTP/1.1 connections each pool entry of the builder's
    /// [`HyperHttpClient`] keeps per server; connections beyond it are closed
    /// once their request completes. Must be at least 1, and should be at
    /// least the number of requests an entry carries to one server at once,
    /// or requests keep opening new connections. Defaults to
    /// [`DEFAULT_HTTP1_MAX_IDLE_CONNECTIONS_PER_HOST`]. Has no effect on
    /// HTTP/2 connections. Ignored if an `http_client` is supplied explicitly.
    pub fn http1_max_idle_connections_per_host(mut self, max_idle: usize) -> Self {
        self.http1_max_idle_connections_per_host = Some(max_idle);
        self
    }

    /// Set the most bytes one response body may hold in the builder's
    /// [`HyperHttpClient`]; a larger body fails its request with a transport
    /// error. Must be greater than zero. Defaults to
    /// [`DEFAULT_MAX_RESPONSE_SIZE`]. Ignored if an `http_client` is supplied
    /// explicitly.
    ///
    /// **Java**: the `http.maxResponseSize` of the R2 client passed to
    /// `setR2Client`.
    pub fn max_response_size(mut self, bytes: usize) -> Self {
        self.max_response_size = Some(bytes);
        self
    }

    // Metrics configuration methods

    /// Set how metric names and attribute keys are written. Defaults to
    /// [`MetricNamingFormat::Snake`] (`venice.fast_client.call_count`).
    ///
    /// The format applies to every metric the client records. Attribute values
    /// are not transformed.
    pub fn metric_naming_format(mut self, format: MetricNamingFormat) -> Self {
        self.metric_naming_format = Some(format);
        self
    }

    /// Set the name of the OpenTelemetry meter (instrumentation scope) the
    /// client records into. Defaults to [`DEFAULT_METER_NAME`] in the
    /// [`metric_naming_format`](Self::metric_naming_format), as Java names its
    /// meter: `venice.fastClient` in camel case. Must not be empty.
    pub fn meter_name(mut self, name: impl Into<String>) -> Self {
        self.meter_name = Some(name.into());
        self
    }

    /// Record this client's metrics through `provider` rather than the global OpenTelemetry
    /// provider. The client still uses the configured [`meter_name`](Self::meter_name).
    ///
    /// **Java**: `ClientConfigBuilder.setMetricsRepository`.
    pub fn meter_provider(
        mut self,
        provider: impl opentelemetry::metrics::MeterProvider + Send + Sync + 'static,
    ) -> Self {
        self.meter_factory = Some(Arc::new(move |name| provider.meter(name)));
        self
    }

    /// Whether to leave out the per-replica `route.*` metrics (call count, call time, pending
    /// request count and rejection ratio, one series per server). They are off by default, as in
    /// Java, since a series per replica grows with the cluster. Pass `false` to record them.
    ///
    /// **Java**: `setDisableRouteMetrics`, `true` by default
    pub fn disable_route_metrics(mut self, disable: bool) -> Self {
        self.disable_route_metrics = Some(disable);
        self
    }

    /// Build the ClientConfig
    ///
    /// This method validates all required fields and returns a Result with either
    /// the constructed ClientConfig or a ConfigError.
    pub fn build(self) -> Result<ClientConfig, ConfigError> {
        // Validate required fields
        let store_name = self
            .store_name
            .ok_or_else(|| ConfigError::MissingField("store_name".to_string()))?;

        let metric_naming_format = self.metric_naming_format.unwrap_or_default();
        // Java names its meter in the naming format (VeniceOpenTelemetryMetricsRepository.java:105).
        let meter_name = self
            .meter_name
            .unwrap_or_else(|| metric_naming_format.transform(DEFAULT_METER_NAME));
        if meter_name.is_empty() {
            return Err(ConfigError::InvalidConfig(
                "meter_name must not be empty".to_string(),
            ));
        }

        // Validate both controllers' rejection ceilings. The computed ratio is clamped to this
        // value and the ratio is published as a metric, so a value outside 0..=1 is not a tuning
        // choice but a number the controller cannot act on: the clamp would pin the ratio outside
        // the probability it is compared against. Note that both endpoints are meaningful and so
        // accepted: 0.0 sheds nothing, and 1.0 imposes no ceiling below the ratio the
        // controller can actually reach, since dividing by `requests + 1` keeps it strictly
        // below 1.
        for (name, enabled, ratio) in [
            (
                "load_controller_max_rejection_ratio",
                self.load_controller_enabled.unwrap_or(false),
                self.load_controller_max_rejection_ratio,
            ),
            (
                "store_load_controller_max_rejection_ratio",
                self.store_load_controller_enabled.unwrap_or(false),
                self.store_load_controller_max_rejection_ratio,
            ),
        ] {
            if let Some(ratio) = ratio
                && enabled
                && !(0.0..=1.0).contains(&ratio)
            {
                return Err(ConfigError::InvalidConfig(format!(
                    "{name} must be between 0.0 and 1.0, got {ratio}"
                )));
            }
        }

        // The accept multiplier is subtracted from the request count, so a negative one turns
        // accepts into evidence of overload: a replica answering 200s would accumulate a rising
        // ratio and be shed for being healthy. A non-finite one poisons the ratio outright.
        for (name, enabled, multiplier) in [
            (
                "load_controller_accept_multiplier",
                self.load_controller_enabled.unwrap_or(false),
                self.load_controller_accept_multiplier,
            ),
            (
                "store_load_controller_accept_multiplier",
                self.store_load_controller_enabled.unwrap_or(false),
                self.store_load_controller_accept_multiplier,
            ),
        ] {
            if let Some(multiplier) = multiplier
                && enabled
                && !(multiplier.is_finite() && multiplier >= 0.0)
            {
                return Err(ConfigError::InvalidConfig(format!(
                    "{name} must be finite and non-negative, got {multiplier}"
                )));
            }
        }

        // Build InstanceHealthMonitorConfig from builder fields as the single source
        // of truth for health monitoring defaults. ClientConfig fields are derived from
        // this config, eliminating duplicated default resolution.
        // Java: InstanceHealthMonitorConfig.builder().setClient(monitorClient).build()
        // (ClientConfig.java lines 250-257)
        // A malformed range-based threshold would otherwise be discovered lazily and silently
        // switch long-tail retry off. Java throws from the retry client's constructor instead,
        // which parses both ranges and which `ClientFactory` builds when any of the three retry
        // flags is set (ClientFactory.java lines 113-115), so either flag checks both ranges.
        let any_retry = self.long_tail_retry_enabled_for_single_get.unwrap_or(true)
            || self.long_tail_retry_enabled_for_batch_get.unwrap_or(true)
            || self.long_tail_retry_enabled_for_compute.unwrap_or(false);
        for (label, enabled, spec) in [
            (
                "batch-get",
                // A positive flat threshold wins, and the range spec is then never parsed. The
                // flat threshold defaults to zero, as in Java, which hands batch-get over to the
                // range spec.
                any_retry
                    && self
                        .long_tail_retry_threshold_for_batch_get
                        .is_none_or(|d| d.is_zero()),
                self.long_tail_range_based_retry_threshold_for_batch_get
                    .as_deref(),
            ),
            (
                "compute",
                any_retry,
                self.long_tail_range_based_retry_threshold_for_compute
                    .as_deref(),
            ),
        ] {
            if let Some(spec) = spec.filter(|_| enabled)
                && let Err(e) =
                    crate::client::retriable_client::validate_range_based_retry_threshold(spec)
            {
                return Err(ConfigError::InvalidConfig(format!(
                    "invalid {label} range-based retry threshold {spec:?}: {e}"
                )));
            }
        }

        // Java checks the budget share when the config is built (ClientConfig.java lines 288-290).
        // A NaN passes Java's comparisons and silently turns the budget off; it is rejected here.
        if let Some(percentage) = self.retry_budget_percentage
            && !(percentage.is_finite() && (0.0..=1.0).contains(&percentage))
        {
            return Err(ConfigError::InvalidConfig(format!(
                "retry_budget_percentage must be between 0.0 and 1.0, got {percentage}"
            )));
        }

        // Java rejects a threshold that is not positive while single-get retry is enabled
        // (ClientConfig.java lines 218-224). A zero threshold would retry every single get at once.
        if self.long_tail_retry_enabled_for_single_get.unwrap_or(true)
            && self
                .long_tail_retry_threshold_for_single_get
                .is_some_and(|d| d.is_zero())
        {
            return Err(ConfigError::InvalidConfig(
                "long_tail_retry_threshold_for_single_get must be positive while single-get \
                 long-tail retry is enabled"
                    .to_string(),
            ));
        }

        // Every request through the HTTP client the builder makes would time out at once.
        if self.http_client.is_none() && self.request_timeout.is_some_and(|d| d.is_zero()) {
            return Err(ConfigError::InvalidConfig(
                "request_timeout must be positive".to_string(),
            ));
        }

        // Java takes the store load controller's window and interval in whole seconds. A fraction
        // would be dropped below, so a 500 ms interval would turn into zero.
        if self.store_load_controller_enabled.unwrap_or(false) {
            for (name, value) in [
                (
                    "store_load_controller_window_size",
                    self.store_load_controller_window_size,
                ),
                (
                    "store_load_controller_rejection_ratio_update_interval",
                    self.store_load_controller_rejection_ratio_update_interval,
                ),
            ] {
                if let Some(value) = value
                    && value.subsec_nanos() != 0
                {
                    return Err(ConfigError::InvalidConfig(format!(
                        "{name} must be a whole number of seconds, got {value:?}"
                    )));
                }
            }
        }

        // Java's `LoadController` constructor throws when the update interval is not smaller than
        // the window, but it only constructs one when the feature is enabled — so a deployment
        // running with shedding off must not fail to build on a stale value it never reads.
        for (label, enabled, window, interval) in [
            (
                "loadController",
                self.load_controller_enabled.unwrap_or(false),
                self.load_controller_window_size_secs,
                self.load_controller_rejection_ratio_update_interval_secs,
            ),
            (
                "storeLoadController",
                self.store_load_controller_enabled.unwrap_or(false),
                self.store_load_controller_window_size.map(|d| d.as_secs()),
                self.store_load_controller_rejection_ratio_update_interval
                    .map(|d| d.as_secs()),
            ),
        ] {
            if !enabled {
                continue;
            }
            let window = window.unwrap_or(
                crate::meta::instance_health_monitor_config::DEFAULT_LOAD_CONTROLLER_WINDOW_SIZE_SECS,
            );
            let interval = interval.unwrap_or(
                crate::meta::instance_health_monitor_config::DEFAULT_LOAD_CONTROLLER_REJECTION_RATIO_UPDATE_INTERVAL_SECS,
            );
            if interval >= window {
                return Err(ConfigError::InvalidConfig(format!(
                    "{label} rejection ratio update interval ({interval}s) must be less than the \
                     window size ({window}s)"
                )));
            }
        }

        // The value checks above run first, so a bad value is still reported as such.
        if let Some(message) =
            unsupported_setting(self.vson_store.unwrap_or(false), self.har_clusters.as_ref())
        {
            return Err(ConfigError::InvalidConfig(message));
        }
        if self
            .partitioner_factories
            .contains_key(DEFAULT_PARTITIONER_CLASS)
        {
            return Err(ConfigError::InvalidConfig(format!(
                "partitioner_factory cannot replace the built-in {DEFAULT_PARTITIONER_CLASS}"
            )));
        }

        // Both intervals are kept in whole seconds. The heartbeat loop ticks on a
        // `tokio::time::interval`, which panics on a zero period, and the metadata refresh loop
        // would fetch metadata continuously, so anything below one second fails here instead.
        for (name, interval) in [
            ("heartbeat_interval", self.heartbeat_interval),
            ("metadata_refresh_interval", self.metadata_refresh_interval),
        ] {
            if let Some(interval) = interval
                && interval < Duration::from_secs(1)
            {
                return Err(ConfigError::InvalidConfig(format!(
                    "{name} must be at least one second, got {interval:?}"
                )));
            }
        }

        let defaults = InstanceHealthMonitorConfig::default();
        let monitor_config = InstanceHealthMonitorConfig {
            routing_request_default_timeout_ms: self
                .routing_request_default_timeout
                .map(|d| d.as_millis() as u64)
                .unwrap_or(defaults.routing_request_default_timeout_ms),
            routing_timed_out_request_counter_reset_delay_ms: self
                .routing_timed_out_request_counter_reset_delay
                .map(|d| d.as_millis() as u64)
                .unwrap_or(defaults.routing_timed_out_request_counter_reset_delay_ms),
            routing_pending_request_counter_instance_block_threshold: self
                .routing_pending_request_counter_instance_block_threshold
                .unwrap_or(defaults.routing_pending_request_counter_instance_block_threshold),
            heartbeat_interval_secs: self
                .heartbeat_interval
                .map(|d| d.as_secs())
                .unwrap_or(defaults.heartbeat_interval_secs),
            heartbeat_request_timeout_ms: self
                .heartbeat_request_timeout
                .map(|d| d.as_millis() as u64)
                .unwrap_or(defaults.heartbeat_request_timeout_ms),
            load_controller_enabled: self
                .load_controller_enabled
                .unwrap_or(defaults.load_controller_enabled),
            load_controller_window_size_secs: self
                .load_controller_window_size_secs
                .unwrap_or(defaults.load_controller_window_size_secs),
            load_controller_rejection_ratio_update_interval_secs: self
                .load_controller_rejection_ratio_update_interval_secs
                .unwrap_or(defaults.load_controller_rejection_ratio_update_interval_secs),
            load_controller_max_rejection_ratio: self
                .load_controller_max_rejection_ratio
                .unwrap_or(defaults.load_controller_max_rejection_ratio),
            load_controller_accept_multiplier: self
                .load_controller_accept_multiplier
                .unwrap_or(defaults.load_controller_accept_multiplier),
        };

        let request_timeout = self.request_timeout.unwrap_or(DEFAULT_REQUEST_TIMEOUT);

        let get_client_pool_size = self
            .get_client_pool_size
            .unwrap_or(DEFAULT_GET_CLIENT_POOL_SIZE);
        let post_client_pool_size = self
            .post_client_pool_size
            .unwrap_or(DEFAULT_POST_CLIENT_POOL_SIZE);
        let http_protocol = self.http_protocol.unwrap_or_default();
        let http1_max_idle_connections_per_host = self
            .http1_max_idle_connections_per_host
            .unwrap_or(DEFAULT_HTTP1_MAX_IDLE_CONNECTIONS_PER_HOST);
        let max_response_size = self.max_response_size.unwrap_or(DEFAULT_MAX_RESPONSE_SIZE);

        // Resolve the shared HTTP client once — used for Venice storage calls, InstanceHealthMonitor
        // and exposed on ClientConfig for connection warmup, etc.
        let (http_client, tls_config, http_middleware) = match self.http_client {
            Some(client) => (client, None, None),
            None => {
                let client = HyperHttpClient::with_options(HttpClientOptions {
                    tls_config: self.tls_config.clone(),
                    request_timeout,
                    get_pool_size: get_client_pool_size,
                    post_pool_size: post_client_pool_size,
                    protocol: http_protocol,
                    http1_max_idle_connections_per_host,
                    max_response_size,
                    middleware: self.http_middleware.clone(),
                })
                .map_err(|e| {
                    ConfigError::InvalidConfig(format!("Failed to create HTTP client: {e}"))
                })?;
                (Arc::new(client), self.tls_config, self.http_middleware)
            }
        };

        let batch_get_retry_range_explicit = self
            .long_tail_range_based_retry_threshold_for_batch_get
            .is_some();
        let compute_retry_range_explicit = self
            .long_tail_range_based_retry_threshold_for_compute
            .is_some();

        Ok(ClientConfig {
            store_name,
            metadata_refresh_interval: self
                .metadata_refresh_interval
                .unwrap_or_else(|| Duration::from_secs(DEFAULT_REFRESH_INTERVAL_SECS)),
            vson_store: self.vson_store.unwrap_or(false),

            long_tail_retry_threshold_for_single_get: self
                .long_tail_retry_threshold_for_single_get
                .unwrap_or_else(|| Duration::from_micros(1000)),
            // Zero, as in Java: batch-get then takes its threshold from the range spec below.
            long_tail_retry_threshold_for_batch_get: self
                .long_tail_retry_threshold_for_batch_get
                .unwrap_or(Duration::ZERO),
            long_tail_retry_enabled_for_single_get: self
                .long_tail_retry_enabled_for_single_get
                .unwrap_or(true),
            long_tail_retry_enabled_for_batch_get: self
                .long_tail_retry_enabled_for_batch_get
                .unwrap_or(true),
            long_tail_retry_budget_enforcement_window_ms: self
                .long_tail_retry_budget_enforcement_window_ms
                .unwrap_or(DEFAULT_LONG_TAIL_RETRY_BUDGET_ENFORCEMENT_WINDOW_MS),
            retry_budget_percentage: self
                .retry_budget_percentage
                .unwrap_or(DEFAULT_RETRY_BUDGET_PERCENTAGE),
            long_tail_range_based_retry_threshold_for_batch_get: self
                .long_tail_range_based_retry_threshold_for_batch_get
                .unwrap_or_else(|| {
                    DEFAULT_LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_BATCH_GET.to_string()
                }),
            long_tail_range_based_retry_threshold_for_compute: self
                .long_tail_range_based_retry_threshold_for_compute
                .unwrap_or_else(|| {
                    DEFAULT_LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_COMPUTE.to_string()
                }),
            batch_get_retry_range_explicit,
            compute_retry_range_explicit,
            long_tail_retry_enabled_for_compute: self
                .long_tail_retry_enabled_for_compute
                .unwrap_or(false),
            projection_field_validation_enabled: self
                .projection_field_validation_enabled
                .unwrap_or(true),

            cluster_discovery_d2_service: self
                .cluster_discovery_d2_service
                .unwrap_or_else(|| DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME.to_string()),
            service_transport_factory: self.service_transport_factory,
            execution_context_provider: self.execution_context_provider,
            http_client,
            tls_config,
            http_middleware,
            metadata_extension_factory: self.metadata_extension_factory,

            store_metadata_fetch_mode: self
                .store_metadata_fetch_mode
                .unwrap_or(StoreMetadataFetchMode::ServerBased),
            is_metadata_conn_warmup_enabled: self.is_metadata_conn_warmup_enabled.unwrap_or(true),
            metadata_conn_warmup_timeout: self
                .metadata_conn_warmup_timeout
                .unwrap_or(crate::config::client_config::DEFAULT_CONN_WARMUP_TIMEOUT),

            har_clusters: self.har_clusters.unwrap_or_default(),
            partitioner_factories: self.partitioner_factories,

            client_routing_strategy_type: self.client_routing_strategy_type.unwrap_or_default(), // LeastLoaded, as in Java

            least_loaded_routing_strategy_for_helix_group_routing: self
                .least_loaded_routing_strategy_for_helix_group_routing
                .unwrap_or(true), // As in Java: HelixAssisted picks the group by latency

            store_load_controller_enabled: self.store_load_controller_enabled.unwrap_or(false),
            // Resolved from the same constants the interval-versus-window validation above reads,
            // so the value that is checked is the value that runs.
            store_load_controller_window_size: self
                .store_load_controller_window_size
                .unwrap_or_else(|| {
                    Duration::from_secs(
                        crate::meta::instance_health_monitor_config::DEFAULT_LOAD_CONTROLLER_WINDOW_SIZE_SECS,
                    )
                }),
            store_load_controller_rejection_ratio_update_interval: self
                .store_load_controller_rejection_ratio_update_interval
                .unwrap_or_else(|| {
                    Duration::from_secs(
                        crate::meta::instance_health_monitor_config::DEFAULT_LOAD_CONTROLLER_REJECTION_RATIO_UPDATE_INTERVAL_SECS,
                    )
                }),
            store_load_controller_max_rejection_ratio: self
                .store_load_controller_max_rejection_ratio
                .unwrap_or(
                    crate::meta::instance_health_monitor_config::DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO,
                ),
            store_load_controller_accept_multiplier: self
                .store_load_controller_accept_multiplier
                .unwrap_or(
                    crate::meta::instance_health_monitor_config::DEFAULT_LOAD_CONTROLLER_ACCEPT_MULTIPLIER,
                ),

            instance_health_monitor_config: monitor_config,
            request_timeout,
            get_client_pool_size,
            post_client_pool_size,
            http_protocol,
            http1_max_idle_connections_per_host,
            max_response_size,
            metric_naming_format,
            meter_name,
            meter_factory: self.meter_factory,
            disable_route_metrics: self.disable_route_metrics.unwrap_or(true),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builder_missing_required_field() {
        let result = ClientConfigBuilder::new().build();
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ConfigError::MissingField(_)));
    }

    #[test]
    fn test_builder_with_all_defaults() {
        let config = ClientConfig::test_builder()
            .build()
            .expect("Failed to build config");

        assert_eq!(config.store_name, "test_store");
        assert_eq!(config.metadata_refresh_interval, Duration::from_secs(60));
        assert!(!config.vson_store);
    }

    #[test]
    fn test_builder_metric_naming() {
        let config = ClientConfig::test_builder()
            .metric_naming_format(MetricNamingFormat::Pascal)
            .meter_name("my-meter")
            .build()
            .expect("Failed to build config");
        assert_eq!(config.metric_naming_format(), MetricNamingFormat::Pascal);
        assert_eq!(config.meter_name(), "my-meter");

        // Without a meter name of its own, the meter is named in the naming format, as Java
        // names it (VeniceOpenTelemetryMetricsRepository.java:105).
        for (format, expected) in [
            (MetricNamingFormat::Snake, "venice.fast_client"),
            (MetricNamingFormat::Camel, "venice.fastClient"),
            (MetricNamingFormat::Pascal, "Venice.FastClient"),
        ] {
            let config = ClientConfig::test_builder()
                .metric_naming_format(format)
                .build()
                .expect("Failed to build config");
            assert_eq!(config.meter_name(), expected, "{format:?}");
        }

        let result = ClientConfig::test_builder().meter_name("").build();
        assert!(
            matches!(result, Err(ConfigError::InvalidConfig(ref msg)) if msg.contains("meter_name")),
            "an empty meter name is rejected, got {result:?}"
        );
    }

    #[test]
    fn test_builder_with_custom_values() {
        let config = ClientConfig::test_builder()
            .metadata_refresh_interval_secs(120)
            .long_tail_retry_enabled_for_single_get(false)
            .store_load_controller_max_rejection_ratio(0.8)
            .max_response_size(1024)
            .build()
            .expect("Failed to build config");

        assert_eq!(config.store_name, "test_store");
        assert_eq!(config.metadata_refresh_interval, Duration::from_secs(120));
        assert!(!config.long_tail_retry_enabled_for_single_get);
        assert!(config.har_clusters.is_empty());
        assert_eq!(config.store_load_controller_max_rejection_ratio, 0.8);
        assert_eq!(config.max_response_size, 1024);

        // The size reaches the HTTP client the builder makes, which rejects zero.
        let result = ClientConfig::test_builder().max_response_size(0).build();
        assert!(
            matches!(result, Err(ConfigError::InvalidConfig(ref m)) if m.contains("max_response_size")),
            "{result:?}"
        );
    }

    /// An out-of-range ceiling is rejected when the store-level controller is enabled.
    #[test]
    fn test_builder_invalid_rejection_ratio() {
        let result = ClientConfig::test_builder()
            .store_load_controller_enabled(true)
            .store_load_controller_max_rejection_ratio(1.5)
            .build();

        assert!(
            matches!(result, Err(ConfigError::InvalidConfig(ref m)) if m.contains("store_load_controller_max_rejection_ratio")),
            "{result:?}"
        );
    }

    /// The Java client switches to `HelixAssisted` routing for the clusters in `harClusters`.
    /// This client does not, so a non-empty set fails the build instead of being ignored.
    #[test]
    fn test_non_empty_har_clusters_are_rejected() {
        let set: HashSet<String> = ["cluster1".to_string()].into_iter().collect();
        for builder in [
            ClientConfig::test_builder().har_clusters(set),
            ClientConfig::test_builder().har_clusters_from_string("cluster1, cluster2"),
            ClientConfig::test_builder().har_clusters_from_string("  cluster1  ,  ,  "),
        ] {
            let err = builder
                .build()
                .expect_err("a non-empty har_clusters must be rejected");
            assert!(
                matches!(err, ConfigError::InvalidConfig(ref m) if m.contains("har_clusters")),
                "{err:?}"
            );
        }
    }

    #[test]
    fn test_duration_helpers() {
        let config = ClientConfig::test_builder()
            .metadata_refresh_interval_secs(90)
            .long_tail_retry_threshold_for_single_get_micros(2000)
            .routing_request_default_timeout_millis(500)
            .heartbeat_interval_secs(45)
            .build()
            .expect("Failed to build config");

        assert_eq!(config.metadata_refresh_interval, Duration::from_secs(90));
        assert_eq!(
            config.long_tail_retry_threshold_for_single_get,
            Duration::from_micros(2000)
        );
        assert_eq!(
            config
                .instance_health_monitor_config
                .routing_request_default_timeout_ms,
            500
        );
        assert_eq!(
            config
                .instance_health_monitor_config
                .heartbeat_interval_secs,
            45
        );
    }

    #[test]
    fn test_har_clusters_from_empty_string() {
        for clusters in ["", "  ,  ,  "] {
            let config = ClientConfig::test_builder()
                .har_clusters_from_string(clusters)
                .build()
                .expect("an empty har_clusters is accepted");
            assert!(config.har_clusters.is_empty(), "{clusters:?}");
        }
        let config = ClientConfig::test_builder()
            .har_clusters(HashSet::new())
            .build()
            .expect("an empty har_clusters is accepted");
        assert!(config.har_clusters.is_empty());
    }

    #[test]
    fn test_load_controller_window_size_methods() {
        let config = ClientConfig::test_builder()
            .store_load_controller_window_size_secs(120)
            .build()
            .expect("Failed to build config");

        assert_eq!(
            config.store_load_controller_window_size,
            Duration::from_secs(120)
        );
    }

    #[test]
    fn test_load_controller_rejection_ratio_update_interval() {
        let config = ClientConfig::test_builder()
            .store_load_controller_rejection_ratio_update_interval_secs(5)
            .build()
            .expect("Failed to build config");

        assert_eq!(
            config.store_load_controller_rejection_ratio_update_interval,
            Duration::from_secs(5)
        );
    }

    #[test]
    fn test_routing_counter_and_timeout_methods() {
        let config = ClientConfig::test_builder()
            .routing_pending_request_counter_instance_block_threshold(100)
            .routing_timed_out_request_counter_reset_delay_millis(5000)
            .build()
            .expect("Failed to build config");

        assert_eq!(
            config
                .instance_health_monitor_config
                .routing_pending_request_counter_instance_block_threshold,
            100
        );
        assert_eq!(
            config
                .instance_health_monitor_config
                .routing_timed_out_request_counter_reset_delay_ms,
            5000
        );
    }

    #[test]
    fn test_heartbeat_timeout_methods() {
        let config = ClientConfig::test_builder()
            .heartbeat_request_timeout_millis(5000)
            .build()
            .expect("Failed to build config");

        assert_eq!(
            config
                .instance_health_monitor_config
                .heartbeat_request_timeout_ms,
            5000
        );
    }

    #[test]
    fn test_unsupported_settings_are_rejected() {
        let err = ClientConfig::test_builder()
            .vson_store(true)
            .build()
            .expect_err("VSON stores are not supported");
        assert!(
            matches!(err, ConfigError::InvalidConfig(ref m) if m.contains("vson_store")),
            "{err:?}"
        );
    }

    /// Least-loaded group selection builds with either routing strategy; `LeastLoaded` routing
    /// never reads it.
    #[test]
    fn test_least_loaded_helix_group_routing_builds() {
        for routing in [
            ClientRoutingStrategyType::HelixAssisted,
            ClientRoutingStrategyType::LeastLoaded,
        ] {
            let config = ClientConfig::test_builder()
                .client_routing_strategy_type(routing)
                .least_loaded_routing_strategy_for_helix_group_routing(true)
                .build()
                .unwrap_or_else(|e| panic!("{routing:?}: {e:?}"));
            assert!(config.least_loaded_routing_strategy_for_helix_group_routing);
        }
    }

    #[test]
    fn test_batch_get_retry_threshold_methods() {
        let config = ClientConfig::test_builder()
            .long_tail_retry_threshold_for_batch_get_micros(10000)
            .long_tail_retry_enabled_for_batch_get(false)
            .build()
            .expect("Failed to build config");

        assert_eq!(
            config.long_tail_retry_threshold_for_batch_get,
            Duration::from_micros(10000)
        );
        assert!(!config.long_tail_retry_enabled_for_batch_get);
    }

    #[test]
    fn test_all_routing_configuration_methods() {
        let config = ClientConfig::test_builder()
            .least_loaded_routing_strategy_for_helix_group_routing(false)
            .routing_request_default_timeout(Duration::from_millis(2000))
            .routing_timed_out_request_counter_reset_delay(Duration::from_millis(20000))
            .build()
            .expect("Failed to build config");

        assert!(!config.least_loaded_routing_strategy_for_helix_group_routing);
        assert_eq!(
            config
                .instance_health_monitor_config
                .routing_request_default_timeout_ms,
            2000
        );
        assert_eq!(
            config
                .instance_health_monitor_config
                .routing_timed_out_request_counter_reset_delay_ms,
            20000
        );
    }

    #[test]
    fn test_all_load_controller_methods() {
        let config = ClientConfig::test_builder()
            .store_load_controller_window_size(Duration::from_secs(60))
            .store_load_controller_rejection_ratio_update_interval(Duration::from_secs(10))
            .store_load_controller_max_rejection_ratio(0.85)
            .store_load_controller_accept_multiplier(3.0)
            .build()
            .expect("Failed to build config");

        assert!(!config.store_load_controller_enabled);
        assert_eq!(
            config.store_load_controller_window_size,
            Duration::from_secs(60)
        );
        assert_eq!(
            config.store_load_controller_rejection_ratio_update_interval,
            Duration::from_secs(10)
        );
        assert_eq!(config.store_load_controller_max_rejection_ratio, 0.85);
        assert_eq!(config.store_load_controller_accept_multiplier, 3.0);
    }

    #[test]
    fn test_all_heartbeat_methods() {
        let config = ClientConfig::test_builder()
            .heartbeat_interval(Duration::from_secs(60))
            .heartbeat_request_timeout(Duration::from_millis(15000))
            .build()
            .expect("Failed to build config");

        assert_eq!(
            config
                .instance_health_monitor_config
                .heartbeat_interval_secs,
            60
        );
        assert_eq!(
            config
                .instance_health_monitor_config
                .heartbeat_request_timeout_ms,
            15000
        );
    }

    /// Both intervals are kept in whole seconds. Below one second the heartbeat loop's
    /// `tokio::time::interval` panics on a zero period and the metadata refresh loop fetches
    /// continuously, so either is a build error instead.
    #[test]
    fn test_intervals_below_one_second_are_rejected() {
        type Set = fn(ClientConfigBuilder, Duration) -> ClientConfigBuilder;
        let settings: [(&str, Set); 2] = [
            (
                "heartbeat_interval",
                ClientConfigBuilder::heartbeat_interval,
            ),
            (
                "metadata_refresh_interval",
                ClientConfigBuilder::metadata_refresh_interval,
            ),
        ];
        for (name, set) in settings {
            for interval in [Duration::ZERO, Duration::from_millis(500)] {
                let err = set(ClientConfig::test_builder(), interval)
                    .build()
                    .expect_err("an interval below one second must be rejected");
                assert!(
                    matches!(err, ConfigError::InvalidConfig(ref m) if m.contains(name)),
                    "{name} {interval:?}: {err:?}"
                );
            }
        }

        let config = ClientConfig::test_builder()
            .heartbeat_interval_secs(1)
            .metadata_refresh_interval_secs(1)
            .build()
            .expect("one second is the shortest interval");
        assert_eq!(
            config
                .instance_health_monitor_config
                .heartbeat_interval_secs,
            1
        );
        assert_eq!(config.metadata_refresh_interval, Duration::from_secs(1));
    }

    #[test]
    fn test_metadata_refresh_interval_methods() {
        let config1 = ClientConfig::test_builder()
            .metadata_refresh_interval(Duration::from_secs(120))
            .build()
            .expect("Failed to build config");

        assert_eq!(config1.metadata_refresh_interval, Duration::from_secs(120));

        let config2 = ClientConfig::test_builder()
            .metadata_refresh_interval_secs(180)
            .build()
            .expect("Failed to build config");

        assert_eq!(config2.metadata_refresh_interval, Duration::from_secs(180));
    }

    #[test]
    fn test_single_get_retry_methods() {
        let config = ClientConfig::test_builder()
            .long_tail_retry_threshold_for_single_get(Duration::from_micros(3000))
            .long_tail_retry_enabled_for_single_get(false)
            .build()
            .expect("Failed to build config");

        assert_eq!(
            config.long_tail_retry_threshold_for_single_get,
            Duration::from_micros(3000)
        );
        assert!(!config.long_tail_retry_enabled_for_single_get);
    }

    #[test]
    fn test_cluster_discovery_d2_service_method() {
        let config = ClientConfig::test_builder()
            .cluster_discovery_d2_service("custom-discovery-service")
            .build()
            .expect("Failed to build config");

        assert_eq!(
            config.cluster_discovery_d2_service,
            "custom-discovery-service"
        );
    }

    #[test]
    fn test_is_metadata_conn_warmup_enabled_method() {
        let config = ClientConfig::test_builder()
            .is_metadata_conn_warmup_enabled(false)
            .build()
            .expect("Failed to build config");

        assert!(!config.is_metadata_conn_warmup_enabled);
    }

    #[test]
    fn test_config_error_display() {
        let err = ConfigError::MissingField("store_name".to_string());
        assert!(err.to_string().contains("store_name"));

        let err2 = ConfigError::InvalidConfig("Bad ratio".to_string());
        assert!(err2.to_string().contains("Bad ratio"));
    }

    #[test]
    fn test_builder_new_equals_default() {
        // Both should create equivalent builders
        let _builder1 = ClientConfigBuilder::new();
        let _builder2 = ClientConfigBuilder::default();
        // Can't compare directly but both should build successfully
    }

    #[test]
    fn test_rejection_ratio_at_exact_boundaries() {
        // Test exact 0.0
        let config = ClientConfig::test_builder()
            .store_load_controller_max_rejection_ratio(0.0)
            .build();
        assert!(config.is_ok());
        assert_eq!(
            config.unwrap().store_load_controller_max_rejection_ratio,
            0.0
        );

        // Test exact 1.0
        let config = ClientConfig::test_builder()
            .store_load_controller_max_rejection_ratio(1.0)
            .build();
        assert!(config.is_ok());
        assert_eq!(
            config.unwrap().store_load_controller_max_rejection_ratio,
            1.0
        );
    }

    #[test]
    fn test_all_default_values_comprehensive() {
        let config = ClientConfig::test_builder().build().unwrap();

        // Test all defaults
        assert_eq!(config.metadata_refresh_interval, Duration::from_secs(60));
        assert!(!config.vson_store);
        assert_eq!(
            config.long_tail_retry_threshold_for_single_get,
            Duration::from_micros(1000)
        );
        assert_eq!(
            config.long_tail_retry_threshold_for_batch_get,
            Duration::ZERO
        );
        assert!(config.long_tail_retry_enabled_for_single_get);
        assert!(config.long_tail_retry_enabled_for_batch_get);
        assert_eq!(
            config.cluster_discovery_d2_service,
            DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME
        );
        assert!(config.is_metadata_conn_warmup_enabled);
        assert_eq!(
            config.client_routing_strategy_type,
            ClientRoutingStrategyType::LeastLoaded
        );
        assert!(config.least_loaded_routing_strategy_for_helix_group_routing);
        assert!(!config.store_load_controller_enabled);
        assert_eq!(
            config.store_load_controller_window_size,
            Duration::from_secs(30)
        );
        assert_eq!(
            config.store_load_controller_rejection_ratio_update_interval,
            Duration::from_secs(3)
        );
        assert_eq!(config.store_load_controller_max_rejection_ratio, 0.9);
        assert_eq!(config.store_load_controller_accept_multiplier, 2.0);
        let monitor = &config.instance_health_monitor_config;
        assert_eq!(monitor.routing_request_default_timeout_ms, 1000);
        assert_eq!(
            monitor.routing_pending_request_counter_instance_block_threshold,
            50
        );
        assert_eq!(
            monitor.routing_timed_out_request_counter_reset_delay_ms,
            10000
        );
        assert_eq!(monitor.heartbeat_interval_secs, 30);
        assert_eq!(monitor.heartbeat_request_timeout_ms, 10000);
    }

    #[test]
    fn test_builder_with_explicit_http_client() {
        let client = Arc::new(HyperHttpClient::new_insecure());
        let client_ptr = Arc::as_ptr(&client);

        let config = ClientConfig::test_builder()
            .http_client(client)
            .build()
            .expect("Failed to build config");

        // The config should hold the same Arc we provided, not a newly created one.
        assert_eq!(Arc::as_ptr(&config.http_client), client_ptr);
    }

    #[test]
    fn test_builder_pool_sizes_default_and_override() {
        // Defaults flow through when the caller doesn't set them.
        let default_config = ClientConfig::test_builder().build().unwrap();
        assert_eq!(
            default_config.get_client_pool_size,
            DEFAULT_GET_CLIENT_POOL_SIZE
        );
        assert_eq!(
            default_config.post_client_pool_size,
            DEFAULT_POST_CLIENT_POOL_SIZE
        );

        // Custom values are stored on the resulting ClientConfig. Pick values
        // that differ from each other and from both defaults so a regression
        // that swaps the two arguments or substitutes a default fails this
        // test. The actual pool-vec sizing path is covered by
        // `test_hyper_http_client_new_honors_custom_pool_sizes` in
        // transport_client_tests.rs; here we only verify the builder field
        // flow into the resulting `ClientConfig`.
        let custom_config = ClientConfig::test_builder()
            .get_client_pool_size(8)
            .post_client_pool_size(2)
            .build()
            .unwrap();
        assert_eq!(custom_config.get_client_pool_size, 8);
        assert_eq!(custom_config.post_client_pool_size, 2);
    }
}
#[cfg(test)]
mod retry_threshold_validation_tests {
    use super::*;

    /// A malformed threshold fails the build, so long-tail retry cannot be silently absent on a
    /// client that asked for it. Batch-get retry is on and the flat threshold is zero by default,
    /// so leaving both unset reads the range spec just as setting them does.
    #[test]
    fn test_malformed_range_based_threshold_is_rejected() {
        for builder in [
            ClientConfig::test_builder(),
            ClientConfig::test_builder()
                .long_tail_retry_enabled_for_batch_get(true)
                .long_tail_retry_threshold_for_batch_get(Duration::ZERO),
        ] {
            let err = builder
                .long_tail_range_based_retry_threshold_for_batch_get("not-a-range")
                .build()
                .expect_err("a malformed threshold must fail the build");
            assert!(matches!(err, ConfigError::InvalidConfig(_)));
        }
    }

    /// A positive flat threshold takes precedence over the range spec, which is then never parsed,
    /// so a malformed spec alongside one must not fail the build.
    #[test]
    fn test_malformed_range_based_threshold_is_ignored_when_flat_threshold_wins() {
        ClientConfig::test_builder()
            .long_tail_retry_threshold_for_batch_get(Duration::from_millis(5))
            .long_tail_range_based_retry_threshold_for_batch_get("not-a-range")
            .build()
            .expect("a range spec the client never reads must not fail the build");
    }

    /// An empty spec parses to an empty map, which the client turns into "no range-based retry"
    /// -- long-tail retry silently off for a caller that enabled it. Java's parser throws on it.
    #[test]
    fn test_empty_range_based_threshold_is_rejected() {
        let err = ClientConfig::test_builder()
            .long_tail_retry_enabled_for_batch_get(true)
            .long_tail_retry_threshold_for_batch_get(Duration::ZERO)
            .long_tail_range_based_retry_threshold_for_batch_get("")
            .build()
            .expect_err("an empty threshold must fail the build");
        assert!(matches!(err, ConfigError::InvalidConfig(_)));

        let err = ClientConfig::test_builder()
            .long_tail_retry_enabled_for_compute(true)
            .long_tail_range_based_retry_threshold_for_compute("   ")
            .build()
            .expect_err("a whitespace-only threshold must fail the build");
        assert!(matches!(err, ConfigError::InvalidConfig(_)));
    }

    /// Any retry flag makes the client retry batch gets and compute, so it checks both ranges, as
    /// Java's retry client does, and only a client with every flag off leaves them unread.
    #[test]
    fn test_any_retry_flag_checks_both_ranges() {
        let only_single_get = || {
            ClientConfig::test_builder()
                .long_tail_retry_enabled_for_single_get(true)
                .long_tail_retry_enabled_for_batch_get(false)
                .long_tail_retry_enabled_for_compute(false)
        };
        for builder in [
            only_single_get().long_tail_range_based_retry_threshold_for_batch_get("not-a-range"),
            only_single_get().long_tail_range_based_retry_threshold_for_compute("not-a-range"),
        ] {
            let err = builder.build().expect_err("a range the retry client reads");
            assert!(matches!(err, ConfigError::InvalidConfig(_)), "{err:?}");
        }

        ClientConfig::test_builder()
            .long_tail_retry_enabled_for_single_get(false)
            .long_tail_retry_enabled_for_batch_get(false)
            .long_tail_range_based_retry_threshold_for_batch_get("not-a-range")
            .long_tail_range_based_retry_threshold_for_compute("not-a-range")
            .build()
            .expect("without retry the ranges are never read");
    }

    #[test]
    fn test_valid_range_based_threshold_is_accepted() {
        ClientConfig::test_builder()
            .long_tail_retry_enabled_for_batch_get(true)
            .long_tail_retry_threshold_for_batch_get(Duration::ZERO)
            .long_tail_range_based_retry_threshold_for_batch_get("1-10:20,11-:50")
            .build()
            .expect("a valid threshold must build");
    }
}

#[cfg(test)]
mod per_instance_load_controller_config_tests {
    use super::*;
    use crate::meta::RequestBasedMetadata;
    use crate::meta::load_controller::SC_SERVICE_OVERLOADED;
    use crate::transport::TransportClient;

    /// Per-instance load shedding is unreachable in production unless the builder forwards the
    /// setting to the health monitor that actually owns the load controller.
    #[tokio::test(start_paused = true)]
    async fn test_builder_enables_per_instance_load_shedding() {
        let config = ClientConfig::test_builder()
            .load_controller_enabled(true)
            .load_controller_rejection_ratio_update_interval_secs(1)
            .build()
            .expect("Failed to build config");

        let monitor = RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            Arc::clone(&config.http_client) as Arc<dyn TransportClient>,
        )
        .get_instance_health_monitor();
        let instance = "http://host1:8080";
        for _ in 0..500 {
            monitor
                .track_health_based_on_request_to_instance(instance)
                .complete(SC_SERVICE_OVERLOADED);
        }
        tokio::time::sleep(Duration::from_secs(2)).await;

        assert!(monitor.get_rejection_ratio(instance) > 0.0);
    }
}

#[cfg(test)]
mod load_controller_validation_tests {
    use super::*;

    /// A window the update interval does not fit inside collapses the sliding window, so the
    /// rejection ratio stops tracking recent load. Java throws on this; a deployment must not be
    /// able to reach it through config.
    #[test]
    fn test_update_interval_must_be_smaller_than_window() {
        let err = ClientConfig::test_builder()
            .load_controller_enabled(true)
            .load_controller_window_size_secs(5)
            .load_controller_rejection_ratio_update_interval_secs(5)
            .build()
            .expect_err("interval equal to the window must be rejected");
        assert!(matches!(err, ConfigError::InvalidConfig(_)));

        let err = ClientConfig::test_builder()
            .store_load_controller_enabled(true)
            .store_load_controller_window_size(Duration::from_secs(10))
            .store_load_controller_rejection_ratio_update_interval(Duration::from_secs(20))
            .build()
            .expect_err("interval larger than the window must be rejected");
        assert!(matches!(err, ConfigError::InvalidConfig(_)));
    }

    /// The computed ratio is clamped to the configured ceiling, so a ceiling outside 0..=1 is not
    /// a tuning choice. A negative value pins the ratio at or below zero and nothing is ever shed,
    /// while the feature still reports as enabled; a value above 1 imposes no cap at all, which is
    /// not what a fractional ceiling is for. Both are rejected rather than silently honoured.
    #[test]
    fn test_rejection_ratio_ceilings_outside_the_unit_range_are_rejected() {
        for ratio in [-0.5, 1.5] {
            let err = ClientConfig::test_builder()
                .load_controller_enabled(true)
                .load_controller_max_rejection_ratio(ratio)
                .build()
                .expect_err("a per-instance ceiling outside 0..=1 must be rejected");
            assert!(
                matches!(err, ConfigError::InvalidConfig(_)),
                "ratio {ratio}"
            );

            let err = ClientConfig::test_builder()
                .store_load_controller_enabled(true)
                .store_load_controller_max_rejection_ratio(ratio)
                .build()
                .expect_err("a store-level ceiling outside 0..=1 must be rejected");
            assert!(
                matches!(err, ConfigError::InvalidConfig(_)),
                "ratio {ratio}"
            );
        }

        // The interval-versus-window check follows the same rule.
        ClientConfig::test_builder()
            .load_controller_window_size_secs(5)
            .load_controller_rejection_ratio_update_interval_secs(9)
            .build()
            .expect("a disabled controller must not fail to build on an unread interval");

        // A disabled controller never reads these, so a stale value must not fail the build --
        // the same rule the interval-versus-window check follows.
        ClientConfig::test_builder()
            .load_controller_max_rejection_ratio(1.5)
            .load_controller_accept_multiplier(-1.0)
            .build()
            .expect("a disabled controller must not fail to build on values it never reads");

        // Both endpoints are valid ceilings: 0.0 sheds nothing, 1.0 imposes no effective cap.
        for ratio in [0.0, 1.0] {
            ClientConfig::test_builder()
                .load_controller_enabled(true)
                .load_controller_max_rejection_ratio(ratio)
                .build()
                .unwrap_or_else(|e| panic!("ratio {ratio} must be accepted, got {e:?}"));
            ClientConfig::test_builder()
                .store_load_controller_enabled(true)
                .store_load_controller_max_rejection_ratio(ratio)
                .build()
                .unwrap_or_else(|e| panic!("store ratio {ratio} must be accepted, got {e:?}"));
        }
    }

    /// The multiplier is subtracted from the request count, so a negative one inverts the
    /// controller: accepts become evidence of overload and a replica answering 200s is shed for
    /// being healthy. NaN poisons the ratio outright. Neither is a tuning choice.
    #[test]
    fn test_negative_or_non_finite_accept_multipliers_are_rejected() {
        for multiplier in [-1.0, f64::NAN, f64::INFINITY] {
            let err = ClientConfig::test_builder()
                .load_controller_enabled(true)
                .load_controller_accept_multiplier(multiplier)
                .build()
                .expect_err("a per-instance multiplier that is negative or non-finite is invalid");
            assert!(
                matches!(err, ConfigError::InvalidConfig(_)),
                "multiplier {multiplier}"
            );

            let err = ClientConfig::test_builder()
                .store_load_controller_enabled(true)
                .store_load_controller_accept_multiplier(multiplier)
                .build()
                .expect_err("a store-level multiplier that is negative or non-finite is invalid");
            assert!(
                matches!(err, ConfigError::InvalidConfig(_)),
                "multiplier {multiplier}"
            );
        }

        // Zero is meaningful: it stops accepts from offsetting rejections at all.
        ClientConfig::test_builder()
            .load_controller_enabled(true)
            .load_controller_accept_multiplier(0.0)
            .build()
            .expect("a zero multiplier must be accepted");
    }

    #[test]
    fn test_valid_load_controller_window_is_accepted() {
        ClientConfig::test_builder()
            .load_controller_enabled(true)
            .load_controller_window_size_secs(30)
            .load_controller_rejection_ratio_update_interval_secs(3)
            .build()
            .expect("a valid window/interval pair must build");
    }
}

/// The message for a setting this client does not support, if `vson_store` or `har_clusters` holds
/// one. VSON stores and the switch to Helix-assisted routing for HAR clusters do not exist in this
/// client, so enabling either would report a feature that is not there. `build()` rejects them,
/// and since `ClientConfig`'s fields are public, so does the client when it is created.
pub(crate) fn unsupported_setting(
    vson_store: bool,
    har_clusters: Option<&HashSet<String>>,
) -> Option<String> {
    if vson_store {
        return Some("vson_store(true) is not supported".to_string());
    }
    if har_clusters.is_some_and(|c| !c.is_empty()) {
        return Some(
            "har_clusters is not supported: this client does not switch to HelixAssisted \
             routing for the clusters in it. Set \
             client_routing_strategy_type(ClientRoutingStrategyType::HelixAssisted) instead"
                .to_string(),
        );
    }
    None
}

#[cfg(test)]
mod partitioner_factory_tests {
    use super::*;
    use crate::partitioner::DefaultVenicePartitioner;

    fn default_partitioner(_params: &VeniceProperties) -> VeniceResult<Arc<dyn VenicePartitioner>> {
        Ok(Arc::new(DefaultVenicePartitioner::new()))
    }

    #[test]
    fn a_factory_is_kept_under_its_class_name() {
        let config = ClientConfigBuilder::default()
            .store_name("test_store")
            .partitioner_factory("com.example.CustomPartitioner", default_partitioner)
            .build()
            .expect("valid config");
        assert!(
            config
                .partitioner_factories
                .contains_key("com.example.CustomPartitioner")
        );
    }

    #[test]
    fn a_factory_cannot_replace_the_default_partitioner() {
        let result = ClientConfigBuilder::default()
            .store_name("test_store")
            .partitioner_factory(DEFAULT_PARTITIONER_CLASS, default_partitioner)
            .build();
        match result {
            Err(ConfigError::InvalidConfig(msg)) => {
                assert!(msg.contains(DEFAULT_PARTITIONER_CLASS), "{msg}");
            }
            other => panic!("expected InvalidConfig, got {other:?}"),
        }
    }

    /// Java's setters for the retry budget, and its check that the share is in [0.0, 1.0]
    /// (ClientConfig.java lines 288-290). NaN passes Java's comparisons; it is rejected here.
    #[test]
    fn retry_budget_settings_are_set_and_checked() {
        let config = ClientConfig::test_builder()
            .long_tail_retry_budget_enforcement_window(Duration::from_secs(30))
            .retry_budget_percentage(0.25)
            .build()
            .expect("valid budget");
        assert_eq!(config.long_tail_retry_budget_enforcement_window_ms, 30_000);
        assert_eq!(config.retry_budget_percentage, 0.25);
        for percentage in [0.0, 1.0] {
            ClientConfig::test_builder()
                .retry_budget_percentage(percentage)
                .build()
                .expect("the bounds are valid");
        }
        for percentage in [-0.1, 1.5, f64::NAN, f64::INFINITY] {
            let err = ClientConfig::test_builder()
                .retry_budget_percentage(percentage)
                .build()
                .expect_err("outside [0.0, 1.0]");
            assert!(
                matches!(err, ConfigError::InvalidConfig(ref m) if m.contains("retry_budget_percentage")),
                "{percentage}: {err:?}"
            );
        }
    }

    /// Java rejects a single-get threshold that is not positive while single-get retry is on
    /// (ClientConfig.java lines 218-224).
    #[test]
    fn zero_single_get_retry_threshold_is_rejected_while_retry_is_on() {
        let err = ClientConfig::test_builder()
            .long_tail_retry_threshold_for_single_get(Duration::ZERO)
            .build()
            .expect_err("a zero threshold retries every get at once");
        assert!(
            matches!(err, ConfigError::InvalidConfig(ref m) if m.contains("long_tail_retry_threshold_for_single_get")),
            "{err:?}"
        );
        ClientConfig::test_builder()
            .long_tail_retry_enabled_for_single_get(false)
            .long_tail_retry_threshold_for_single_get(Duration::ZERO)
            .build()
            .expect("the threshold is not checked while single-get retry is off, as in Java");
    }

    #[test]
    fn zero_request_timeout_and_fractional_load_controller_seconds_are_rejected() {
        let err = ClientConfig::test_builder()
            .request_timeout(Duration::ZERO)
            .build()
            .expect_err("every request would time out at once");
        assert!(
            matches!(err, ConfigError::InvalidConfig(ref m) if m.contains("request_timeout")),
            "{err:?}"
        );

        // Java takes the store load controller's window and interval in whole seconds.
        for (window, interval) in [
            (Duration::from_millis(1500), Duration::from_secs(1)),
            (Duration::from_secs(30), Duration::from_millis(500)),
        ] {
            let err = ClientConfig::test_builder()
                .store_load_controller_enabled(true)
                .store_load_controller_window_size(window)
                .store_load_controller_rejection_ratio_update_interval(interval)
                .build()
                .expect_err("a fraction of a second");
            assert!(
                matches!(err, ConfigError::InvalidConfig(ref m) if m.contains("whole number of seconds")),
                "{window:?} {interval:?}: {err:?}"
            );
        }
        ClientConfig::test_builder()
            .store_load_controller_window_size(Duration::from_millis(1500))
            .build()
            .expect("not checked while the controller is off, as Java builds none then");
    }
}
