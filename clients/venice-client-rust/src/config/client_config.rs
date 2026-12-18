// ClientConfig - Main configuration struct for Venice Fast Client
//
// Migrated from: com.linkedin.venice.fastclient.ClientConfig

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use crate::config::client_config_builder::ClientConfigBuilder;
use crate::meta::instance_health_monitor_config::InstanceHealthMonitorConfig;
use crate::meta::{ClientRoutingStrategyType, MetadataExtensionFactory};
use crate::metrics::{MeterFactory, MetricNamingFormat, MetricsSettings};
use crate::partitioner::VenicePartitionerFactory;
use crate::transport::{
    ExecutionContextProvider, HttpMiddleware, HttpProtocol, HyperHttpClient,
    ServiceTransportFactory,
};
use std::sync::Arc;

// Re-export hyper-client pool defaults so callers can resolve them through
// `client_config`.
pub use crate::transport::transport_client::{
    DEFAULT_GET_CLIENT_POOL_SIZE, DEFAULT_HTTP1_MAX_IDLE_CONNECTIONS_PER_HOST,
    DEFAULT_MAX_RESPONSE_SIZE, DEFAULT_POST_CLIENT_POOL_SIZE,
};

/// Default D2 service name for cluster discovery.
/// **Java**: `public static final String DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME = "venice-discovery"`
/// (ClientConfig.java)
pub const DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME: &str = "venice-discovery";

/// Default timeout for connection warmup in seconds.
/// **Java**: `public static final long DEFAULT_CONN_WARMUP_TIMEOUT_IN_SECONDS_DEFAULT = 20`
/// (RequestBasedMetadata.java line 91)
pub const DEFAULT_CONN_WARMUP_TIMEOUT: Duration = Duration::from_secs(20);

/// Constants from Java implementation
/// Java: `DEFAULT_REFRESH_INTERVAL_IN_SECONDS = 60` (`RequestBasedMetadata.java` line 87)
pub const DEFAULT_REFRESH_INTERVAL_SECS: u64 = 60;

/// Default enforcement window for the long-tail retry budget token bucket (1 minute).
///
/// **Java**: `ClientConfig.ClientConfigBuilder.longTailRetryBudgetEnforcementWindowInMs = 60000`
/// (ClientConfig.java line 604)
pub const DEFAULT_LONG_TAIL_RETRY_BUDGET_ENFORCEMENT_WINDOW_MS: u64 = 60_000;

/// Default fraction of request QPS allowed as retries (10%).
///
/// **Java**: `ClientConfig.ClientConfigBuilder.retryBudgetPercentage = 0.1d`
/// (ClientConfig.java line 613)
pub const DEFAULT_RETRY_BUDGET_PERCENTAGE: f64 = 0.1;

/// Default range-based long-tail retry thresholds for batch-get (key-count range → ms).
///
/// **Java**: `ClientConfig.LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_BATCH_GET_IN_MILLI_SECONDS`
/// (`ClientConfig.java` lines 39-40)
pub const DEFAULT_LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_BATCH_GET: &str =
    "1-12:8,13-20:30,21-150:50,151-500:100,501-:500";

/// Default range-based long-tail retry thresholds for compute (key-count range → ms).
///
/// **Java**: `ClientConfig.LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_COMPUTE_IN_MILLI_SECONDS`
/// (`ClientConfig.java` lines 42-43)
pub const DEFAULT_LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_COMPUTE: &str =
    "1-12:8,13-20:30,21-150:50,151-500:100,501-:500";

/// Default per-request HTTP timeout (10s).
///
/// Applied by [`HyperHttpClient`] to both GET and POST requests — equivalent
/// to Java R2's `http.requestTimeout`. Prevents a hung server from blocking
/// the caller (or any scatter-gather spawn) indefinitely.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub use crate::meta::StoreMetadataFetchMode;

/// Main configuration for Venice Fast Client
///
/// This struct contains all configuration parameters needed to create and operate
/// a Venice Fast Client instance. Use `ClientConfig::builder()` to construct instances.
///
/// # Example
/// ```
/// use venice_client::config::ClientConfig;
/// use std::time::Duration;
///
/// let config = ClientConfig::builder()
///     .store_name("my-store")
///     .metadata_refresh_interval(Duration::from_secs(60))
///     .long_tail_retry_enabled_for_single_get(true)
///     .build()
///     .expect("Failed to build config");
/// ```
///
/// # Note on Debug Implementation
///
/// This struct has a manual `Debug` implementation because it holds the HTTP
/// client and instance health monitor, which do not implement `Debug`. The
/// manual impl lists the configuration values and omits those two objects.
#[derive(Clone)]
pub struct ClientConfig {
    // Basic configuration
    /// Name of the Venice store
    pub store_name: String,

    /// Interval for refreshing store metadata
    pub metadata_refresh_interval: Duration,

    /// Whether this is a VSON format store. VSON stores are not supported: the builder rejects
    /// `true`, and so does the client when the field is set after `build()`.
    pub vson_store: bool,

    // Long-tail retry configuration
    /// Threshold for triggering long-tail retry on single get operations
    pub long_tail_retry_threshold_for_single_get: Duration,

    /// Threshold for triggering long-tail retry on batch get operations
    pub long_tail_retry_threshold_for_batch_get: Duration,

    /// Enable long-tail retry. As in Java, any one of the three `long_tail_retry_enabled_for_*`
    /// flags adds the retry layer, which then retries single gets, batch gets and compute alike.
    /// This one also requires a positive `long_tail_retry_threshold_for_single_get`.
    pub long_tail_retry_enabled_for_single_get: bool,

    /// Enable long-tail retry. As in Java, any one of the three `long_tail_retry_enabled_for_*`
    /// flags adds the retry layer, which then retries single gets, batch gets and compute alike.
    pub long_tail_retry_enabled_for_batch_get: bool,

    /// Enable long-tail retry. As in Java, any one of the three `long_tail_retry_enabled_for_*`
    /// flags adds the retry layer, which then retries single gets, batch gets and compute alike.
    pub long_tail_retry_enabled_for_compute: bool,

    /// Enforcement window (ms) for the long-tail retry budget token bucket.
    /// The token bucket is recalculated every `enforcement_window_ms` milliseconds.
    /// Set to 0 to disable retry budgeting (all retries allowed).
    ///
    /// **Java field**: `ClientConfig.longTailRetryBudgetEnforcementWindowInMs` (default 60000)
    pub long_tail_retry_budget_enforcement_window_ms: u64,

    /// Fraction of request QPS allowed as retries (e.g. 0.1 = 10%).
    /// Must be finite and in the range [0.0, 1.0], which the builder checks. Set to 0.0 to disable
    /// retry budgeting.
    ///
    /// **Java field**: `ClientConfig.retryBudgetPercentage` (default 0.1)
    pub retry_budget_percentage: f64,

    /// Range-based long-tail retry thresholds for batch-get operations, used while
    /// `long_tail_retry_threshold_for_batch_get` is zero, its default.
    /// Format: `"1-10:20,11-50:50,51-200:80,201-:1000"` (key-count range → threshold ms).
    /// An empty or malformed value then fails client construction, as in Java.
    ///
    /// **Java field**: `ClientConfig.longTailRangeBasedRetryThresholdForBatchGetInMilliSeconds`
    /// (`ClientConfig.java` line 87)
    pub long_tail_range_based_retry_threshold_for_batch_get: String,

    /// Range-based long-tail retry thresholds for compute operations.
    /// Format: same as batch-get. An empty or malformed value fails client construction, as in
    /// Java.
    ///
    /// **Java field**: `ClientConfig.longTailRangeBasedRetryThresholdForComputeInMilliSeconds`
    /// (`ClientConfig.java` line 88)
    pub long_tail_range_based_retry_threshold_for_compute: String,

    /// Whether [`long_tail_range_based_retry_threshold_for_batch_get`](Self::long_tail_range_based_retry_threshold_for_batch_get)
    /// was set explicitly. When it was not, the thresholds the store's cluster advertises in its
    /// metadata take its place, if the cluster advertises any.
    ///
    /// **Java field**: `ClientConfig.batchGetRetryRangeExplicit`
    pub batch_get_retry_range_explicit: bool,

    /// Whether [`long_tail_range_based_retry_threshold_for_compute`](Self::long_tail_range_based_retry_threshold_for_compute)
    /// was set explicitly. When it was not, the thresholds the store's cluster advertises in its
    /// metadata take its place, if the cluster advertises any.
    ///
    /// **Java field**: `ClientConfig.computeRetryRangeExplicit`
    pub compute_retry_range_explicit: bool,

    /// Whether a read compute request fails when it projects a field the store's latest value
    /// schema does not have (see `ClientConfigBuilder::projection_field_validation_enabled`).
    ///
    /// **Java field**: `ClientConfig.projectionFieldValidation`
    pub projection_field_validation_enabled: bool,

    // D2 service discovery configuration
    /// D2 service name for cluster discovery
    pub cluster_discovery_d2_service: String,

    /// Creates the transports for the cluster discovery service and the
    /// discovered server service. Required for `ServerBased` metadata fetch mode.
    ///
    /// **Java field**: `private final D2Client d2Client` (ClientConfig.java line 94)
    pub service_transport_factory: Option<Arc<dyn ServiceTransportFactory>>,

    /// HTTP client for direct HTTP/HTTPS requests (health checks, connection warmup, etc.).
    /// Java: `r2Client` (ClientConfig.java)
    pub http_client: Arc<HyperHttpClient>,

    /// TLS configuration the builder used to construct [`http_client`](Self::http_client),
    /// or `None` when the caller supplied the HTTP client or no TLS configuration
    /// was given (see [`ClientConfigBuilder::tls_config`]).
    pub tls_config: Option<rustls::ClientConfig>,

    /// Middleware the builder applied to [`http_client`](Self::http_client).
    /// `None` when the caller supplied the HTTP client.
    pub http_middleware: Option<Arc<dyn HttpMiddleware>>,

    /// Captures the application's execution context when a read starts, so the read's values are
    /// decoded under it (see [`ExecutionContextProvider`]). `None` by default.
    ///
    /// **Java field**: `ClientConfig.executionContextProvider`
    pub execution_context_provider: Option<Arc<dyn ExecutionContextProvider>>,

    /// Creates the per-store [`MetadataExtension`](crate::meta::MetadataExtension)
    /// that follows metadata refreshes.
    pub metadata_extension_factory: Option<Arc<dyn MetadataExtensionFactory>>,

    // Metadata configuration
    /// Mode for fetching store metadata
    pub store_metadata_fetch_mode: StoreMetadataFetchMode,

    /// Enable connection warmup for metadata fetching
    pub is_metadata_conn_warmup_enabled: bool,

    /// How long a metadata refresh waits for connection warmup. Zero means the 20-second default,
    /// as Java treats a timeout that is not positive.
    ///
    /// **Java field**: `connWarmupTimeoutInSeconds` (RequestBasedMetadata.java lines 184-186)
    pub metadata_conn_warmup_timeout: Duration,

    // HAR (High Availability Routing) configuration
    /// Set of HAR cluster names. The builder and the client reject a non-empty set, because this
    /// client does not switch to `HelixAssisted` routing for them (see
    /// `ClientConfigBuilder::har_clusters`).
    pub har_clusters: HashSet<String>,

    /// Partitioners for stores whose metadata names a class other than
    /// [`DEFAULT_PARTITIONER_CLASS`](crate::partitioner::DEFAULT_PARTITIONER_CLASS), keyed by that
    /// class name. See `ClientConfigBuilder::partitioner_factory`.
    pub partitioner_factories: HashMap<String, VenicePartitionerFactory>,

    // Routing configuration
    /// Client routing strategy type
    ///
    /// **Java field**: `private final ClientRoutingStrategyType clientRoutingStrategyType` (ClientConfig.java line 54)
    ///
    /// Determines the high-level routing strategy:
    /// - `LeastLoaded`: Use least-loaded routing based on pending requests (default, as in Java)
    /// - `HelixAssisted`: Use Helix group-aware routing
    ///
    /// When `HelixAssisted` is selected, the `least_loaded_routing_strategy_for_helix_group_routing`
    /// flag further determines whether to use `HelixGroupRoutingStrategy` (round-robin across
    /// groups) or `HelixLeastLoadedGroupRoutingStrategy` (a group with low recent multi-key
    /// latency).
    pub client_routing_strategy_type: ClientRoutingStrategyType,

    /// Whether `HelixAssisted` routing picks the Helix group by recent multi-key latency rather than
    /// round-robin (see `ClientConfigBuilder::least_loaded_routing_strategy_for_helix_group_routing`).
    pub least_loaded_routing_strategy_for_helix_group_routing: bool,

    // Load controller configuration
    /// Enable store-level load controller
    pub store_load_controller_enabled: bool,

    /// Window size for load controller statistics
    pub store_load_controller_window_size: Duration,

    /// Interval for updating rejection ratio in load controller
    pub store_load_controller_rejection_ratio_update_interval: Duration,

    /// Maximum rejection ratio allowed by load controller (0.0 to 1.0)
    pub store_load_controller_max_rejection_ratio: f64,

    /// Accept multiplier for load controller
    pub store_load_controller_accept_multiplier: f64,

    // Health monitoring configuration
    /// Settings for the instance health monitor. Each client builds its own monitor from them,
    /// so clients built from clones of one config never share health state.
    ///
    /// **Java**: `ClientConfig.getInstanceHealthMonitorConfig()`
    pub instance_health_monitor_config: InstanceHealthMonitorConfig,

    /// Per-request HTTP timeout for both GET and POST, used when the builder constructs the
    /// [`HyperHttpClient`]. Like the pool settings, it records the builder input: a supplied
    /// `http_client` keeps its own timeout, and changing this field after `build()` has no effect.
    pub request_timeout: Duration,

    /// Number of parallel hyper Clients backing single-get (HTTP GET) in the
    /// underlying [`HyperHttpClient`].
    ///
    /// Used only when the builder constructs the HTTP client itself; if an
    /// `http_client` is supplied explicitly the pool size is whatever that
    /// client was built with.
    pub get_client_pool_size: usize,

    /// Number of parallel hyper Clients backing batch-get (HTTP POST) in the
    /// underlying [`HyperHttpClient`].
    ///
    /// Used only when the builder constructs the HTTP client itself; if an
    /// `http_client` is supplied explicitly the pool size is whatever that
    /// client was built with.
    pub post_client_pool_size: usize,

    /// HTTP version the builder's [`HyperHttpClient`] speaks. Default
    /// [`HttpProtocol::Auto`].
    ///
    /// Used only when the builder constructs the HTTP client itself; the
    /// protocol of the client in use is [`HyperHttpClient::protocol`] on
    /// [`http_client`](Self::http_client).
    pub http_protocol: HttpProtocol,

    /// Most idle HTTP/1.1 connections each pool entry of the builder's
    /// [`HyperHttpClient`] keeps per server. Default
    /// [`DEFAULT_HTTP1_MAX_IDLE_CONNECTIONS_PER_HOST`].
    ///
    /// Used only when the builder constructs the HTTP client itself.
    pub http1_max_idle_connections_per_host: usize,

    /// The most bytes one response body may hold in the builder's
    /// [`HyperHttpClient`]. Default [`DEFAULT_MAX_RESPONSE_SIZE`].
    ///
    /// Used only when the builder constructs the HTTP client itself.
    pub max_response_size: usize,

    // Metrics configuration
    /// How metric names and attribute keys are written. Default
    /// [`MetricNamingFormat::Snake`].
    pub metric_naming_format: MetricNamingFormat,

    /// Name of the OpenTelemetry meter (instrumentation scope) the client
    /// records into, taken from the global meter provider. Default
    /// [`DEFAULT_METER_NAME`](crate::metrics::DEFAULT_METER_NAME) in the
    /// naming format.
    pub meter_name: String,

    pub(crate) meter_factory: Option<MeterFactory>,

    /// Whether the per-replica `route.*` metrics are off (see
    /// `ClientConfigBuilder::disable_route_metrics`). Default `true`.
    ///
    /// **Java field**: `ClientConfig.disableRouteMetrics`
    pub disable_route_metrics: bool,
}

impl ClientConfig {
    /// Create a new ClientConfigBuilder
    ///
    /// This is the recommended way to construct a ClientConfig instance.
    pub fn builder() -> ClientConfigBuilder {
        ClientConfigBuilder::default()
    }

    /// Get the store name
    pub fn store_name(&self) -> &str {
        &self.store_name
    }

    /// Check if this is a VSON format store
    pub fn is_vson_store(&self) -> bool {
        self.vson_store
    }

    /// Check if long-tail retry is enabled for single get operations
    pub fn is_long_tail_retry_enabled_for_single_get(&self) -> bool {
        self.long_tail_retry_enabled_for_single_get
    }

    /// Check if long-tail retry is enabled for batch get operations
    pub fn is_long_tail_retry_enabled_for_batch_get(&self) -> bool {
        self.long_tail_retry_enabled_for_batch_get
    }

    /// Check if metadata connection warmup is enabled
    pub fn is_metadata_conn_warmup_enabled(&self) -> bool {
        self.is_metadata_conn_warmup_enabled
    }

    /// Check if store load controller is enabled
    pub fn is_store_load_controller_enabled(&self) -> bool {
        self.store_load_controller_enabled
    }

    /// Get the set of HAR clusters
    pub fn har_clusters(&self) -> &HashSet<String> {
        &self.har_clusters
    }

    /// Check if using least-loaded routing for Helix groups
    pub fn is_least_loaded_routing_strategy_for_helix_group_routing(&self) -> bool {
        self.least_loaded_routing_strategy_for_helix_group_routing
    }

    /// Get the metadata fetch mode
    pub fn store_metadata_fetch_mode(&self) -> StoreMetadataFetchMode {
        self.store_metadata_fetch_mode
    }

    /// Get the metric naming format
    pub fn metric_naming_format(&self) -> MetricNamingFormat {
        self.metric_naming_format
    }

    /// Get the name of the meter the client records into
    pub fn meter_name(&self) -> &str {
        &self.meter_name
    }

    /// The metric naming format and meter of this configuration.
    pub(crate) fn metrics_settings(&self) -> MetricsSettings {
        MetricsSettings::new(
            self.metric_naming_format,
            self.meter_name.clone(),
            self.meter_factory.clone(),
        )
    }

    /// Return a [`ClientConfigBuilder`] with a hardcoded store name.
    /// Tests can chain additional setters before calling `.build()`.
    #[cfg(test)]
    pub fn test_builder() -> ClientConfigBuilder {
        Self::builder().store_name("test_store")
    }

    /// Build a minimal `ClientConfig` with a hardcoded store name and all
    /// other fields at their defaults. Intended for unit tests.
    #[cfg(test)]
    pub fn for_test() -> Self {
        Self::test_builder()
            .build()
            .expect("Failed to build test config")
    }

    /// Like [`for_test`](Self::for_test) but with connection warmup disabled.
    /// Useful for tests that call `update_cache` / `start` and don't need warmup.
    #[cfg(test)]
    pub fn for_test_no_warmup() -> Self {
        Self::test_builder()
            .is_metadata_conn_warmup_enabled(false)
            .build()
            .expect("Failed to build test config")
    }
}

/// Manual Debug implementation for ClientConfig
///
/// This is required because the HTTP client and the instance health monitor do
/// not implement `Debug`. See the struct-level documentation for details.
impl std::fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientConfig")
            .field("store_name", &self.store_name)
            .field("metadata_refresh_interval", &self.metadata_refresh_interval)
            .field("vson_store", &self.vson_store)
            .field(
                "long_tail_retry_threshold_for_single_get",
                &self.long_tail_retry_threshold_for_single_get,
            )
            .field(
                "long_tail_retry_threshold_for_batch_get",
                &self.long_tail_retry_threshold_for_batch_get,
            )
            .field(
                "long_tail_retry_enabled_for_single_get",
                &self.long_tail_retry_enabled_for_single_get,
            )
            .field(
                "long_tail_retry_enabled_for_batch_get",
                &self.long_tail_retry_enabled_for_batch_get,
            )
            .field(
                "long_tail_retry_budget_enforcement_window_ms",
                &self.long_tail_retry_budget_enforcement_window_ms,
            )
            .field("retry_budget_percentage", &self.retry_budget_percentage)
            .field(
                "long_tail_range_based_retry_threshold_for_batch_get",
                &self.long_tail_range_based_retry_threshold_for_batch_get,
            )
            .field(
                "long_tail_range_based_retry_threshold_for_compute",
                &self.long_tail_range_based_retry_threshold_for_compute,
            )
            .field(
                "batch_get_retry_range_explicit",
                &self.batch_get_retry_range_explicit,
            )
            .field(
                "compute_retry_range_explicit",
                &self.compute_retry_range_explicit,
            )
            .field(
                "long_tail_retry_enabled_for_compute",
                &self.long_tail_retry_enabled_for_compute,
            )
            .field(
                "projection_field_validation_enabled",
                &self.projection_field_validation_enabled,
            )
            .field(
                "cluster_discovery_d2_service",
                &self.cluster_discovery_d2_service,
            )
            .field("store_metadata_fetch_mode", &self.store_metadata_fetch_mode)
            .field(
                "is_metadata_conn_warmup_enabled",
                &self.is_metadata_conn_warmup_enabled,
            )
            .field(
                "metadata_conn_warmup_timeout",
                &self.metadata_conn_warmup_timeout,
            )
            .field("har_clusters", &self.har_clusters)
            .field(
                "partitioner_factories",
                &self.partitioner_factories.keys().collect::<Vec<_>>(),
            )
            .field(
                "client_routing_strategy_type",
                &self.client_routing_strategy_type,
            )
            .field(
                "least_loaded_routing_strategy_for_helix_group_routing",
                &self.least_loaded_routing_strategy_for_helix_group_routing,
            )
            .field(
                "store_load_controller_enabled",
                &self.store_load_controller_enabled,
            )
            .field(
                "store_load_controller_window_size",
                &self.store_load_controller_window_size,
            )
            .field(
                "store_load_controller_rejection_ratio_update_interval",
                &self.store_load_controller_rejection_ratio_update_interval,
            )
            .field(
                "store_load_controller_max_rejection_ratio",
                &self.store_load_controller_max_rejection_ratio,
            )
            .field(
                "store_load_controller_accept_multiplier",
                &self.store_load_controller_accept_multiplier,
            )
            .field(
                "instance_health_monitor_config",
                &self.instance_health_monitor_config,
            )
            .field("request_timeout", &self.request_timeout)
            .field("get_client_pool_size", &self.get_client_pool_size)
            .field("post_client_pool_size", &self.post_client_pool_size)
            .field("http_protocol", &self.http_protocol)
            .field(
                "http1_max_idle_connections_per_host",
                &self.http1_max_idle_connections_per_host,
            )
            .field("max_response_size", &self.max_response_size)
            .field("metric_naming_format", &self.metric_naming_format)
            .field("meter_name", &self.meter_name)
            .field("has_meter_provider", &self.meter_factory.is_some())
            .field("disable_route_metrics", &self.disable_route_metrics)
            .field(
                "service_transport_factory",
                &self.service_transport_factory.is_some(),
            )
            .field("tls_config", &self.tls_config.is_some())
            .field(
                "execution_context_provider",
                &self.execution_context_provider.is_some(),
            )
            .field("http_middleware", &self.http_middleware)
            .field(
                "metadata_extension_factory",
                &self.metadata_extension_factory,
            )
            // Note: http_client is intentionally omitted as it does not implement Debug
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_client_config_builder() {
        let config = ClientConfig::test_builder()
            .long_tail_retry_enabled_for_single_get(true)
            .build()
            .expect("Failed to build config");

        assert_eq!(config.store_name(), "test_store");
        assert!(config.is_long_tail_retry_enabled_for_single_get());
    }

    #[test]
    fn test_client_config_defaults() {
        let config = ClientConfig::test_builder()
            .build()
            .expect("Failed to build config");

        // Check default values
        assert_eq!(config.metadata_refresh_interval, Duration::from_secs(60));
        assert!(!config.vson_store);
        // Java's defaults: long-tail retry on for single and batch get, batch-get thresholds
        // from the range spec, LeastLoaded routing, and least-loaded Helix group selection
        // whenever HelixAssisted routing is chosen.
        assert!(config.long_tail_retry_enabled_for_single_get);
        assert!(config.long_tail_retry_enabled_for_batch_get);
        assert!(!config.long_tail_retry_enabled_for_compute);
        assert!(config.projection_field_validation_enabled);
        assert_eq!(
            config.long_tail_retry_threshold_for_single_get,
            Duration::from_micros(1000)
        );
        assert_eq!(
            config.long_tail_retry_threshold_for_batch_get,
            Duration::ZERO
        );
        assert_eq!(
            config.long_tail_range_based_retry_threshold_for_batch_get,
            DEFAULT_LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_BATCH_GET
        );
        assert_eq!(
            config.client_routing_strategy_type,
            crate::meta::ClientRoutingStrategyType::LeastLoaded
        );
        assert!(config.least_loaded_routing_strategy_for_helix_group_routing);
        assert!(!config.store_load_controller_enabled);
        assert!(config.har_clusters.is_empty());
        assert_eq!(
            config.cluster_discovery_d2_service,
            DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME
        );
        assert_eq!(config.metric_naming_format(), MetricNamingFormat::Snake);
        assert_eq!(config.meter_name(), crate::metrics::DEFAULT_METER_NAME);
        assert!(config.meter_factory.is_none());
        assert!(config.disable_route_metrics);
        assert_eq!(config.http_protocol, HttpProtocol::Auto);
        assert_eq!(config.http_client.protocol(), HttpProtocol::Auto);
        assert_eq!(
            config.http1_max_idle_connections_per_host,
            DEFAULT_HTTP1_MAX_IDLE_CONNECTIONS_PER_HOST
        );
        assert_eq!(config.max_response_size, DEFAULT_MAX_RESPONSE_SIZE);
    }

    #[test]
    fn test_config_with_all_settings() {
        let config = ClientConfig::test_builder()
            .cluster_discovery_d2_service("custom-discovery")
            .metadata_refresh_interval_secs(30)
            .long_tail_retry_enabled_for_single_get(false)
            .long_tail_retry_enabled_for_batch_get(false)
            .is_metadata_conn_warmup_enabled(true)
            .build()
            .expect("Failed to build config");

        assert_eq!(config.store_name, "test_store");
        assert_eq!(config.cluster_discovery_d2_service, "custom-discovery");
        assert_eq!(config.metadata_refresh_interval, Duration::from_secs(30));
        assert!(!config.long_tail_retry_enabled_for_single_get);
        assert!(!config.long_tail_retry_enabled_for_batch_get);
    }

    #[test]
    fn test_config_har_clusters_default_to_empty() {
        let config = ClientConfig::test_builder()
            .build()
            .expect("Failed to build config");

        assert!(config.har_clusters.is_empty());
        assert!(config.har_clusters().is_empty());
    }

    #[test]
    fn test_config_long_tail_retry_thresholds() {
        let config = ClientConfig::test_builder()
            .long_tail_retry_threshold_for_single_get(Duration::from_millis(100))
            .long_tail_retry_threshold_for_batch_get_micros(50000)
            .build()
            .expect("Failed to build config");

        assert_eq!(
            config.long_tail_retry_threshold_for_single_get,
            Duration::from_millis(100)
        );
        assert_eq!(
            config.long_tail_retry_threshold_for_batch_get,
            Duration::from_micros(50000)
        );
    }

    #[test]
    fn test_all_config_getter_methods() {
        let config = ClientConfig::test_builder()
            .long_tail_retry_enabled_for_single_get(true)
            .long_tail_retry_enabled_for_batch_get(false)
            .is_metadata_conn_warmup_enabled(true)
            .least_loaded_routing_strategy_for_helix_group_routing(false)
            .store_metadata_fetch_mode(StoreMetadataFetchMode::ServerBased)
            .build()
            .expect("Failed to build config");

        // Test all getter methods
        assert_eq!(config.store_name(), "test_store");
        assert!(!config.is_vson_store());
        assert!(config.is_long_tail_retry_enabled_for_single_get());
        assert!(!config.is_long_tail_retry_enabled_for_batch_get());
        assert!(config.is_metadata_conn_warmup_enabled());
        assert!(!config.is_store_load_controller_enabled());
        assert!(config.har_clusters().is_empty());
        assert!(!config.is_least_loaded_routing_strategy_for_helix_group_routing());
        assert_eq!(
            config.store_metadata_fetch_mode(),
            StoreMetadataFetchMode::ServerBased
        );
    }

    #[test]
    fn test_config_debug_impl() {
        let config = ClientConfig::for_test();

        let debug_str = format!("{:?}", config);
        assert!(debug_str.contains("ClientConfig"));
        assert!(debug_str.contains("test_store"));
    }

    #[test]
    fn test_config_clone() {
        let config = ClientConfig::test_builder()
            .long_tail_retry_enabled_for_single_get(true)
            .build()
            .expect("Failed to build config");

        let cloned = config.clone();
        assert_eq!(cloned.store_name(), config.store_name());
        assert!(cloned.is_long_tail_retry_enabled_for_single_get());
    }

    #[test]
    fn test_config_with_zero_values() {
        // Test edge case with 0 values
        let config = ClientConfig::test_builder()
            .routing_pending_request_counter_instance_block_threshold(0)
            .build()
            .expect("Failed to build config");

        assert_eq!(
            config
                .instance_health_monitor_config
                .routing_pending_request_counter_instance_block_threshold,
            0
        );
    }
}
