//! Configuration for InstanceHealthMonitor.
//!
//! Java: `com.linkedin.venice.fastclient.meta.InstanceHealthMonitorConfig`
//! (InstanceHealthMonitorConfig.java:6-166)

/// Default timeout for routing requests in milliseconds.
/// Java: `routingRequestDefaultTimeoutMS = 1000` (InstanceHealthMonitorConfig.java:89)
pub(crate) const DEFAULT_ROUTING_REQUEST_TIMEOUT_MS: u64 = 1000;

/// Default threshold for blocking an instance based on pending request count.
/// Java: `routingPendingRequestCounterInstanceBlockThreshold = 50` (InstanceHealthMonitorConfig.java:90)
pub(crate) const DEFAULT_ROUTING_PENDING_REQUEST_COUNTER_INSTANCE_BLOCK_THRESHOLD: u32 = 50;

/// Default delay before resetting pending counter for timed-out requests, in milliseconds.
/// Java: `routingTimedOutRequestCounterResetDelayMS = 10000` (InstanceHealthMonitorConfig.java:92)
pub(crate) const DEFAULT_ROUTING_TIMED_OUT_REQUEST_COUNTER_RESET_DELAY_MS: u64 = 10_000;

/// Default heartbeat check interval in seconds.
/// Java: `heartBeatIntervalSeconds = 30` (InstanceHealthMonitorConfig.java:94)
pub(crate) const DEFAULT_HEARTBEAT_INTERVAL_SECS: u64 = 30;

/// Default heartbeat request timeout in milliseconds.
/// Java: `heartBeatRequestTimeoutMS = 10000` (InstanceHealthMonitorConfig.java:95)
pub(crate) const DEFAULT_HEARTBEAT_REQUEST_TIMEOUT_MS: u64 = 10_000;

/// Java: `loadControllerWindowSizeInSec = 30` (InstanceHealthMonitorConfig.java)
pub(crate) const DEFAULT_LOAD_CONTROLLER_WINDOW_SIZE_SECS: u64 = 30;

/// Java: `loadControllerRejectionRatioUpdateIntervalInSec = 3` (InstanceHealthMonitorConfig.java)
pub(crate) const DEFAULT_LOAD_CONTROLLER_REJECTION_RATIO_UPDATE_INTERVAL_SECS: u64 = 3;

/// Java: `loadControllerMaxRejectionRatio = 0.9` (InstanceHealthMonitorConfig.java)
pub(crate) const DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO: f64 = 0.9;

/// Java: `loadControllerAcceptMultiplier = 2.0` (InstanceHealthMonitorConfig.java)
pub(crate) const DEFAULT_LOAD_CONTROLLER_ACCEPT_MULTIPLIER: f64 = 2.0;

/// Configuration for InstanceHealthMonitor.
/// Java: `InstanceHealthMonitorConfig` (InstanceHealthMonitorConfig.java:6)
#[derive(Clone, Debug)]
pub struct InstanceHealthMonitorConfig {
    /// Default timeout for routing requests in milliseconds.
    /// Java: `routingRequestDefaultTimeoutMS` (InstanceHealthMonitorConfig.java:7)
    pub routing_request_default_timeout_ms: u64,

    /// Delay before resetting pending counter for timed-out requests.
    /// Java: `routingTimedOutRequestCounterResetDelayMS` (InstanceHealthMonitorConfig.java:8)
    pub routing_timed_out_request_counter_reset_delay_ms: u64,

    /// Max pending requests before blocking an instance.
    /// Java: `routingPendingRequestCounterInstanceBlockThreshold` (InstanceHealthMonitorConfig.java:9)
    pub routing_pending_request_counter_instance_block_threshold: u32,

    /// Heartbeat check interval in seconds.
    /// Java: `heartBeatIntervalSeconds` (InstanceHealthMonitorConfig.java:11)
    pub heartbeat_interval_secs: u64,

    /// Heartbeat request timeout in milliseconds.
    /// Java: `heartBeatRequestTimeoutMS` (InstanceHealthMonitorConfig.java:12)
    pub heartbeat_request_timeout_ms: u64,

    /// Whether to shed traffic to a replica that reports itself overloaded.
    pub load_controller_enabled: bool,

    /// Window over which request and accept rates are measured.
    pub load_controller_window_size_secs: u64,

    /// How often the rejection ratio is recomputed.
    pub load_controller_rejection_ratio_update_interval_secs: u64,

    /// Ceiling on the rejection ratio, so a struggling server always keeps some traffic and can
    /// recover on its own.
    /// Java: `loadControllerMaxRejectionRatio` (InstanceHealthMonitorConfig.java)
    pub load_controller_max_rejection_ratio: f64,

    /// Multiplier applied to the accept rate when deriving the rejection ratio.
    pub load_controller_accept_multiplier: f64,
}

impl Default for InstanceHealthMonitorConfig {
    /// Default values matching Java Builder defaults.
    /// Java: `Builder` class (InstanceHealthMonitorConfig.java:85-101)
    fn default() -> Self {
        Self {
            routing_request_default_timeout_ms: DEFAULT_ROUTING_REQUEST_TIMEOUT_MS,
            routing_timed_out_request_counter_reset_delay_ms:
                DEFAULT_ROUTING_TIMED_OUT_REQUEST_COUNTER_RESET_DELAY_MS,
            routing_pending_request_counter_instance_block_threshold:
                DEFAULT_ROUTING_PENDING_REQUEST_COUNTER_INSTANCE_BLOCK_THRESHOLD,
            heartbeat_interval_secs: DEFAULT_HEARTBEAT_INTERVAL_SECS,
            heartbeat_request_timeout_ms: DEFAULT_HEARTBEAT_REQUEST_TIMEOUT_MS,
            load_controller_enabled: false,
            load_controller_window_size_secs: DEFAULT_LOAD_CONTROLLER_WINDOW_SIZE_SECS,
            load_controller_rejection_ratio_update_interval_secs:
                DEFAULT_LOAD_CONTROLLER_REJECTION_RATIO_UPDATE_INTERVAL_SECS,
            load_controller_max_rejection_ratio: DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO,
            load_controller_accept_multiplier: DEFAULT_LOAD_CONTROLLER_ACCEPT_MULTIPLIER,
        }
    }
}
