//! Configuration structures and builders for the Venice Fast Client.

pub mod client_config;
pub mod client_config_builder;

// Re-export main types for convenience
pub use client_config::{
    ClientConfig, DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME,
    DEFAULT_LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_BATCH_GET,
    DEFAULT_LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_COMPUTE,
};
pub use client_config_builder::ClientConfigBuilder;
// The type of `ClientConfigBuilder::metric_naming_format`, re-exported here because the
// `metrics` module is hidden from the documentation.
pub use crate::metrics::MetricNamingFormat;
