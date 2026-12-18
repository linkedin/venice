//! Metadata module - Store metadata management and fetching.
//!
//! This module provides components for discovering and maintaining Venice store metadata:
//! - Avro schemas (key and value schemas)
//! - Replica instance locations and routing tables
//! - Store version information
//! - Compression strategies
//!
//! # Main Components
//!
//! - [`RequestBasedMetadata`]: Main implementation for server-based metadata fetching
//!
//! # Example
//!
//! ```no_run
//! use venice_client::config::ClientConfig;
//! use venice_client::meta::RequestBasedMetadata;
//! use venice_client::transport::ServiceTransportFactory;
//! use std::sync::Arc;
//!
//! # async fn example(discovery: Arc<dyn ServiceTransportFactory>) -> venice_client::VeniceResult<()> {
//! let config = ClientConfig::builder()
//!     .store_name("my_store")
//!     .cluster_discovery_d2_service("venice")
//!     .service_transport_factory(discovery)
//!     .build()
//!     .expect("Failed to build config");
//!
//! let metadata = RequestBasedMetadata::from_config(config).await?;
//! metadata.start().await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.fastclient.meta` package

pub mod client_routing_strategy_type;
pub mod connection_warmup;
pub mod d2_service_discovery;
pub mod d2_service_discovery_response;
pub mod helix_group_info;
pub mod helix_group_routing_strategy;
pub mod instance_health_monitor;
pub mod instance_health_monitor_config;
pub mod least_loaded_routing_strategy;
pub(crate) mod load_controller;
pub mod metadata_extension;
pub mod metadata_fetch_mode;
pub mod metadata_response;
pub mod request_metadata;
#[allow(dead_code)]
pub(crate) mod retry_manager;
pub(crate) mod schema_data;
pub mod store_listeners;
#[allow(dead_code)]
pub(crate) mod token_bucket;
pub mod types;

// Re-export commonly used types for convenience
pub use crate::metrics::helix_group_stats::HelixGroupStats;
pub use client_routing_strategy_type::ClientRoutingStrategyType;
pub use d2_service_discovery::D2ServiceDiscovery;
pub use d2_service_discovery_response::D2ServiceDiscoveryResponse;
pub use helix_group_info::HelixGroupInfo;
pub use helix_group_routing_strategy::{ClientRoutingStrategy, HelixGroupRoutingStrategy};
pub use instance_health_monitor::{HealthMonitor, InstanceHealthMonitor, RequestTracker};
pub use instance_health_monitor_config::InstanceHealthMonitorConfig;
pub use least_loaded_routing_strategy::LeastLoadedRoutingStrategy;
pub use metadata_extension::{MetadataExtension, MetadataExtensionFactory};
pub use metadata_fetch_mode::StoreMetadataFetchMode;
// Re-export RequestContext and RequestType from client module to avoid duplication
pub use crate::client::request_context::{RequestContext, RequestType};
pub use metadata_response::{MetadataResponseRecord, VersionProperties};
pub use request_metadata::RequestBasedMetadata;
pub use store_listeners::{
    ExternalStorageReadMode, StorageMode, StoreConfigChangeListener, StoreConfigSnapshot,
    StoreVersionSwitchListener,
};
pub use types::{INVALID_VALUE_SCHEMA_ID, ReplicaInstance, RoutingTable, SchemaInfo, StoreVersion};
