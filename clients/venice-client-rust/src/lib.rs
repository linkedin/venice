//! Venice Fast Client - Rust Implementation
//!
//! High-performance async Rust client for [Venice](https://github.com/linkedin/venice),
//! a derived data platform. This crate provides async access to Venice stores with
//! automatic metadata management, intelligent routing, and schema evolution support.
//!
//! # Overview
//!
//! Venice is a distributed key-value storage system optimized for derived data serving.
//! This client provides:
//!
//! - **Async Operations**: All I/O operations use async/await with tokio
//! - **Metadata Management**: Automatic metadata fetching and periodic refresh
//! - **Schema Evolution**: Support for Avro schema evolution
//! - **Intelligent Routing**: Partition-aware routing with replica selection
//! - **Performance**: Lock-free reads, connection pooling, and HTTP/2 (or HTTP/1.1) transport
//!
//! # Quick Start
//!
//! ```no_run
//! use std::sync::Arc;
//! use venice_client::client::{AvroFastClient, VeniceKey};
//! use venice_client::config::ClientConfig;
//! use venice_client::transport::{NoContext, ServiceTransportFactory};
//!
//! # async fn example(discovery: Arc<dyn ServiceTransportFactory>) -> venice_client::VeniceResult<()> {
//! // Service discovery is pluggable: the factory turns the names of the
//! // cluster discovery service and of each cluster's server service into
//! // transports that reach their hosts.
//! let config = ClientConfig::builder()
//!     .store_name("my_store")
//!     .service_transport_factory(discovery)
//!     .build()
//!     .expect("valid config");
//!
//! // Discovers the store's cluster, fetches its metadata and keeps it fresh.
//! let client = AvroFastClient::new(config).await?;
//! client.start().await?;
//!
//! // Values are decoded with the store's Avro schemas.
//! let value = client.get(&VeniceKey::new("key".to_string()), &NoContext).await?;
//! println!("{value:?}");
//!
//! client.close().await?;
//! # Ok(())
//! # }
//! ```
//!
//! [`RequestBasedMetadata`] alone reads a store's metadata (schemas,
//! versions, partition routing) without a client.
//!
//! # Architecture
//!
//! ## Module Structure
//!
//! - [`error`]: Error types (`VeniceError`, `VeniceResult`)
//! - [`meta`]: Metadata management (schemas, routing, versions)
//! - [`client`]: Client implementations
//! - [`config`]: Configuration builders
//! - [`transport`]: Transport layer abstractions and the hyper-based HTTP client
//!
//! ## Design Principles
//!
//! ### Async/Await
//! All I/O operations are async using tokio. Metadata accessors on the hot
//! path (schemas, cluster name) are lock-free and synchronous:
//! ```no_run
//! # use venice_client::meta::RequestBasedMetadata;
//! # let metadata: RequestBasedMetadata = unimplemented!();
//! let schema = metadata.get_key_schema();
//! ```
//!
//! ### Concurrent Access
//! Metadata uses concurrent data structures for thread-safe access:
//! ```no_run
//! # use venice_client::meta::RequestBasedMetadata;
//! // RequestBasedMetadata uses DashMap and atomic fields for concurrent access
//! # let metadata: RequestBasedMetadata = unimplemented!();
//! let version = metadata.get_current_store_version().unwrap();  // Lock-free atomic read
//! ```
//!
//! ### Error Handling
//! All errors use `Result<T, VeniceError>`:
//! ```
//! use venice_client::{VeniceError, VeniceResult};
//!
//! fn process() -> VeniceResult<i32> {
//!     Err(VeniceError::ClientException("Example error".to_string()))
//! }
//! ```
//!
//! # Java Implementation Reference
//!
//! This is a Rust port of the Venice Fast Client from Java:
//! - **Java Package**: `com.linkedin.venice.fastclient`
//! - **Repository**: <https://github.com/linkedin/venice>
//!
//! Key differences from Java:
//! - `async/await` instead of `CompletableFuture`
//! - `Arc<T>` instead of garbage collection
//! - `Result<T, E>` instead of checked exceptions
//! - `DashMap` instead of `ConcurrentHashMap`
//!
//! # Features
//!
//! - Server-based metadata fetching with Avro schema compliance
//! - Background metadata refresh with adaptive intervals
//! - Immutable metadata snapshots for lock-free access
//! - Compression strategy support (NO_OP, GZIP, ZSTD_WITH_DICT)
//! - Routing table with partition-to-replica mapping
//! - Helix group aware routing
//! - Typed reads: values resolved to a reader schema and deserialized into serde types
//!   ([`AvroFastClient::get_typed`], [`AvroFastClient::stream_batch_get_typed`])
//! - Entity reads for a decoder of your own: value bytes with their writer schema id
//!   ([`AvroFastClient::get_entity`])
//! - Read compute run on the servers ([`AvroFastClient::compute`])
//! - Partitioners for stores created with a custom one, registered by class name
//!   ([`ClientConfigBuilder::partitioner_factory`](config::ClientConfigBuilder::partitioner_factory))
//! - Batch-get and compute retry thresholds advertised by the store's cluster
//! - Version switching with partition readiness checks
//! - Connection warmup
//! - Compression dictionary fetching (ZSTD_WITH_DICT)
//! - Pluggable service discovery
//!
//! # Performance Characteristics
//!
//! - **Lock-free reads**: Current version, batch limits accessed via `AtomicI32`
//! - **Synchronized updates**: Metadata updates use `Mutex` for consistency
//! - **Background refresh**: Non-blocking periodic updates every 60 seconds
//! - **Concurrent data structures**: `DashMap` for routing tables and caches

pub mod client;
pub mod compression;
pub mod config;
pub mod discovery;
pub mod error;
pub mod meta;
#[doc(hidden)]
pub mod metrics;
pub mod partitioner;
pub mod schema;
pub mod transport;

/// The `apache-avro` crate this client is built on: the [`Schema`](apache_avro::Schema) that
/// [`AvroFastClient::get_typed`] reads into and the values [`AvroFastClient::get`] returns come
/// from it, so this re-export saves callers a separate dependency of the same version.
pub use apache_avro;

// Re-export commonly used types for convenience
pub use client::{
    AvroFastClient, AvroGenericStoreClient, EntityResponse, GetRequestContext, RequestContext,
    RequestType,
};
pub use compression::CompressionStrategy;
pub use error::{VeniceError, VeniceResult};
pub use meta::{RequestBasedMetadata, StoreMetadata, StoreMetadataFetchMode};
pub use partitioner::{
    DefaultVenicePartitioner, VenicePartitioner, VenicePartitionerFactory, VenicePartitionerType,
};
pub use transport::{
    CallContext, NoContext, RequestExtension, TransportClient, TransportClientResponse,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_module_imports() {
        // Ensure modules compile and types are accessible
        let _ = StoreMetadataFetchMode::default();
    }
}
