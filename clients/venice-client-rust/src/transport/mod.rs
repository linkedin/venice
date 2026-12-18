//! Transport layer for Venice client communication.
//!
//! This module provides the transport layer for communicating with Venice
//! services: the [`TransportClient`] abstraction, the hyper-based
//! [`HyperHttpClient`], per-call request context, pluggable HTTP middleware
//! and pluggable service discovery.
//!
//! # Architecture
//!
//! ```text
//! TransportClient (trait)
//!   ├─ HyperHttpClient — direct HTTP/HTTPS via hyper (HTTP/2 or HTTP/1.1, see
//!   │                    HttpProtocol), optionally wrapped by an HttpMiddleware
//!   └─ service transports — created per service name by a ServiceTransportFactory
//! ```
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.client.store.transport` package
//!
//! Key classes:
//! - `TransportClient` → `TransportClient` trait
//! - `D2TransportClient` → transports created by a [`ServiceTransportFactory`]
//!
//! # Example
//!
//! ```no_run
//! use venice_client::transport::{
//!     HyperHttpClient, ServiceTransportFactory, TransportClient,
//! };
//! use std::sync::Arc;
//!
//! # async fn example(
//! #     factory: Arc<dyn ServiceTransportFactory>,
//! #     http_client: Arc<HyperHttpClient>,
//! # ) -> venice_client::VeniceResult<()> {
//! let transport = factory.create("venice-discovery", http_client).await?;
//! let response = transport.get("/discover_cluster/my_store").await?;
//! # Ok(())
//! # }
//! ```

pub mod context;
pub mod middleware;
pub mod transport_client;
pub mod types;

// Re-export commonly used types
pub use context::{
    CallContext, CapturedContext, ExecutionContextProvider, NoContext, RequestExtension,
};
pub use middleware::{BoxHttpService, HttpMiddleware};
pub use transport_client::{HttpClientOptions, HttpProtocol, HyperHttpClient};
pub use types::{
    CompressionStrategy, ServiceTransportFactory, TransportClient, TransportClientResponse,
};
