//! Transport layer types for Venice client communication.
//!
//! This module contains core types used by the transport layer including
//! response structures, compression strategies, and protocol-level types.
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.client.store.transport` package

use crate::error::{VeniceError, VeniceResult};
use crate::transport::CallContext;
use async_trait::async_trait;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::Arc;
// CompressionStrategy now lives in the compression module; re-exported here for backward compat.
pub use crate::compression::CompressionStrategy;

/// Transport client response containing raw bytes and metadata.
///
/// **Java equivalent**: `com.linkedin.venice.client.store.transport.TransportClientResponse`
/// (TransportClientResponse.java)
///
/// This is the standard response format for Venice transport operations,
/// containing the schema ID, compression strategy, and raw body bytes.
///
/// # Fields
///
/// - `schema_id`: Avro schema ID for deserializing the body
/// - `compression_strategy`: Compression used on the body
/// - `body`: Raw response bytes as a refcounted [`Bytes`]; produced by hyper's
///   body collection without a heap copy. Downstream consumers borrow it as
///   `&[u8]` via `Deref`, or clone for refcount-bump-only ownership.
#[derive(Debug, Clone)]
pub struct TransportClientResponse {
    /// Schema ID for deserializing the response body
    /// **Java field**: `private int schemaId` (line 12)
    pub schema_id: i32,

    /// Compression strategy used for the response
    /// **Java field**: `private CompressionStrategy compressionStrategy` (line 13)
    pub compression_strategy: CompressionStrategy,

    /// Raw response body bytes (potentially compressed and Avro-encoded)
    /// **Java field**: `private byte[] body` (line 14)
    pub body: Bytes,
}

impl TransportClientResponse {
    /// Create a new transport client response.
    ///
    /// Accepts anything convertible into [`Bytes`] — `Vec<u8>` (move, no copy),
    /// `&'static [u8]` (zero-copy via `Bytes::from_static`), or already-owned
    /// `Bytes` (identity). This keeps existing test sites that pass
    /// `vec![...]` working unchanged.
    pub fn new(
        schema_id: i32,
        compression_strategy: CompressionStrategy,
        body: impl Into<Bytes>,
    ) -> Self {
        Self {
            schema_id,
            compression_strategy,
            body: body.into(),
        }
    }

    /// Check if schema ID is valid
    ///
    /// **Java method**: `public boolean isSchemaIdValid()`
    /// (TransportClientResponse.java line 34)
    pub fn is_schema_id_valid(&self) -> bool {
        self.schema_id != crate::meta::INVALID_VALUE_SCHEMA_ID
    }
}

/// Transport client trait for Venice protocol operations.
///
/// This trait represents the Venice transport interface that handles schema IDs,
/// compression, and protocol-level concerns.
///
/// **Java equivalent**: `com.linkedin.venice.client.store.transport.TransportClient`
/// **Java class**: `com.linkedin.venice.client.store.transport.D2TransportClient`
///
/// # Implementations
///
/// ```text
/// TransportClient
///   ├─ HyperHttpClient — direct HTTP/HTTPS via hyper
///   └─ service transports created by a ServiceTransportFactory
///      (service discovery: requests address a named service, not a host)
/// ```
///
/// # Java Architecture
///
/// In Java, RequestBasedMetadata uses TWO separate transport clients:
///
/// 1. **D2TransportClient** (`d2TransportClient`) - Primary client for metadata operations
///    - Created via: `new D2TransportClient(clusterDiscoveryD2Service, d2Client)`
///    - Used for: metadata fetching, compression dictionary fetching
///    - Provides: Service discovery, client-side load balancing, failover
///
/// 2. **R2TransportClient** (`r2TransportClient`) - HTTP/2 client for health checks
///    - Created via: `new R2TransportClient(clientConfig.getR2Client())`
///    - Used for: Connection warmup, health checks
///
/// In this crate the first role is filled by whatever transport the configured
/// [`ServiceTransportFactory`] creates, and the second by [`HyperHttpClient`].
///
/// [`HyperHttpClient`]: crate::transport::HyperHttpClient
///
/// # Example
///
/// ```no_run
/// use venice_client::transport::{TransportClient, TransportClientResponse};
/// use venice_client::error::VeniceResult;
/// use async_trait::async_trait;
///
/// struct MyTransportClient;
///
/// #[async_trait]
/// impl TransportClient for MyTransportClient {
///     async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
///         // Implementation here
///         unimplemented!()
///     }
/// }
/// ```
#[async_trait]
pub trait TransportClient: Send + Sync {
    /// Perform HTTP GET request returning Venice transport response
    ///
    /// This method handles the full Venice protocol including:
    /// - D2 service discovery (if using D2 URLs)
    /// - Schema ID extraction from response headers
    /// - Compression strategy detection
    /// - Raw body retrieval
    ///
    /// **Java method**: `CompletableFuture<TransportClientResponse> get(String requestPath)`
    /// (D2TransportClient.java)
    ///
    /// # Arguments
    /// * `request_path` - The request path to fetch (e.g., `"/metadata/my_store"`).
    ///   - Service transports (from a [`ServiceTransportFactory`]): a relative
    ///     path; the service name is fixed at construction time.
    ///   - `HyperHttpClient`: a fully-qualified URL (e.g., `"http://host:port/path"`).
    ///
    /// # Returns
    /// `TransportClientResponse` with schema ID, compression, and body
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse>;

    /// Perform HTTP GET carrying the caller's per-call context.
    ///
    /// Implementations attach `ctx` to the outgoing request (see
    /// [`CallContext::apply_to`]). The default implementation delegates to
    /// `get()`, ignoring the context.
    async fn get_with_context(
        &self,
        request_path: &str,
        _ctx: &CallContext,
    ) -> VeniceResult<TransportClientResponse> {
        self.get(request_path).await
    }

    /// Perform HTTP POST request with headers and a body.
    ///
    /// Used by multi-key scatter-gather operations (batch get, compute).
    ///
    /// **Java method**: `CompletableFuture<TransportClientResponse> post(String url, Map<String,String> headers, byte[] body)`
    ///
    /// Default returns an error — implementations that support batch
    /// operations (e.g. `HyperHttpClient`) override this.
    async fn post(
        &self,
        request_path: &str,
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::ClientException(format!(
            "POST not supported for request path: {}",
            request_path
        )))
    }

    /// Perform HTTP POST request with headers and a body, carrying the caller's
    /// per-call context.
    ///
    /// Used by multi-key scatter-gather operations (batch get, compute).
    ///
    /// **Java method**: `CompletableFuture<TransportClientResponse> post(String url, Map<String,String> headers, byte[] body)`
    ///
    /// Default returns an error — implementations that support batch
    /// operations (e.g. `HyperHttpClient`) override this.
    async fn post_with_context(
        &self,
        request_path: &str,
        _ctx: &CallContext,
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::ClientException(format!(
            "POST with context not supported for request path: {}",
            request_path
        )))
    }

    /// Open the connections this transport reads `replica` with, before the first read.
    ///
    /// Connection warmup calls this for each replica of the store's current version and counts
    /// an error as a failed warmup, which it tries again at the next metadata refresh. The
    /// default sends `GET {replica}/health` through [`get`](Self::get).
    ///
    /// **Java**: `RequestBasedMetadata.warmupConnectionToInstances` sends that health check
    /// through its R2 client (RequestBasedMetadata.java lines 412-415), whose HTTP/2 connection
    /// to the replica then carries its GET and POST reads.
    async fn warm_up(&self, replica: &str) -> VeniceResult<()> {
        self.get(&format!("{replica}/health")).await.map(|_| ())
    }

    /// Whether this transport can send requests to `https://` URLs.
    ///
    /// Service discovery leaves out `https` hosts for a transport that cannot, as rest.li's D2
    /// leaves out the `https` scheme when SSL is not enabled (`isSSLEnabled`, which Venice's
    /// `D2ClientFactory` sets when it has an SSL factory). The default is `true`;
    /// [`HyperHttpClient`](crate::transport::HyperHttpClient) answers whether it has a TLS
    /// configuration.
    fn supports_https(&self) -> bool {
        true
    }
}

/// Creates the transport used to reach a named service.
///
/// Venice clients address two services by name rather than by host: the
/// cluster discovery service (`ClientConfig::cluster_discovery_d2_service`)
/// and the per-cluster server service it returns. The metadata layer asks the
/// factory for a transport for each name; how the name is resolved to hosts
/// (DNS, a registry, a fixed list) is up to the implementation.
///
/// Transports returned by the factory receive relative request paths such as
/// `/discover_cluster/my_store` or `/metadata/my_store`.
///
/// **Java equivalent**: constructing `D2TransportClient(serviceName, d2Client)`
#[async_trait]
pub trait ServiceTransportFactory: Send + Sync {
    /// Create a transport for `service_name`.
    ///
    /// `http_client` is the client's own HTTP transport (its TLS configuration
    /// and connection pools, `ClientConfig::http_client`). A factory that
    /// resolves the service name to hosts can send the actual requests through
    /// it; a factory with its own transport can ignore it.
    async fn create(
        &self,
        service_name: &str,
        http_client: Arc<dyn TransportClient>,
    ) -> VeniceResult<Arc<dyn TransportClient>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_transport_client_response() {
        let response = TransportClientResponse::new(1, CompressionStrategy::Gzip, vec![1, 2, 3]);
        assert_eq!(response.schema_id, 1);
        assert_eq!(response.compression_strategy, CompressionStrategy::Gzip);
        assert_eq!(response.body.as_ref(), &[1u8, 2, 3]);
        assert!(response.is_schema_id_valid());
    }

    #[test]
    fn test_transport_client_response_invalid_schema() {
        let response = TransportClientResponse::new(-1, CompressionStrategy::NoOp, vec![]);
        assert_eq!(response.schema_id, -1);
        assert!(!response.is_schema_id_valid());
    }

    #[test]
    fn test_transport_client_response_with_empty_body() {
        let response = TransportClientResponse::new(5, CompressionStrategy::Gzip, vec![]);
        assert_eq!(response.schema_id, 5);
        assert_eq!(response.body.len(), 0);
        assert!(response.is_schema_id_valid());
    }

    #[test]
    fn test_transport_client_response_all_compression_strategies() {
        let strategies = vec![
            CompressionStrategy::NoOp,
            CompressionStrategy::Gzip,
            CompressionStrategy::Zstd,
            CompressionStrategy::ZstdWithDict,
        ];

        for strategy in strategies {
            let response = TransportClientResponse::new(1, strategy, vec![1, 2, 3]);
            assert_eq!(response.compression_strategy, strategy);
        }
    }

    #[test]
    fn test_transport_client_response_with_large_schema_id() {
        let response = TransportClientResponse::new(999999, CompressionStrategy::NoOp, vec![]);
        assert_eq!(response.schema_id, 999999);
        assert!(response.is_schema_id_valid());
    }

    #[test]
    fn test_is_schema_id_valid_boundary_values() {
        use crate::meta::INVALID_VALUE_SCHEMA_ID;

        // Valid IDs (!= INVALID_VALUE_SCHEMA_ID which is -1)
        assert!(
            TransportClientResponse::new(0, CompressionStrategy::NoOp, vec![]).is_schema_id_valid()
        );
        assert!(
            TransportClientResponse::new(1, CompressionStrategy::NoOp, vec![]).is_schema_id_valid()
        );
        assert!(
            TransportClientResponse::new(i32::MAX, CompressionStrategy::NoOp, vec![])
                .is_schema_id_valid()
        );
        assert!(
            TransportClientResponse::new(-100, CompressionStrategy::NoOp, vec![])
                .is_schema_id_valid()
        );
        assert!(
            TransportClientResponse::new(i32::MIN, CompressionStrategy::NoOp, vec![])
                .is_schema_id_valid()
        );

        // Invalid ID (== INVALID_VALUE_SCHEMA_ID which is -1)
        assert!(
            !TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                vec![]
            )
            .is_schema_id_valid()
        );
        assert!(
            !TransportClientResponse::new(-1, CompressionStrategy::NoOp, vec![])
                .is_schema_id_valid()
        );
    }

    // ========== Default post / post_with_context tests ==========

    /// Minimal TransportClient that only implements `get`, relying on
    /// the trait's default `post` and `post_with_context` implementations.
    struct GetOnlyTransportClient;

    #[async_trait]
    impl TransportClient for GetOnlyTransportClient {
        async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
            Ok(TransportClientResponse::new(
                1,
                CompressionStrategy::NoOp,
                vec![],
            ))
        }
    }

    #[tokio::test]
    async fn test_default_post_returns_client_exception() {
        let client = GetOnlyTransportClient;
        let result = client
            .post("/storage/store_v1", HashMap::new(), vec![1, 2, 3])
            .await;
        match result {
            Err(VeniceError::ClientException(msg)) => {
                assert!(
                    msg.contains("POST not supported"),
                    "error should mention POST not supported, got: {msg}"
                );
                assert!(
                    msg.contains("/storage/store_v1"),
                    "error should contain request path, got: {msg}"
                );
            }
            other => panic!("expected ClientException, got: {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_default_post_with_context_returns_client_exception() {
        let client = GetOnlyTransportClient;
        let result = client
            .post_with_context(
                "/storage/store_v2",
                &CallContext::empty(),
                HashMap::new(),
                vec![],
            )
            .await;
        match result {
            Err(VeniceError::ClientException(msg)) => {
                assert!(
                    msg.contains("not supported"),
                    "error should mention not supported, got: {msg}"
                );
                assert!(
                    msg.contains("/storage/store_v2"),
                    "error should contain request path, got: {msg}"
                );
            }
            other => panic!("expected ClientException, got: {other:?}"),
        }
    }
}
