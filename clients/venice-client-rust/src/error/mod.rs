//! Error types for Venice Fast Client.
//!
//! This module defines all error types used throughout the Venice client implementation.
//! All errors use `thiserror` for automatic `Error` trait derivation and `From` conversions.
//!
//! # Error Hierarchy
//!
//! The main error type is [`VeniceError`], which is an enum containing all possible
//! error conditions that can occur when interacting with Venice stores.
//!
//! # Common Error Categories
//!
//! - **Client Errors**: `ClientException`, `FactoryNotStarted`
//! - **Store Errors**: `NoStoreException`
//! - **Metadata Errors**: `MetadataError`, `MetadataFetchFailed`, `SchemaNotFound`
//! - **Network Errors**: `HttpError`, `Timeout`
//! - **Serialization Errors**: `SerializationError`, `DeserializationError`, `AvroError`
//!
//! # Example
//!
//! ```
//! use venice_client::VeniceError;
//!
//! fn process_data(data: &[u8]) -> Result<(), VeniceError> {
//!     if data.is_empty() {
//!         return Err(VeniceError::ClientException("Empty data".to_string()));
//!     }
//!     Ok(())
//! }
//!
//! match process_data(&[]) {
//!     Ok(_) => println!("Success"),
//!     Err(VeniceError::ClientException(msg)) => println!("Client error: {}", msg),
//!     Err(e) => println!("Other error: {}", e),
//! }
//! ```
//!
//! # Java Exception Mapping
//!
//! Based on: `com.linkedin.venice.client.exceptions`

use thiserror::Error;

/// Main error type for Venice Fast Client operations.
///
/// This enum encompasses all error conditions that can occur during Venice client operations.
/// It uses `thiserror` for automatic `Error` trait implementation and provides `From`
/// conversions for common error types.
///
/// # Variants
///
/// ## Client Errors
/// - `ClientException`: General client error
/// - `FactoryNotStarted`: Factory not started before use
/// - `ConfigError`: Configuration error
///
/// ## Store Errors
/// - `NoStoreException`: Store doesn't exist
/// - `ServiceDiscovery`: Service discovery failed
///
/// ## Metadata Errors
/// - `MetadataError`: General metadata error
/// - `MetadataFetchFailed`: Failed to fetch metadata
/// - `SchemaNotFound`: Requested schema version not found
/// - `InvalidMetadataResponse`: Server returned invalid metadata
///
/// ## Network Errors
/// - `HttpError`: HTTP request failed
/// - `RoutingError`: Routing error
/// - `Timeout`: Operation timed out
///
/// ## Serialization Errors
/// - `SerializationError`: Failed to serialize data
/// - `DeserializationError`: Failed to deserialize data
/// - `AvroError`: Avro-specific error
/// - `JsonError`: JSON parsing error
///
/// # Example
///
/// ```
/// use venice_client::VeniceError;
///
/// fn check_store_exists(store_name: &str) -> Result<(), VeniceError> {
///     if store_name.is_empty() {
///         return Err(VeniceError::NoStoreException("Empty store name".to_string()));
///     }
///     Ok(())
/// }
/// ```
/// `#[non_exhaustive]` so adding a variant later is not a breaking change. Adding the attribute
/// itself is breaking: downstream matches must gain a wildcard arm.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum VeniceError {
    #[error("Venice client exception: {0}")]
    ClientException(String),

    #[error("Store not found: {0}")]
    NoStoreException(String),

    #[error("Service discovery error: {0}")]
    ServiceDiscovery(String),

    #[error("Factory not started: {0}")]
    FactoryNotStarted(String),

    #[error("Configuration error: {0}")]
    ConfigError(String),

    #[error("Invalid HTTP method: {0}")]
    InvalidHttpMethod(String),

    #[error("Unsupported key store type: {0}")]
    UnsupportedKeyStoreType(String),

    #[error("Metadata error: {0}")]
    MetadataError(String),

    #[error("Metadata fetch failed: {0}")]
    MetadataFetchFailed(String),

    #[error("Schema not found: version {0}")]
    SchemaNotFound(i32),

    #[error("Schema error: {0}")]
    SchemaError(String),

    #[error("Invalid metadata response: {0}")]
    InvalidMetadataResponse(String),

    #[error("Routing error: {0}")]
    RoutingError(String),

    #[error("Transport error: {0}")]
    TransportError(#[source] anyhow::Error),

    /// Server returned a non-success HTTP status that carries meaning beyond "failed": the
    /// health monitor and the load controllers key off the exact code, so it must survive to
    /// them rather than being flattened into [`VeniceError::TransportError`].
    ///
    /// The built-in HTTP transport identifies a GET by its replica, not its full URI.
    ///
    /// Java: `TransportClientCallback.completeFuture` preserves the raw status.
    #[error("HTTP {status} from '{request_path}'")]
    HttpStatus { status: u16, request_path: String },

    #[error("Key not found")]
    KeyNotFound,

    /// HTTP 429 Too Many Requests — server rate-limited the client.
    ///
    /// **Java equivalent**: `VeniceClientRateExceededException`
    #[error("Rate exceeded (HTTP 429)")]
    RateExceeded,

    #[error("HTTP error: {0}")]
    HttpError(#[from] hyper::Error),

    #[error("HTTP header error: {0}")]
    HttpHeaderError(#[from] hyper::header::InvalidHeaderValue),

    #[error("I/O error: {0}")]
    IoError(#[from] std::io::Error),

    #[error("Tokio join error: {0}")]
    TokioJoinError(#[from] tokio::task::JoinError),

    #[error("Serialization error: {0}")]
    SerializationError(String),

    #[error("Deserialization error: {0}")]
    DeserializationError(String),

    #[error("JSON error: {0}")]
    JsonError(#[from] serde_json::Error),

    #[error("Avro error: {0}")]
    AvroError(String),

    #[error("URL parse error: {0}")]
    UrlParseError(#[from] url::ParseError),

    #[error("Timeout error")]
    Timeout,

    /// Request exceeded `routing_request_default_timeout_ms`, which also means the instance was
    /// marked suspicious. Distinct from the generic [`VeniceError::Timeout`] (e.g. the
    /// transport layer's own `request_timeout`).
    /// Java: `SC_GONE` (InstanceHealthMonitor.java).
    #[error("Routing request timeout (routing_request_default_timeout_ms exceeded)")]
    RoutingTimeout,

    /// A failure reported by an extension installed on the client, such as a
    /// [`MetadataExtension`](crate::meta::MetadataExtension) or a
    /// [`ServiceTransportFactory`](crate::transport::ServiceTransportFactory)
    /// supplied by the application.
    #[error("Extension error: {0}")]
    ExtensionError(String),

    #[error("Unknown error: {0}")]
    Unknown(String),
}

impl VeniceError {
    /// Check if this is a NoStoreException
    pub fn is_no_store_exception(&self) -> bool {
        matches!(self, VeniceError::NoStoreException(_))
    }

    /// Check if this is a recoverable error
    pub fn is_recoverable(&self) -> bool {
        matches!(
            self,
            VeniceError::Timeout
                | VeniceError::RoutingTimeout
                | VeniceError::HttpError(_)
                | VeniceError::MetadataFetchFailed(_)
        )
    }
}

// Convenience type alias
pub type VeniceResult<T> = Result<T, VeniceError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_display() {
        let err = VeniceError::ClientException("test error".to_string());
        assert!(err.to_string().contains("test error"));

        let err = VeniceError::NoStoreException("store1".to_string());
        assert!(err.to_string().contains("store1"));

        let err = VeniceError::Timeout;
        assert_eq!(err.to_string(), "Timeout error");
    }

    #[test]
    fn test_is_no_store_exception() {
        assert!(VeniceError::NoStoreException("test".to_string()).is_no_store_exception());
        assert!(!VeniceError::Timeout.is_no_store_exception());
        assert!(!VeniceError::ClientException("test".to_string()).is_no_store_exception());
    }

    #[test]
    fn test_is_recoverable() {
        assert!(VeniceError::Timeout.is_recoverable());
        assert!(VeniceError::MetadataFetchFailed("test".to_string()).is_recoverable());

        assert!(!VeniceError::NoStoreException("test".to_string()).is_recoverable());
        assert!(!VeniceError::ClientException("test".to_string()).is_recoverable());
        assert!(!VeniceError::ConfigError("test".to_string()).is_recoverable());
    }

    #[test]
    fn test_all_error_variants() {
        // Test that all variants can be created and displayed
        let errors = vec![
            VeniceError::ClientException("test".into()),
            VeniceError::NoStoreException("store".into()),
            VeniceError::ServiceDiscovery("discovery".into()),
            VeniceError::FactoryNotStarted("factory".into()),
            VeniceError::ConfigError("config".into()),
            VeniceError::InvalidHttpMethod("method".into()),
            VeniceError::UnsupportedKeyStoreType("type".into()),
            VeniceError::MetadataError("metadata_err".into()),
            VeniceError::MetadataFetchFailed("fetch".into()),
            VeniceError::SchemaNotFound(1),
            VeniceError::SchemaError("schema".into()),
            VeniceError::InvalidMetadataResponse("metadata".into()),
            VeniceError::RoutingError("route".into()),
            VeniceError::RateExceeded,
            VeniceError::Timeout,
            VeniceError::SerializationError("ser".into()),
            VeniceError::DeserializationError("deser".into()),
            VeniceError::AvroError("avro".into()),
            VeniceError::ExtensionError("extension".into()),
            VeniceError::Unknown("unknown".into()),
        ];

        for err in errors {
            // Ensure all variants can be converted to string
            let _ = err.to_string();
        }
    }

    #[test]
    fn test_schema_not_found_display() {
        let err = VeniceError::SchemaNotFound(5);
        let msg = err.to_string();
        assert!(msg.contains("5"));
    }

    #[test]
    fn test_error_from_conversions() {
        // Test From implementations
        let json_err = serde_json::from_str::<Vec<u8>>("invalid").unwrap_err();
        let venice_err: VeniceError = json_err.into();
        assert!(matches!(venice_err, VeniceError::JsonError(_)));

        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "test");
        let venice_err: VeniceError = io_err.into();
        assert!(matches!(venice_err, VeniceError::IoError(_)));
    }

    #[test]
    fn test_error_debug_impl() {
        let err = VeniceError::ClientException("test".to_string());
        let debug_str = format!("{:?}", err);
        assert!(debug_str.contains("ClientException"));
        assert!(debug_str.contains("test"));
    }

    #[test]
    fn test_venice_result_type() {
        // Test VeniceResult type alias
        fn returns_ok() -> VeniceResult<i32> {
            Ok(42)
        }

        fn returns_err() -> VeniceResult<i32> {
            Err(VeniceError::Timeout)
        }

        let ok_result = returns_ok();
        assert_eq!(ok_result.unwrap(), 42);

        let err_result = returns_err();
        assert!(err_result.is_err());
    }
}
