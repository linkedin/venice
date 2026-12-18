//! D2 Service Discovery Response
//!
//! This module contains the response structure returned by the Venice cluster discovery endpoint.
//!
//! # Java Implementation Reference
//!
//! Based on:
//! - `com.linkedin.venice.controllerapi.D2ServiceDiscoveryResponse`
//! - `com.linkedin.venice.controllerapi.ControllerResponse` (parent class)
//!
//! **Java files**:
//! - `/venice/internal/venice-client-common/src/main/java/com/linkedin/venice/controllerapi/D2ServiceDiscoveryResponse.java`
//! - `/venice/internal/venice-client-common/src/main/java/com/linkedin/venice/controllerapi/ControllerResponse.java`

use crate::error::{VeniceError, VeniceResult};
use serde::{Deserialize, Serialize};

/// D2 Service Discovery Response
///
/// This response extends `ControllerResponse` in Java, inheriting base fields like cluster, name, error, etc.
/// The discover_cluster endpoint returns this structure with D2 service information.
///
/// # Fields
///
/// ## From ControllerResponse (inherited in Java)
/// - `cluster`: The actual Venice cluster name (required)
/// - `name`: Store or resource name (optional)
/// - `error`: Error message if request failed (optional)
/// - `errorType`: Type of error if present (optional)
///
/// ## From D2ServiceDiscoveryResponse (own fields)
/// - `d2Service`: D2 service name for client routing
/// - `serverD2Service`: D2 service name used by servers
/// - `zkAddress`: ZooKeeper connection string
/// - `kafkaBootstrapServers`: Kafka broker connection string
///
/// # Example
///
/// ```
/// use venice_client::meta::D2ServiceDiscoveryResponse;
///
/// // Successful response
/// let response_json = r#"{
///   "cluster": "prod-cluster-1",
///   "name": "my_store",
///   "d2Service": "venice-prod",
///   "serverD2Service": "venice-server-prod",
///   "zkAddress": "zk1:2181,zk2:2181",
///   "kafkaBootstrapServers": "kafka1:9092,kafka2:9092"
/// }"#;
///
/// let response: D2ServiceDiscoveryResponse = serde_json::from_str(response_json).unwrap();
/// assert!(!response.is_error());
/// assert_eq!(response.get_cluster().unwrap(), "prod-cluster-1");
///
/// // Error response
/// let error_json = r#"{
///   "cluster": null,
///   "name": "missing_store",
///   "error": "Store not found",
///   "errorType": "NO_STORE"
/// }"#;
///
/// let error_response: D2ServiceDiscoveryResponse = serde_json::from_str(error_json).unwrap();
/// assert!(error_response.is_error());
/// ```
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct D2ServiceDiscoveryResponse {
    // ========== Fields from ControllerResponse (base class in Java) ==========
    /// Venice cluster name
    /// **Java**: `protected String cluster` in ControllerResponse
    #[serde(rename = "cluster", default)]
    pub cluster: Option<String>,

    /// Store or resource name
    /// **Java**: `protected String name` in ControllerResponse
    #[serde(rename = "name", default)]
    pub name: Option<String>,

    /// Error message if the request failed
    /// **Java**: `private String error` in ControllerResponse
    #[serde(rename = "error", default)]
    pub error: Option<String>,

    /// Error type classification
    /// **Java**: `private ErrorType errorType` in ControllerResponse
    /// Rust uses String instead of enum for simplicity
    #[serde(rename = "errorType", default)]
    pub error_type: Option<String>,

    // ========== Fields from D2ServiceDiscoveryResponse ==========
    /// D2 service name for client-side routing
    /// **Java**: `String d2Service` in D2ServiceDiscoveryResponse
    #[serde(rename = "d2Service", default)]
    pub d2_service: Option<String>,

    /// D2 service name used by Venice servers
    /// **Java**: `String serverD2Service` in D2ServiceDiscoveryResponse
    #[serde(rename = "serverD2Service", default)]
    pub server_d2_service: Option<String>,

    /// ZooKeeper connection address
    /// **Java**: `String zkAddress` in D2ServiceDiscoveryResponse
    #[serde(rename = "zkAddress", default)]
    pub zk_address: Option<String>,

    /// Kafka bootstrap servers connection string
    /// **Java**: `String kafkaBootstrapServers` in D2ServiceDiscoveryResponse
    #[serde(rename = "kafkaBootstrapServers", default)]
    pub kafka_bootstrap_servers: Option<String>,
}

impl D2ServiceDiscoveryResponse {
    /// Check if the response indicates an error
    ///
    /// **Java**: `public boolean isError()` in ControllerResponse (line 29)
    ///
    /// # Example
    ///
    /// ```
    /// # use venice_client::meta::D2ServiceDiscoveryResponse;
    /// let response = D2ServiceDiscoveryResponse {
    ///     cluster: Some("test".to_string()),
    ///     name: None,
    ///     error: Some("Failed".to_string()),
    ///     error_type: Some("TIMEOUT".to_string()),
    ///     d2_service: None,
    ///     server_d2_service: None,
    ///     zk_address: None,
    ///     kafka_bootstrap_servers: None,
    /// };
    /// assert!(response.is_error());
    /// ```
    pub fn is_error(&self) -> bool {
        self.error.is_some()
    }

    /// Get the cluster name, returning an error if not present
    ///
    /// **Java**: `public String getCluster()` in ControllerResponse (line 33)
    ///
    /// # Errors
    ///
    /// Returns `VeniceError::ServiceDiscovery` if cluster field is None
    ///
    /// # Example
    ///
    /// ```
    /// # use venice_client::meta::D2ServiceDiscoveryResponse;
    /// let response = D2ServiceDiscoveryResponse {
    ///     cluster: Some("prod-cluster".to_string()),
    ///     name: None,
    ///     error: None,
    ///     error_type: None,
    ///     d2_service: None,
    ///     server_d2_service: None,
    ///     zk_address: None,
    ///     kafka_bootstrap_servers: None,
    /// };
    /// assert_eq!(response.get_cluster().unwrap(), "prod-cluster");
    /// ```
    pub fn get_cluster(&self) -> VeniceResult<String> {
        self.cluster.clone().ok_or_else(|| {
            VeniceError::ServiceDiscovery(
                "D2 service discovery response missing 'cluster' field".to_string(),
            )
        })
    }

    /// Get the D2 service name
    ///
    /// **Java**: `public String getD2Service()` in D2ServiceDiscoveryResponse (line 12)
    pub fn get_d2_service(&self) -> Option<&str> {
        self.d2_service.as_deref()
    }

    /// Get the server D2 service name
    ///
    /// **Java**: `public String getServerD2Service()` in D2ServiceDiscoveryResponse (line 20)
    pub fn get_server_d2_service(&self) -> Option<&str> {
        self.server_d2_service.as_deref()
    }

    /// Get the error message
    ///
    /// **Java**: `public String getError()` in ControllerResponse (line 59)
    pub fn get_error(&self) -> Option<&str> {
        self.error.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_successful_response_deserialization() {
        let json = r#"{
            "cluster": "prod-cluster",
            "name": "test_store",
            "d2Service": "venice-prod",
            "serverD2Service": "venice-server",
            "zkAddress": "zk1:2181",
            "kafkaBootstrapServers": "kafka1:9092"
        }"#;

        let response: D2ServiceDiscoveryResponse = serde_json::from_str(json).unwrap();
        assert!(!response.is_error());
        assert_eq!(response.get_cluster().unwrap(), "prod-cluster");
        assert_eq!(response.get_d2_service().unwrap(), "venice-prod");
        assert_eq!(response.get_server_d2_service().unwrap(), "venice-server");
    }

    #[test]
    fn test_error_response_deserialization() {
        let json = r#"{
            "cluster": null,
            "name": "missing_store",
            "error": "Store not found",
            "errorType": "NO_STORE"
        }"#;

        let response: D2ServiceDiscoveryResponse = serde_json::from_str(json).unwrap();
        assert!(response.is_error());
        assert_eq!(response.get_error().unwrap(), "Store not found");
        assert_eq!(response.error_type.as_deref().unwrap(), "NO_STORE");
    }

    #[test]
    fn test_minimal_response() {
        let json = r#"{"cluster": "test"}"#;
        let response: D2ServiceDiscoveryResponse = serde_json::from_str(json).unwrap();
        assert!(!response.is_error());
        assert_eq!(response.get_cluster().unwrap(), "test");
    }

    #[test]
    fn test_missing_cluster() {
        let json = r#"{"name": "test"}"#;
        let response: D2ServiceDiscoveryResponse = serde_json::from_str(json).unwrap();
        assert!(response.get_cluster().is_err());
    }

    #[test]
    fn test_all_fields_present() {
        let json = r#"{
            "cluster": "prod-cluster",
            "name": "test_store",
            "d2Service": "venice-prod",
            "serverD2Service": "venice-server-prod",
            "zkAddress": "zk1:2181,zk2:2181,zk3:2181",
            "kafkaBootstrapServers": "kafka1:9092,kafka2:9092"
        }"#;

        let response: D2ServiceDiscoveryResponse = serde_json::from_str(json).unwrap();

        assert_eq!(response.cluster, Some("prod-cluster".to_string()));
        assert_eq!(response.name, Some("test_store".to_string()));
        assert_eq!(response.d2_service, Some("venice-prod".to_string()));
        assert_eq!(
            response.server_d2_service,
            Some("venice-server-prod".to_string())
        );
        assert_eq!(
            response.zk_address,
            Some("zk1:2181,zk2:2181,zk3:2181".to_string())
        );
        assert_eq!(
            response.kafka_bootstrap_servers,
            Some("kafka1:9092,kafka2:9092".to_string())
        );
    }

    #[test]
    fn test_get_server_d2_service() {
        let response = D2ServiceDiscoveryResponse {
            cluster: Some("test-cluster".to_string()),
            name: None,
            error: None,
            error_type: None,
            d2_service: Some("venice-test".to_string()),
            server_d2_service: Some("venice-server-test".to_string()),
            zk_address: None,
            kafka_bootstrap_servers: None,
        };

        assert_eq!(response.get_server_d2_service(), Some("venice-server-test"));
        assert_eq!(response.get_d2_service(), Some("venice-test"));
    }

    #[test]
    fn test_get_error() {
        let response = D2ServiceDiscoveryResponse {
            cluster: None,
            name: Some("test".to_string()),
            error: Some("Store not found".to_string()),
            error_type: Some("NO_STORE".to_string()),
            d2_service: None,
            server_d2_service: None,
            zk_address: None,
            kafka_bootstrap_servers: None,
        };

        assert_eq!(response.get_error(), Some("Store not found"));
        assert!(response.is_error());
    }

    #[test]
    fn test_get_error_when_none() {
        let response = D2ServiceDiscoveryResponse {
            cluster: Some("test".to_string()),
            name: None,
            error: None,
            error_type: None,
            d2_service: None,
            server_d2_service: None,
            zk_address: None,
            kafka_bootstrap_servers: None,
        };

        assert_eq!(response.get_error(), None);
        assert!(!response.is_error());
    }

    #[test]
    fn test_get_cluster_error_when_none() {
        let response = D2ServiceDiscoveryResponse {
            cluster: None,
            name: None,
            error: None,
            error_type: None,
            d2_service: None,
            server_d2_service: None,
            zk_address: None,
            kafka_bootstrap_servers: None,
        };

        let result = response.get_cluster();
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            VeniceError::ServiceDiscovery(_)
        ));
    }

    #[test]
    fn test_d2_service_fields_none() {
        let response = D2ServiceDiscoveryResponse {
            cluster: Some("test".to_string()),
            name: None,
            error: None,
            error_type: None,
            d2_service: None,
            server_d2_service: None,
            zk_address: None,
            kafka_bootstrap_servers: None,
        };

        assert_eq!(response.get_d2_service(), None);
        assert_eq!(response.get_server_d2_service(), None);
    }

    #[test]
    fn test_serialize_response() {
        let response = D2ServiceDiscoveryResponse {
            cluster: Some("test-cluster".to_string()),
            name: Some("test_store".to_string()),
            d2_service: Some("venice-test".to_string()),
            server_d2_service: Some("venice-server-test".to_string()),
            zk_address: Some("zk1:2181".to_string()),
            kafka_bootstrap_servers: Some("kafka1:9092".to_string()),
            error: None,
            error_type: None,
        };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("test-cluster"));
        assert!(json.contains("venice-test"));
    }
}
