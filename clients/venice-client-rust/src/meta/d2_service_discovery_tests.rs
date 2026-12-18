use super::*;
use async_trait::async_trait;

/// Creates a standard success response for testing
fn create_success_response() -> D2ServiceDiscoveryResponse {
    D2ServiceDiscoveryResponse {
        cluster: Some("test-cluster".to_string()),
        name: Some("test_store".to_string()),
        error: None,
        error_type: None,
        d2_service: Some("venice-test".to_string()),
        server_d2_service: Some("venice-server-test".to_string()),
        zk_address: Some("zk1:2181".to_string()),
        kafka_bootstrap_servers: Some("kafka1:9092".to_string()),
    }
}

/// Creates an error response for testing
fn create_error_response(error: &str, error_type: &str) -> D2ServiceDiscoveryResponse {
    D2ServiceDiscoveryResponse {
        cluster: None,
        name: Some("test_store".to_string()),
        error: Some(error.to_string()),
        error_type: Some(error_type.to_string()),
        d2_service: None,
        server_d2_service: None,
        zk_address: None,
        kafka_bootstrap_servers: None,
    }
}

use crate::meta::types::INVALID_VALUE_SCHEMA_ID;
use crate::transport::{CompressionStrategy, TransportClientResponse};

struct MockSuccessHttpClient;

#[async_trait]
impl TransportClient for MockSuccessHttpClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        let response = create_success_response();
        let body = serde_json::to_vec(&response).unwrap();
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            body,
        ))
    }
}

#[tokio::test]
async fn test_find_success() {
    let discovery = D2ServiceDiscovery::new();
    let client = Arc::new(MockSuccessHttpClient);

    let result = discovery.find(client, "test_store").await.unwrap();

    assert_eq!(result.get_cluster().unwrap(), "test-cluster");
    assert_eq!(result.get_d2_service().unwrap(), "venice-test");
    assert_eq!(
        result.get_server_d2_service().unwrap(),
        "venice-server-test"
    );
}

#[tokio::test]
async fn test_find_with_retry_disabled() {
    let discovery = D2ServiceDiscovery::new();
    let client = Arc::new(MockSuccessHttpClient);

    let result = discovery
        .find_with_retry(client, "test_store", false)
        .await
        .unwrap();

    assert_eq!(result.get_cluster().unwrap(), "test-cluster");
}

struct MockRetryHttpClient {
    attempts: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl TransportClient for MockRetryHttpClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        let attempts = self
            .attempts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;

        // Fail first 2 attempts, succeed on 3rd
        if attempts < 3 {
            return Err(VeniceError::ClientException(
                "Temporary failure".to_string(),
            ));
        }

        let response = create_success_response();
        let body = serde_json::to_vec(&response).unwrap();
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            body,
        ))
    }
}

#[tokio::test]
async fn test_find_with_retry_eventually_succeeds() {
    let discovery = D2ServiceDiscovery::with_retry_config(5, Duration::from_millis(10));
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let client = Arc::new(MockRetryHttpClient {
        attempts: attempts.clone(),
    });

    let result = discovery.find(client, "test_store").await.unwrap();

    assert_eq!(result.get_cluster().unwrap(), "test-cluster");
    assert_eq!(attempts.load(std::sync::atomic::Ordering::Relaxed), 3); // Should have tried 3 times
}

struct MockStoreNotFoundClient;

#[async_trait]
impl TransportClient for MockStoreNotFoundClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::NoStoreException("Store not found".to_string()))
    }
}

#[tokio::test]
async fn test_find_store_not_found() {
    let discovery = D2ServiceDiscovery::new();
    let client = Arc::new(MockStoreNotFoundClient);

    let result = discovery.find(client, "missing_store").await;

    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::NoStoreException(msg) => {
            assert!(msg.contains("missing_store"));
        }
        _ => panic!("Expected NoStoreException"),
    }
}

struct MockErrorResponseClient;

#[async_trait]
impl TransportClient for MockErrorResponseClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        let response = create_error_response("Store is disabled", "DISABLED_STORE");
        let body = serde_json::to_vec(&response).unwrap();
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            body,
        ))
    }
}

#[tokio::test]
async fn test_find_with_error_response() {
    let discovery = D2ServiceDiscovery::new();
    let client = Arc::new(MockErrorResponseClient);

    let result = discovery.find(client, "disabled_store").await;

    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::ServiceDiscovery(msg) => {
            assert!(msg.contains("Store is disabled"));
            assert!(msg.contains("DISABLED_STORE"));
        }
        _ => panic!("Expected ServiceDiscovery error"),
    }
}

struct MockInvalidJsonClient;

#[async_trait]
impl TransportClient for MockInvalidJsonClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            b"invalid json {".to_vec(),
        ))
    }
}

#[tokio::test]
async fn test_find_with_invalid_json() {
    let discovery = D2ServiceDiscovery::new();
    let client = Arc::new(MockInvalidJsonClient);

    let result = discovery.find(client, "test_store").await;

    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::ServiceDiscovery(msg) => {
            assert!(msg.contains("Failed to parse"));
        }
        _ => panic!("Expected ServiceDiscovery error"),
    }
}

struct MockAllFailuresClient;

#[async_trait]
impl TransportClient for MockAllFailuresClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::ClientException("Network error".to_string()))
    }
}

#[tokio::test]
async fn test_find_all_retries_exhausted() {
    let discovery = D2ServiceDiscovery::with_retry_config(3, Duration::from_millis(5));
    let client = Arc::new(MockAllFailuresClient);

    let result = discovery.find(client, "test_store").await;

    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::ServiceDiscovery(msg) => {
            assert!(msg.contains("after 3 attempts"));
        }
        _ => panic!("Expected ServiceDiscovery error"),
    }
}

#[test]
fn test_default_trait() {
    let discovery1 = D2ServiceDiscovery::default();
    let discovery2 = D2ServiceDiscovery::new();

    assert_eq!(discovery1.max_retry_attempts, discovery2.max_retry_attempts);
    assert_eq!(discovery1.retry_delay, discovery2.retry_delay);
    assert_eq!(discovery1.request_timeout, discovery2.request_timeout);
}

#[test]
fn test_with_retry_config() {
    let discovery = D2ServiceDiscovery::with_retry_config(5, Duration::from_millis(50));

    assert_eq!(discovery.max_retry_attempts, 5);
    assert_eq!(discovery.retry_delay, Duration::from_millis(50));
    assert_eq!(discovery.request_timeout, Duration::from_secs(1));
}

#[test]
fn test_is_store_not_found_error() {
    for not_found in [
        VeniceError::KeyNotFound,
        VeniceError::HttpStatus {
            status: 404,
            request_path: "/discover_cluster/test_store".to_string(),
        },
        VeniceError::NoStoreException("test".to_string()),
    ] {
        assert!(
            D2ServiceDiscovery::is_store_not_found_error(&not_found),
            "{not_found:?}"
        );
    }
    // Other failures are retried, whatever their text says.
    for other in [
        VeniceError::HttpStatus {
            status: 500,
            request_path: "http://router-404:1404/discover_cluster/test_store".to_string(),
        },
        VeniceError::ClientException("Store not found".to_string()),
        VeniceError::ClientException("Store does not exist".to_string()),
        VeniceError::Timeout,
    ] {
        assert!(
            !D2ServiceDiscovery::is_store_not_found_error(&other),
            "{other:?}"
        );
    }
}

/// Fails the first attempt with `first_error`, then finds the store.
struct MockFirstErrorClient {
    first_error: std::sync::Mutex<Option<VeniceError>>,
}

#[async_trait]
impl TransportClient for MockFirstErrorClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        if let Some(error) = self.first_error.lock().unwrap().take() {
            return Err(error);
        }
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            serde_json::to_vec(&create_success_response()).unwrap(),
        ))
    }
}

/// Java treats only the router's 404 as a missing store (D2ServiceDiscovery.java lines 62-71) and
/// retries any other failure, here a 500 from a router whose name contains "404".
#[tokio::test]
async fn only_a_404_stops_discovery_as_a_missing_store() {
    let discovery = D2ServiceDiscovery::with_retry_config(5, Duration::from_millis(1));
    let transient = VeniceError::HttpStatus {
        status: 500,
        request_path: "http://router-404:1404/discover_cluster/test_store".to_string(),
    };
    let client = Arc::new(MockFirstErrorClient {
        first_error: std::sync::Mutex::new(Some(transient)),
    });
    discovery
        .find(client, "test_store")
        .await
        .expect("a 500 is retried");

    let client = Arc::new(MockFirstErrorClient {
        first_error: std::sync::Mutex::new(Some(VeniceError::KeyNotFound)),
    });
    match discovery.find(client, "missing_store").await {
        Err(VeniceError::NoStoreException(msg)) => assert!(msg.contains("missing_store"), "{msg}"),
        other => panic!("expected NoStoreException, got {other:?}"),
    }
}

struct MockErrorNoTypeClient;

#[async_trait]
impl TransportClient for MockErrorNoTypeClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        let response = D2ServiceDiscoveryResponse {
            cluster: None,
            name: Some("test_store".to_string()),
            error: Some("Generic error".to_string()),
            error_type: None,
            d2_service: None,
            server_d2_service: None,
            zk_address: None,
            kafka_bootstrap_servers: None,
        };
        let body = serde_json::to_vec(&response).unwrap();
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            body,
        ))
    }
}

#[tokio::test]
async fn test_find_with_error_response_no_type() {
    let discovery = D2ServiceDiscovery::new();
    let client = Arc::new(MockErrorNoTypeClient);

    let result = discovery.find(client, "test_store").await;

    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::ServiceDiscovery(msg) => {
            assert!(msg.contains("Generic error"));
            assert!(!msg.contains("Error type:"));
        }
        _ => panic!("Expected ServiceDiscovery error"),
    }
}

#[tokio::test]
async fn test_find_with_retry_disabled_failure() {
    let discovery = D2ServiceDiscovery::new();
    let client = Arc::new(MockAllFailuresClient);

    let result = discovery.find_with_retry(client, "test_store", false).await;

    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::ServiceDiscovery(msg) => {
            assert!(msg.contains("after 1 attempts"));
        }
        _ => panic!("Expected ServiceDiscovery error"),
    }
}

struct MockSpecialCharsHttpClient;

#[async_trait]
impl TransportClient for MockSpecialCharsHttpClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        let response = D2ServiceDiscoveryResponse {
            cluster: Some("test-cluster".to_string()),
            name: Some("store-with-special-chars".to_string()),
            error: None,
            error_type: None,
            d2_service: Some("venice-test".to_string()),
            server_d2_service: Some("venice-server-test".to_string()),
            zk_address: Some("zk1:2181".to_string()),
            kafka_bootstrap_servers: Some("kafka1:9092".to_string()),
        };
        let body = serde_json::to_vec(&response).unwrap();
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            body,
        ))
    }
}

struct MockInvalidStoreNameClient;

#[async_trait]
impl TransportClient for MockInvalidStoreNameClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        // Return an error response for invalid store names
        let response = D2ServiceDiscoveryResponse {
            cluster: None,
            name: None,
            error: Some(
                "Invalid store name: only alphanumeric, hyphens, underscores, and dots allowed"
                    .to_string(),
            ),
            error_type: Some("INVALID_STORE_NAME".to_string()),
            d2_service: None,
            server_d2_service: None,
            zk_address: None,
            kafka_bootstrap_servers: None,
        };
        let body = serde_json::to_vec(&response).unwrap();
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            body,
        ))
    }
}

#[tokio::test]
async fn test_store_name_with_special_chars() {
    let discovery = D2ServiceDiscovery::new();

    // Test VALID special characters that are allowed in store names
    let valid_test_cases = vec![
        "store-with-dashes",
        "store_with_underscores",
        "store.with.dots",
        "store123",
        "UPPERCASE_STORE",
        "MixedCase_Store-123",
    ];

    for store_name in valid_test_cases {
        let client = Arc::new(MockSpecialCharsHttpClient);

        let result = discovery.find(client, store_name).await;

        assert!(
            result.is_ok(),
            "Should handle valid store name '{}' successfully",
            store_name
        );

        let response = result.unwrap();
        assert_eq!(response.get_d2_service().unwrap(), "venice-test");
        assert_eq!(
            response.get_server_d2_service().unwrap(),
            "venice-server-test"
        );
    }

    // Test INVALID characters that should NOT be allowed in store names
    let invalid_test_cases = vec![
        ("store with spaces", "spaces"),
        ("store/with/slashes", "slashes"),
        ("store\\with\\backslashes", "backslashes"),
        ("store:with:colons", "colons"),
        ("store@symbol", "at symbol"),
        ("store#hash", "hash symbol"),
    ];

    for (store_name, reason) in invalid_test_cases {
        let client = Arc::new(MockInvalidStoreNameClient);

        let result = discovery.find(client, store_name).await;

        // These should result in errors from the discovery service
        assert!(
            result.is_err(),
            "Store name '{}' with {} should result in error",
            store_name,
            reason
        );

        match result.unwrap_err() {
            VeniceError::ServiceDiscovery(msg) => {
                // Verify error message contains expected information
                assert!(
                    msg.contains("Invalid store name"),
                    "Error should mention invalid store name for '{}': {}",
                    store_name,
                    msg
                );
                assert!(
                    msg.contains("INVALID_STORE_NAME"),
                    "Error should include error type for '{}': {}",
                    store_name,
                    msg
                );
            }
            _ => panic!(
                "Expected ServiceDiscovery error for invalid store name '{}'",
                store_name
            ),
        }
    }
}

#[tokio::test]
async fn test_empty_store_name() {
    let discovery = D2ServiceDiscovery::new();
    let client = Arc::new(MockSuccessHttpClient);

    let result = discovery.find(client, "").await;

    // Should return an error for empty store name
    assert!(result.is_err(), "Empty store name should result in error");

    match result.unwrap_err() {
        VeniceError::ClientException(msg) => {
            assert_eq!(msg, "store_name cannot be empty");
        }
        _ => panic!("Expected ClientException error for empty store name"),
    }
}

struct MockTimeoutHttpClient;

#[async_trait]
impl TransportClient for MockTimeoutHttpClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        // Simulate a request that never completes so that the caller's timeout logic is exercised
        std::future::pending::<VeniceResult<TransportClientResponse>>().await
    }
}

/// Uses `start_paused = true` to pause Tokio's clock so all timer-based operations
/// (timeouts, retry delays) auto-advance instantly with zero wall-clock delay.
#[tokio::test(start_paused = true)]
async fn test_find_with_timeout() {
    // Create discovery with default timeout (1 second) and limited retries
    let discovery = D2ServiceDiscovery::with_retry_config(3, Duration::from_millis(10));
    let client = Arc::new(MockTimeoutHttpClient);

    let result = discovery.find_with_retry(client, "test_store", true).await;

    // Should fail after exhausting all retry attempts due to timeouts
    assert!(
        result.is_err(),
        "Request should fail due to timeout on all retry attempts"
    );

    match result.unwrap_err() {
        VeniceError::ServiceDiscovery(msg) => {
            assert_eq!(
                msg,
                "Failed to find D2 service for store 'test_store' after 3 attempts"
            );
        }
        _ => panic!("Expected ServiceDiscovery error for timeout"),
    }
}
