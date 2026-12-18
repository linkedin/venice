//! D2 Service Discovery
//!
//! This module provides functionality to discover the proper D2 service name for a given Venice store
//! through the default D2 service discovery endpoint.
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.client.store.D2ServiceDiscovery`
//!
//! **Java file**: `/venice/clients/venice-thin-client/src/main/java/com/linkedin/venice/client/store/D2ServiceDiscovery.java`
//!
//! # Architecture
//!
//! ```text
//! Client Request
//!   ↓
//! D2ServiceDiscovery::find()
//!   ↓ (with retry logic)
//! TransportClient.get("discover_cluster/{store_name}")
//!   ↓
//! D2 Service Discovery Endpoint
//!   ↓
//! D2ServiceDiscoveryResponse
//! ```

use crate::error::{VeniceError, VeniceResult};
use crate::meta::d2_service_discovery_response::D2ServiceDiscoveryResponse;
use crate::transport::TransportClient;
use log::{error, info, warn};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;

// Java: public static final String TYPE_D2_SERVICE_DISCOVERY = "discover_cluster";
const TYPE_D2_SERVICE_DISCOVERY: &str = "discover_cluster";

/// Single attempt (no retry)
const NO_RETRY_MAX_ATTEMPTS: usize = 1;

/// D2 Service Discovery client
///
/// This class is used to find the proper D2 service name for the given store through
/// the cluster discovery service's `/discover_cluster` endpoint.
///
/// **Java equivalent**: `com.linkedin.venice.client.store.D2ServiceDiscovery`
/// (D2ServiceDiscovery.java lines 24-103)
///
/// # Example
///
/// ```no_run
/// use venice_client::meta::D2ServiceDiscovery;
/// use venice_client::transport::{ServiceTransportFactory, TransportClient};
/// use std::sync::Arc;
///
/// # async fn example(
/// #     factory: Arc<dyn ServiceTransportFactory>,
/// #     http_client: Arc<dyn TransportClient>,
/// # ) -> venice_client::VeniceResult<()> {
/// // A transport addressing the cluster discovery service
/// let transport_client = factory.create("venice-discovery", http_client).await?;
/// let discovery = D2ServiceDiscovery::new();
///
/// // Find D2 service for a store with retry
/// let response = discovery
///     .find(transport_client, "my_store")
///     .await?;
///
/// println!("Discovered cluster: {}", response.get_cluster()?);
/// # Ok(())
/// # }
/// ```
pub struct D2ServiceDiscovery {
    /// Request path prefix for discovery endpoint
    /// **Java**: `public static final String TYPE_D2_SERVICE_DISCOVERY = "discover_cluster"`
    /// (D2ServiceDiscovery.java line 43)
    request_path_prefix: String,

    /// Maximum retry attempts
    /// **Java**: Hardcoded as 10 in find() method (line 50)
    max_retry_attempts: usize,

    /// Retry delay between attempts
    /// **Java**: 100ms sleep (line 58)
    retry_delay: Duration,

    /// Request timeout
    /// **Java**: 1 second timeout (line 60)
    request_timeout: Duration,
}

impl D2ServiceDiscovery {
    /// Create a new D2ServiceDiscovery instance with default settings
    ///
    /// **Java constructor**: `public D2ServiceDiscovery()`
    /// (D2ServiceDiscovery.java lines 33-35)
    pub fn new() -> Self {
        Self {
            request_path_prefix: TYPE_D2_SERVICE_DISCOVERY.to_string(),
            max_retry_attempts: 10,
            retry_delay: Duration::from_millis(100),
            request_timeout: Duration::from_secs(1),
        }
    }

    /// Create a custom D2ServiceDiscovery with specified retry settings
    pub fn with_retry_config(max_attempts: usize, retry_delay: Duration) -> Self {
        Self {
            request_path_prefix: TYPE_D2_SERVICE_DISCOVERY.to_string(),
            max_retry_attempts: max_attempts,
            retry_delay,
            request_timeout: Duration::from_secs(1),
        }
    }

    /// Find D2 service for a store with retry enabled
    ///
    /// **Java method**: `public D2ServiceDiscoveryResponse find(D2TransportClient client, String storeName)`
    /// (D2ServiceDiscovery.java lines 45-47)
    ///
    /// # Arguments
    /// * `client` - HTTP client for making requests (simple JSON endpoint, not Venice-specific)
    /// * `store_name` - Name of the Venice store
    ///
    /// # Returns
    /// D2ServiceDiscoveryResponse with cluster and service information
    ///
    /// # Errors
    /// - `ServiceDiscovery` - If discovery fails after all retry attempts
    /// - `NoStoreException` - If store doesn't exist (404 response)
    pub async fn find(
        &self,
        client: Arc<dyn TransportClient>,
        store_name: &str,
    ) -> VeniceResult<D2ServiceDiscoveryResponse> {
        self.find_with_retry(client, store_name, true).await
    }

    /// Find D2 service for a store with configurable retry
    ///
    /// **Java method**: `public D2ServiceDiscoveryResponse find(D2TransportClient client, String storeName, boolean retryOnFailure)`
    /// (D2ServiceDiscovery.java lines 49-102)
    ///
    /// # Arguments
    /// * `client` - HTTP client for making requests (simple JSON endpoint, not Venice-specific)
    /// * `store_name` - Name of the Venice store
    /// * `retry_on_failure` - Whether to retry on failure
    ///
    /// # Returns
    /// D2ServiceDiscoveryResponse with cluster and service information
    ///
    /// # Errors
    /// - `ServiceDiscovery` - If discovery fails after all retry attempts
    /// - `NoStoreException` - If store doesn't exist (404 response)
    pub async fn find_with_retry(
        &self,
        client: Arc<dyn TransportClient>,
        store_name: &str,
        retry_on_failure: bool,
    ) -> VeniceResult<D2ServiceDiscoveryResponse> {
        if store_name.is_empty() {
            return Err(VeniceError::ClientException(
                "store_name cannot be empty".to_string(),
            ));
        }
        // Determine max attempts based on retry flag
        // **Java**: int maxAttempts = retryOnFailure ? 10 : 1; (line 50)
        let max_attempts = if retry_on_failure {
            self.max_retry_attempts
        } else {
            NO_RETRY_MAX_ATTEMPTS
        };

        // Construct request path
        // **Java**: String requestPath = TYPE_D2_SERVICE_DISCOVERY + "/" + storeName; (line 51)
        let request_path = format!("/{}/{}", self.request_path_prefix, store_name);

        // Track if store was not found (to short-circuit retry)
        let mut store_not_found = false;

        // Retry loop
        // **Java**: for (int attempt = 0; attempt < maxAttempts; ++attempt) (line 55)
        for attempt in 0..max_attempts {
            // Sleep between retry attempts (skip first attempt)
            // **Java**: if (attempt > 0) { time.sleep(100); } (lines 57-59)
            if attempt > 0 {
                sleep(self.retry_delay).await;
                info!(
                    "[D2 Discovery] Retry attempt {}/{} for store '{}'",
                    attempt + 1,
                    max_attempts,
                    store_name
                );
            }

            // Make HTTP request with timeout
            // **Java**: TransportClientResponse response = client.get(requestPath, requestHeaders).get(1, TimeUnit.SECONDS); (line 60)
            // Note: response body contains simple JSON; we extract body from TransportClientResponse
            let response_body = match tokio::time::timeout(
                self.request_timeout,
                client.get(&request_path),
            )
            .await
            {
                Ok(Ok(response)) => response.body,
                Ok(Err(e)) => {
                    // Check if this is a 404 (store not found)
                    // **Java**: if (response == null) { storeNotFound = true; break; } (lines 62-71)
                    if Self::is_store_not_found_error(&e) {
                        store_not_found = true;
                        break;
                    }

                    // Log and retry for other errors
                    // **Java**: LOGGER.warn(...) (lines 81-86)
                    warn!(
                        "[D2 Discovery] Failed to find D2 service for '{}', attempt {}/{}, reason: {}",
                        store_name,
                        attempt + 1,
                        max_attempts,
                        e
                    );
                    continue;
                }
                Err(_) => {
                    // Timeout
                    // **Java**: catch (TimeoutException | ExecutionException e) (line 80)
                    error!(
                        "[D2 Discovery] Timeout finding D2 service for '{}', attempt {}/{} (timeout: {:?})",
                        store_name,
                        attempt + 1,
                        max_attempts,
                        self.request_timeout
                    );
                    continue;
                }
            };

            // Parse response as JSON
            // **Java**: D2ServiceDiscoveryResponse result = OBJECT_MAPPER.readValue(response.getBody(), D2ServiceDiscoveryResponse.class); (lines 72-73)
            let discovery_response: D2ServiceDiscoveryResponse =
                match serde_json::from_slice(&response_body) {
                    Ok(resp) => resp,
                    Err(e) => {
                        // **Java**: catch (Exception e) { throw new ServiceDiscoveryException(...); } (lines 92-94)
                        return Err(VeniceError::ServiceDiscovery(format!(
                            "Failed to parse D2 service discovery response for store '{}': {}",
                            store_name, e
                        )));
                    }
                };

            // Check if response contains an error
            // **Java**: if (result.isError()) { throw new VeniceException(result.getError()); } (lines 74-76)
            if discovery_response.is_error() {
                let error_msg = discovery_response.get_error().unwrap_or("Unknown error");
                let error_type_str = if let Some(ref et) = discovery_response.error_type {
                    format!(". Error type: {}", et)
                } else {
                    String::new()
                };
                return Err(VeniceError::ServiceDiscovery(format!(
                    "D2 service discovery returned error for store '{}': {}{}",
                    store_name, error_msg, error_type_str
                )));
            }

            // Success! Log and return
            // **Java**: LOGGER.info("Found d2 service {} for {}", result.getD2Service(), storeName); (line 77)
            if let Some(server_d2_service) = discovery_response.get_server_d2_service() {
                info!(
                    "[D2 Discovery] Found Venice server D2 service '{}' for store '{}'",
                    server_d2_service, store_name
                );
            }

            return Ok(discovery_response);
        }

        // All retry attempts exhausted
        if store_not_found {
            // Short circuit the retry if the store is not found
            // **Java**: if (storeNotFound) { throw new ServiceDiscoveryException(new VeniceNoStoreException(storeName)); } (lines 96-99)
            return Err(VeniceError::NoStoreException(format!(
                "Store '{}' does not exist (404 response)",
                store_name
            )));
        }

        // Generic failure after all retries
        // **Java**: throw new ServiceDiscoveryException("Failed to find d2 service for " + storeName + " after " + maxAttempts + " attempts"); (lines 100-101)
        Err(VeniceError::ServiceDiscovery(format!(
            "Failed to find D2 service for store '{}' after {} attempts",
            store_name, max_attempts
        )))
    }

    /// Whether an error means the store does not exist: the router answered 404, which the
    /// transport returns as `KeyNotFound`, or a transport reported a missing store. Any other
    /// failure is retried, whatever its message says, since an error's text includes the request
    /// URL.
    ///
    /// **Java**: `if (response == null)`, a null response being the router's 404
    /// (D2ServiceDiscovery.java lines 62-71)
    fn is_store_not_found_error(error: &VeniceError) -> bool {
        matches!(
            error,
            VeniceError::KeyNotFound
                | VeniceError::HttpStatus { status: 404, .. }
                | VeniceError::NoStoreException(_)
        )
    }
}

impl Default for D2ServiceDiscovery {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "d2_service_discovery_tests.rs"]
mod tests;
