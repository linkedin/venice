//! Helix group routing strategy for Venice Fast Client.
//!
//! This module provides the Helix group round-robin routing strategy for selecting
//! replica instances when routing requests to Venice storage nodes. The routing strategy
//! distributes requests evenly across Helix groups for better load balancing and fault
//! tolerance.
//!
//! # Java Implementation Reference
//!
//! Based on:
//! - `com.linkedin.venice.fastclient.meta.AbstractClientRoutingStrategy` → [`ClientRoutingStrategy`] trait
//! - `com.linkedin.venice.fastclient.meta.HelixGroupRoutingStrategy` → [`HelixGroupRoutingStrategy`] struct
//!
//! # Architecture
//!
//! The routing system follows a trait-based architecture:
//! - [`ClientRoutingStrategy`]: Base trait defining the routing interface
//! - [`HelixGroupRoutingStrategy`]: Round-robin routing across Helix groups
//!
//! # Example
//!
//! ```no_run
//! use venice_client::meta::instance_health_monitor::InstanceHealthMonitor;
//! use venice_client::meta::instance_health_monitor_config::InstanceHealthMonitorConfig;
//! use venice_client::meta::helix_group_routing_strategy::{
//!     ClientRoutingStrategy, HelixGroupRoutingStrategy
//! };
//! use venice_client::transport::HyperHttpClient;
//! use std::collections::HashMap;
//! use std::sync::Arc;
//!
//! // Create routing strategy with health monitor
//! // TLS with no trusted roots: enough for plain `http://` replicas.
//! let tls_config = rustls::ClientConfig::builder()
//!     .with_root_certificates(rustls::RootCertStore::empty())
//!     .with_no_client_auth();
//! let http_client = Arc::new(HyperHttpClient::new(tls_config, std::time::Duration::from_secs(10), 4, 1).unwrap());
//! let health_monitor = InstanceHealthMonitor::new(InstanceHealthMonitorConfig::default(), http_client);
//! let mut strategy = HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
//!
//! // Update helix group information
//! let mut mapping = HashMap::new();
//! mapping.insert("http://host1:8080".to_string(), 0);
//! mapping.insert("http://host2:8080".to_string(), 1);
//! strategy.update_helix_group_info(mapping);
//!
//! // Get replica for request
//! let replicas = vec!["http://host1:8080".to_string(), "http://host2:8080".to_string()];
//! let selected = strategy.get_replicas(12345, 0, &replicas);
//! ```

use crate::client::request_context::RequestContext;
use crate::meta::helix_group_info::HelixGroupInfo;
use crate::meta::instance_health_monitor::{HealthMonitor, InstanceHealthMonitor};
use crate::metrics::MetricsSettings;
use crate::metrics::helix_group_stats::HelixGroupStats;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Base trait for client routing strategies.
///
/// Defines the interface for pluggable routing strategies that select replica instances
/// for serving requests. Implementations can use different algorithms like round-robin,
/// least-loaded, or custom heuristics.
///
/// Maps to `com.linkedin.venice.fastclient.meta.AbstractClientRoutingStrategy` in Java.
///
/// # Methods
///
/// - [`get_replicas`](Self::get_replicas): Select a replica from available instances
/// - [`update_helix_group_info`](Self::update_helix_group_info): Update Helix group membership information
/// - [`get_helix_group_id`](Self::get_helix_group_id): Determine Helix group ID for a request
/// - [`track_request`](Self::track_request): Track request for custom logic (metrics, load balancing)
///
/// # Example
///
/// ```no_run
/// use venice_client::client::request_context::RequestContext;
/// use venice_client::meta::instance_health_monitor::InstanceHealthMonitor;
/// use venice_client::meta::instance_health_monitor_config::InstanceHealthMonitorConfig;
/// use venice_client::meta::helix_group_routing_strategy::{ClientRoutingStrategy, HelixGroupRoutingStrategy};
/// use venice_client::transport::HyperHttpClient;
/// use std::collections::HashMap;
/// use std::sync::Arc;
///
/// // TLS with no trusted roots: enough for plain `http://` replicas.
/// let tls_config = rustls::ClientConfig::builder()
///     .with_root_certificates(rustls::RootCertStore::empty())
///     .with_no_client_auth();
/// let http_client = Arc::new(HyperHttpClient::new(tls_config, std::time::Duration::from_secs(10), 4, 1).unwrap());
/// let health_monitor = InstanceHealthMonitor::new(InstanceHealthMonitorConfig::default(), http_client);
/// let strategy = HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
///
/// let replicas = vec!["http://host1:8080".to_string()];
/// let selected = strategy.get_replicas(12345, 0, &replicas);
/// ```
pub trait ClientRoutingStrategy: Send + Sync {
    /// Select a replica from the available replica list.
    ///
    /// # Arguments
    ///
    /// * `request_id` - Unique request identifier
    /// * `group_id` - Preferred Helix group ID
    /// * `replicas` - List of available replica URLs
    ///
    /// # Returns
    ///
    /// Selected replica URL, or `None` if no suitable replica found
    fn get_replicas(&self, request_id: i64, group_id: i32, replicas: &[String]) -> Option<String>;

    /// Update Helix group information.
    ///
    /// Called when the routing table is refreshed with new group assignments.
    ///
    /// # Arguments
    ///
    /// * `instance_to_helix_group_id_map` - Mapping from instance URL to group ID
    fn update_helix_group_info(&self, instance_to_helix_group_id_map: HashMap<String, i32>);

    /// Get Helix group ID for a request.
    ///
    /// Used for retry requests to avoid the group assigned to the original request.
    ///
    /// # Arguments
    ///
    /// * `request_id` - Unique request identifier
    /// * `group_id_for_original_request` - Group ID used in the original request
    ///
    /// # Returns
    ///
    /// New group ID, or -1 if Helix group routing is not enabled
    fn get_helix_group_id(&self, request_id: i64, group_id_for_original_request: i32) -> i32;

    /// Track a request for custom logic.
    ///
    /// Called when a request is sent to perform custom tracking like metrics
    /// collection or load balancing updates.
    ///
    /// # Arguments
    ///
    /// * `request_context` - Request context containing request metadata
    ///
    /// # Returns
    ///
    /// `true` if the request was tracked, `false` otherwise
    fn track_request(&self, request_context: &RequestContext) -> bool;
}

/// Helix group round-robin routing strategy.
///
/// Assigns Helix groups via round-robin for even distribution. The fanout in multi-get
/// requests is performed using instances belonging to the assigned groups. If no instance
/// belonging to the selected group is found for a given partition, the instance with the
/// next group in the assigned ordering will be used.
///
/// Maps to `com.linkedin.venice.fastclient.meta.HelixGroupRoutingStrategy` in Java.
///
/// # Algorithm
///
/// 1. Assign a Helix group to each request using `request_id % group_count`
/// 2. Try to find a replica in the assigned group
/// 3. If not found, try the next group in round-robin order
/// 4. Repeat until all groups are exhausted or a healthy replica is found
/// 5. Filter out unhealthy/blocked instances using `InstanceHealthMonitor`
///
/// # Example
///
/// ```no_run
/// use venice_client::client::request_context::RequestContext;
/// use venice_client::meta::instance_health_monitor::InstanceHealthMonitor;
/// use venice_client::meta::instance_health_monitor_config::InstanceHealthMonitorConfig;
/// use venice_client::meta::helix_group_routing_strategy::{HelixGroupRoutingStrategy, ClientRoutingStrategy};
/// use venice_client::transport::HyperHttpClient;
/// use std::collections::HashMap;
/// use std::sync::Arc;
///
/// // TLS with no trusted roots: enough for plain `http://` replicas.
/// let tls_config = rustls::ClientConfig::builder()
///     .with_root_certificates(rustls::RootCertStore::empty())
///     .with_no_client_auth();
/// let http_client = Arc::new(HyperHttpClient::new(tls_config, std::time::Duration::from_secs(10), 4, 1).unwrap());
/// let health_monitor = InstanceHealthMonitor::new(InstanceHealthMonitorConfig::default(), http_client);
/// let mut strategy = HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
///
/// // Configure group membership
/// let mut mapping = HashMap::new();
/// mapping.insert("http://host1:8080".to_string(), 0);
/// mapping.insert("http://host2:8080".to_string(), 1);
/// mapping.insert("http://host3:8080".to_string(), 0);
/// strategy.update_helix_group_info(mapping);
///
/// // Route request - will select from group based on request_id
/// let replicas = vec![
///     "http://host1:8080".to_string(),
///     "http://host2:8080".to_string(),
///     "http://host3:8080".to_string(),
/// ];
/// let selected = strategy.get_replicas(12345, 0, &replicas);
/// println!("Selected replica: {:?}", selected);
/// ```
#[derive(Clone)]
pub struct HelixGroupRoutingStrategy {
    helix_group_info: Arc<Mutex<HelixGroupInfo>>,
    instance_health_monitor: Arc<dyn HealthMonitor>,
    helix_group_stats: HelixGroupStats,
}

impl HelixGroupRoutingStrategy {
    /// Create a new Helix group routing strategy.
    ///
    /// # Arguments
    ///
    /// * `instance_health_monitor` - Health monitor for filtering unhealthy instances
    /// * `store_name` - Store name for metrics tracking
    ///
    /// The strategy's metrics use the default metric naming; see
    /// [`HelixGroupStats::new`].
    pub fn new(instance_health_monitor: Arc<InstanceHealthMonitor>, store_name: String) -> Self {
        Self::with_metrics_settings(
            instance_health_monitor,
            store_name,
            &MetricsSettings::default(),
        )
    }

    /// Like [`new`](Self::new), with the metric naming of the client config.
    pub(crate) fn with_metrics_settings(
        instance_health_monitor: Arc<InstanceHealthMonitor>,
        store_name: String,
        metrics_settings: &MetricsSettings,
    ) -> Self {
        let helix_group_stats = HelixGroupStats::with_settings(store_name, metrics_settings);
        Self {
            helix_group_info: Arc::new(Mutex::new(HelixGroupInfo::default())),
            instance_health_monitor,
            helix_group_stats,
        }
    }

    /// Create a new Helix group routing strategy with a custom health monitor.
    ///
    /// This constructor is useful for testing with mock health monitors.
    ///
    /// # Arguments
    ///
    /// * `health_monitor` - Health monitor trait object for filtering unhealthy instances
    /// * `store_name` - Store name for metrics tracking
    #[cfg(test)]
    pub fn new_with_monitor(health_monitor: Arc<dyn HealthMonitor>, store_name: String) -> Self {
        let helix_group_stats = HelixGroupStats::new(store_name);
        Self {
            helix_group_info: Arc::new(Mutex::new(HelixGroupInfo::default())),
            instance_health_monitor: health_monitor,
            helix_group_stats,
        }
    }

    /// Get the number of Helix groups.
    pub fn get_group_count(&self) -> usize {
        let info = self.helix_group_info.lock().unwrap();
        info.group_ids.len()
    }
}

impl ClientRoutingStrategy for HelixGroupRoutingStrategy {
    fn get_replicas(&self, _request_id: i64, group_id: i32, replicas: &[String]) -> Option<String> {
        let info = self.helix_group_info.lock().unwrap();

        if replicas.is_empty() || info.is_empty() {
            return None;
        }

        // Select replicas from the selected group, going down the groups if more replicas are needed
        let group_count = info.group_ids.len();
        let group_ids = &info.group_ids;
        let instance_to_group_mapping = &info.instance_to_helix_group_id_map;

        for i in 0..group_count {
            let tmp_group_id = group_ids[(i + group_id as usize) % group_count];

            for replica in replicas {
                if let Some(&replica_group_id) = instance_to_group_mapping.get(replica)
                    && replica_group_id == tmp_group_id
                    && self.instance_health_monitor.is_request_allowed(replica)
                {
                    return Some(replica.clone());
                }
            }
        }

        None
    }

    fn update_helix_group_info(&self, instance_to_helix_group_id_map: HashMap<String, i32>) {
        let new_info = HelixGroupInfo::new(instance_to_helix_group_id_map);
        let mut info = self.helix_group_info.lock().unwrap();
        *info = new_info;
    }

    fn get_helix_group_id(&self, request_id: i64, group_id_for_original_request: i32) -> i32 {
        let info = self.helix_group_info.lock().unwrap();

        if info.is_empty() {
            return -1;
        }

        let group_count = info.group_ids.len();
        let mut new_group_id = (request_id as usize % group_count) as i32;

        if new_group_id == group_id_for_original_request {
            new_group_id = ((group_id_for_original_request + 1) as usize % group_count) as i32;
        }

        new_group_id
    }

    fn track_request(&self, request_context: &RequestContext) -> bool {
        let request_type = request_context.get_request_type();

        // Only track multi-key requests to monitor group load
        if request_type.is_single_get() {
            return false;
        }

        // Don't track retry requests - they can be significantly smaller than original requests
        if request_context.is_retry_request() {
            return false;
        }

        let group_id = request_context.get_helix_group_id();
        if group_id < 0 {
            // Invalid group ID
            return false;
        }

        // Record metrics
        let group_count = {
            let info = self.helix_group_info.lock().unwrap();
            info.group_ids.len()
        };

        self.helix_group_stats.record_group_num(group_count);
        self.helix_group_stats.record_group_request(group_id);

        // Track the latency per group (matches Java implementation lines 105-109)
        // Java: long startTimeInNS = System.nanoTime();
        //       requestContext.getResultFuture().whenComplete((ignored1, ignored2) -> {
        //           helixGroupStats.recordGroupResponseWaitingTime(groupId, LatencyUtils.getElapsedTimeFromNSToMS(startTimeInNS));
        //       });

        // Capture start time for latency measurement (equivalent to System.nanoTime())
        let start_time = tokio::time::Instant::now();

        // Clone stats for the callback closure
        let stats = self.helix_group_stats.clone();

        // Register callback to measure latency when request completes
        // This is equivalent to Java's whenComplete()
        request_context.when_complete(Box::new(move || {
            // Calculate elapsed time in milliseconds (equivalent to LatencyUtils.getElapsedTimeFromNSToMS)
            let elapsed_ms = start_time.elapsed().as_secs_f64() * 1000.0;
            stats.record_group_response_waiting_time(group_id, elapsed_ms);
        }));

        true
    }
}

#[cfg(test)]
#[path = "helix_group_routing_strategy_tests.rs"]
mod tests;
