//! Least-loaded client routing strategy for Venice Fast Client.
//!
//! This module provides a routing strategy that selects the replica with the fewest
//! pending requests, providing dynamic load balancing based on actual request latency.
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.fastclient.meta.LeastLoadedClientRoutingStrategy`
//!
//! - `LeastLoadedClientRoutingStrategy` (Java line 19) → [`LeastLoadedRoutingStrategy`]
//! - `LeastLoadedClientRoutingStrategy(InstanceHealthMonitor)` (Java lines 22-24) → [`LeastLoadedRoutingStrategy::new`]
//! - `getReplicas(long, int, List<String>)` (Java lines 26-56) → [`ClientRoutingStrategy::get_replicas`]
//!
//! ## Differences from Java
//!
//! - Java filters after the shuffle; Rust filters before it (equivalent outcome).
//! - `update_helix_group_info`, `get_helix_group_id`, `track_request` are inherited as
//!   no-ops from `AbstractClientRoutingStrategy` in Java; explicitly no-op here.

use crate::client::request_context::RequestContext;
use crate::meta::helix_group_routing_strategy::ClientRoutingStrategy;
use crate::meta::instance_health_monitor::HealthMonitor;
use crate::meta::load_controller::{next_random, next_rng_seed};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

/// Least-loaded client routing strategy.
///
/// Routes requests to the replica with the fewest pending requests from
/// the local client's perspective.
///
/// Java: `LeastLoadedClientRoutingStrategy extends AbstractClientRoutingStrategy`
/// (LeastLoadedClientRoutingStrategy.java:19)
///
/// # Behavior (Java lines 10-17)
///
/// 1. Picks uniformly at random among equally loaded replicas, as Java's shuffle does.
/// 2. Skips any blocked instance (unhealthy or overloaded).
/// 3. Sorts available replicas by pending request count and selects the least loaded.
pub struct LeastLoadedRoutingStrategy {
    /// Java: `instanceHealthMonitor` field (LeastLoadedClientRoutingStrategy.java:20)
    instance_health_monitor: Arc<dyn HealthMonitor>,
    /// SplitMix64 state for the shuffle that breaks ties between equally loaded replicas.
    rng: AtomicU64,
}

impl LeastLoadedRoutingStrategy {
    /// Java: constructor (LeastLoadedClientRoutingStrategy.java:22-24)
    pub fn new(instance_health_monitor: Arc<dyn HealthMonitor>) -> Self {
        Self {
            instance_health_monitor,
            rng: AtomicU64::new(next_rng_seed()),
        }
    }
}

impl ClientRoutingStrategy for LeastLoadedRoutingStrategy {
    /// Java: `getReplicas` (LeastLoadedClientRoutingStrategy.java:27-54)
    fn get_replicas(
        &self,
        _request_id: i64,
        _group_id: i32,
        replicas: &[String],
    ) -> Option<String> {
        // Java line 28-30: if (replicas.isEmpty()) return null
        if replicas.is_empty() {
            return None;
        }

        // Java lines 34, 40-44: copy + filter blocked instances
        // (combined copy and filter; Java copies first then removes via iterator)
        let mut avail_replicas: Vec<&String> = replicas
            .iter()
            .filter(|r| self.instance_health_monitor.is_request_allowed(r))
            .collect();

        // Java lines 45-47: if (availReplicas.isEmpty()) return null
        if avail_replicas.is_empty() {
            return None;
        }

        // Java line 38: Collections.shuffle(availReplicas). The stable sort below keeps the shuffled
        // order among equally loaded replicas, so each of them is equally likely to be picked.
        for i in (1..avail_replicas.len()).rev() {
            let j = ((next_random(&self.rng) * (i + 1) as f64) as usize).min(i);
            avail_replicas.swap(i, j);
        }

        // Java line 54: availReplicas.sort(Comparator.comparingInt(instanceHealthMonitor::getPendingRequestCounter))
        avail_replicas.sort_by_key(|r| self.instance_health_monitor.get_pending_request_counter(r));

        // Java line 54: return availReplicas.get(0)
        Some(avail_replicas[0].clone())
    }

    fn update_helix_group_info(&self, _instance_to_helix_group_id_map: HashMap<String, i32>) {
        // No-op: LeastLoaded strategy doesn't use Helix group information
    }

    fn get_helix_group_id(&self, _request_id: i64, _group_id_for_original_request: i32) -> i32 {
        // Helix group routing not enabled for least-loaded strategy
        -1
    }

    fn track_request(&self, _request_context: &RequestContext) -> bool {
        // No custom tracking for least-loaded strategy
        false
    }
}

#[cfg(test)]
#[path = "least_loaded_routing_strategy_tests.rs"]
mod tests;
