use super::*;
use crate::meta::instance_health_monitor::HealthMonitor;
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

const INSTANCE1: &str = "https://instance1:1234";
const INSTANCE2: &str = "https://instance2:1234";
const INSTANCE3: &str = "https://instance3:1234";

/// Mock health monitor that supports both blocking and pending request counts.
#[derive(Clone)]
struct MockHealthMonitor {
    blocked_instances: Arc<Mutex<HashSet<String>>>,
    pending_counts: Arc<Mutex<HashMap<String, u32>>>,
}

impl MockHealthMonitor {
    fn new() -> Self {
        Self {
            blocked_instances: Arc::new(Mutex::new(HashSet::new())),
            pending_counts: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn block_instance(&self, instance: &str) {
        self.blocked_instances
            .lock()
            .unwrap()
            .insert(instance.to_string());
    }

    fn set_pending_count(&self, instance: &str, count: u32) {
        self.pending_counts
            .lock()
            .unwrap()
            .insert(instance.to_string(), count);
    }
}

impl HealthMonitor for MockHealthMonitor {
    fn is_request_allowed(&self, instance: &str) -> bool {
        !self.blocked_instances.lock().unwrap().contains(instance)
    }

    fn get_pending_request_counter(&self, instance: &str) -> u32 {
        self.pending_counts
            .lock()
            .unwrap()
            .get(instance)
            .copied()
            .unwrap_or(0)
    }
}

#[test]
fn test_empty_replicas_returns_none() {
    let monitor = Arc::new(MockHealthMonitor::new());
    let strategy = LeastLoadedRoutingStrategy::new(monitor);
    assert!(strategy.get_replicas(0, 0, &[]).is_none());
}

#[test]
fn test_single_replica_returned() {
    let monitor = Arc::new(MockHealthMonitor::new());
    let strategy = LeastLoadedRoutingStrategy::new(monitor);
    let replicas = vec![INSTANCE1.to_string()];
    let result = strategy.get_replicas(0, 0, &replicas);
    assert_eq!(result, Some(INSTANCE1.to_string()));
}

#[test]
fn test_blocked_instance_skipped() {
    let monitor = Arc::new(MockHealthMonitor::new());
    monitor.block_instance(INSTANCE1);
    let strategy = LeastLoadedRoutingStrategy::new(monitor);

    let replicas = vec![INSTANCE1.to_string(), INSTANCE2.to_string()];
    let result = strategy.get_replicas(0, 0, &replicas);
    assert_eq!(result, Some(INSTANCE2.to_string()));
}

#[test]
fn test_all_blocked_returns_none() {
    let monitor = Arc::new(MockHealthMonitor::new());
    monitor.block_instance(INSTANCE1);
    monitor.block_instance(INSTANCE2);
    let strategy = LeastLoadedRoutingStrategy::new(monitor);

    let replicas = vec![INSTANCE1.to_string(), INSTANCE2.to_string()];
    assert!(strategy.get_replicas(0, 0, &replicas).is_none());
}

#[test]
fn test_least_loaded_selected() {
    let monitor = Arc::new(MockHealthMonitor::new());
    monitor.set_pending_count(INSTANCE1, 10);
    monitor.set_pending_count(INSTANCE2, 2);
    monitor.set_pending_count(INSTANCE3, 5);
    let strategy = LeastLoadedRoutingStrategy::new(monitor);

    let replicas = vec![
        INSTANCE1.to_string(),
        INSTANCE2.to_string(),
        INSTANCE3.to_string(),
    ];

    // Should always pick the least loaded regardless of request_id
    for i in 0..20 {
        let result = strategy.get_replicas(i, 0, &replicas);
        assert_eq!(result, Some(INSTANCE2.to_string()));
    }
}

#[test]
fn test_least_loaded_with_blocked() {
    let monitor = Arc::new(MockHealthMonitor::new());
    // Instance2 has lowest load but is blocked
    monitor.set_pending_count(INSTANCE1, 10);
    monitor.set_pending_count(INSTANCE2, 1);
    monitor.set_pending_count(INSTANCE3, 5);
    monitor.block_instance(INSTANCE2);
    let strategy = LeastLoadedRoutingStrategy::new(monitor);

    let replicas = vec![
        INSTANCE1.to_string(),
        INSTANCE2.to_string(),
        INSTANCE3.to_string(),
    ];

    for i in 0..20 {
        let result = strategy.get_replicas(i, 0, &replicas);
        assert_eq!(result, Some(INSTANCE3.to_string()));
    }
}

#[test]
fn test_equal_load_distributes_via_request_id() {
    let monitor = Arc::new(MockHealthMonitor::new());
    let strategy = LeastLoadedRoutingStrategy::new(monitor);

    let replicas = vec![
        INSTANCE1.to_string(),
        INSTANCE2.to_string(),
        INSTANCE3.to_string(),
    ];

    // With equal loads (all 0), different request_ids should rotate selection
    let mut seen = HashSet::new();
    for i in 0..3 {
        if let Some(result) = strategy.get_replicas(i, 0, &replicas) {
            seen.insert(result);
        }
    }
    // With 3 replicas and request_ids 0,1,2, rotation should hit all 3
    assert_eq!(
        seen.len(),
        3,
        "Expected all 3 replicas, but saw: {:?}",
        seen
    );
}

#[test]
fn test_helix_group_id_returns_negative() {
    let monitor = Arc::new(MockHealthMonitor::new());
    let strategy = LeastLoadedRoutingStrategy::new(monitor);
    assert_eq!(strategy.get_helix_group_id(0, 0), -1);
}

#[test]
fn test_update_helix_group_info_is_noop() {
    let monitor = Arc::new(MockHealthMonitor::new());
    let strategy = LeastLoadedRoutingStrategy::new(monitor);
    // Should not panic
    strategy.update_helix_group_info(HashMap::new());
}
