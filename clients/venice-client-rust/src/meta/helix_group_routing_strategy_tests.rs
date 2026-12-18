use super::*;
use crate::client::request_context::RequestType;
use crate::meta::instance_health_monitor::HealthMonitor;
use crate::meta::instance_health_monitor_config::InstanceHealthMonitorConfig;
use crate::transport::HyperHttpClient;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};

fn make_health_monitor() -> InstanceHealthMonitor {
    let http_client = Arc::new(HyperHttpClient::new_insecure());
    InstanceHealthMonitor::new(InstanceHealthMonitorConfig::default(), http_client)
}

// Test constants matching Java test file
const INSTANCE1: &str = "https://instance1:1234";
const INSTANCE2: &str = "https://instance2:1234";
const INSTANCE3: &str = "https://instance3:1234";

/// Mock health monitor for testing.
///
/// Simple mock implementation that allows configuring which instances are blocked.
/// This replaces the need for a mocking framework like mockall.
#[derive(Clone)]
struct MockHealthMonitor {
    blocked_instances: Arc<std::sync::Mutex<HashSet<String>>>,
}

impl MockHealthMonitor {
    fn new() -> Self {
        Self {
            blocked_instances: Arc::new(std::sync::Mutex::new(HashSet::new())),
        }
    }

    fn block_instance(&self, instance: &str) {
        self.blocked_instances
            .lock()
            .unwrap()
            .insert(instance.to_string());
    }
}

impl HealthMonitor for MockHealthMonitor {
    fn is_request_allowed(&self, instance: &str) -> bool {
        !self.blocked_instances.lock().unwrap().contains(instance)
    }
}

/// Helper to create standard helix group info mapping for tests.
/// Maps to getHelixGroupInfo() in Java test (lines 41-48).
fn get_helix_group_info() -> HashMap<String, i32> {
    let mut mapping = HashMap::new();
    mapping.insert(INSTANCE1.to_string(), 0);
    mapping.insert(INSTANCE2.to_string(), 1);
    mapping.insert(INSTANCE3.to_string(), 2);
    mapping
}

/// Test: Basic strategy creation (not in Java tests - Rust-specific).
#[test]
fn test_helix_group_routing_strategy_creation() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());

    assert_eq!(strategy.get_group_count(), 0);
}

/// Test: Update helix group info (not in Java tests - Rust-specific).
#[test]
fn test_helix_group_routing_strategy_update_info() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());

    let mut mapping = HashMap::new();
    mapping.insert("http://host1:8080".to_string(), 0);
    mapping.insert("http://host2:8080".to_string(), 1);
    strategy.update_helix_group_info(mapping);

    assert_eq!(strategy.get_group_count(), 2);
}

/// Test: Get replicas with round-robin distribution.
/// Java test: testGetReplicasWithRoundRobin (lines 70-76).
#[test]
fn test_get_replicas_with_round_robin() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
    strategy.update_helix_group_info(get_helix_group_info());

    let replicas = vec![
        INSTANCE1.to_string(),
        INSTANCE2.to_string(),
        INSTANCE3.to_string(),
    ];

    // Request 0 should select group 0 (instance1)
    let group_id = strategy.get_helix_group_id(0, -1);
    assert_eq!(group_id, 0);
    let selected = strategy.get_replicas(0, group_id, &replicas);
    assert_eq!(selected, Some(INSTANCE1.to_string()));

    // Request 1 should select group 1 (instance2)
    let group_id = strategy.get_helix_group_id(1, -1);
    assert_eq!(group_id, 1);
    let selected = strategy.get_replicas(1, group_id, &replicas);
    assert_eq!(selected, Some(INSTANCE2.to_string()));

    // Request 2 should select group 2 (instance3)
    let group_id = strategy.get_helix_group_id(2, -1);
    assert_eq!(group_id, 2);
    let selected = strategy.get_replicas(2, group_id, &replicas);
    assert_eq!(selected, Some(INSTANCE3.to_string()));

    // Request 3 should wrap around to group 0 (instance1)
    let group_id = strategy.get_helix_group_id(3, -1);
    assert_eq!(group_id, 0);
    let selected = strategy.get_replicas(3, group_id, &replicas);
    assert_eq!(selected, Some(INSTANCE1.to_string()));
}

/// Test: Get replicas with blocked instances.
/// Java test: testGetReplicaWithBlockedInstances (lines 79-86).
///
/// Uses a simple mock health monitor to simulate blocked instances.
/// The Java test uses Mockito to do this.
#[test]
fn test_get_replica_with_blocked_instances() {
    // Create a mock health monitor and block instance2
    let mock_monitor = MockHealthMonitor::new();
    mock_monitor.block_instance(INSTANCE2);

    // Create strategy with mocked health monitor
    let strategy = HelixGroupRoutingStrategy::new_with_monitor(
        Arc::new(mock_monitor),
        "test_store".to_string(),
    );
    strategy.update_helix_group_info(get_helix_group_info());

    let replicas = vec![
        INSTANCE1.to_string(),
        INSTANCE2.to_string(),
        INSTANCE3.to_string(),
    ];

    // Request 0 should select group 0 (instance1) - normal case
    let group_id = strategy.get_helix_group_id(0, -1);
    assert_eq!(group_id, 0);
    let selected = strategy.get_replicas(0, group_id, &replicas);
    assert_eq!(selected, Some(INSTANCE1.to_string()));

    // Request 1 should select group 1, but instance2 is blocked,
    // so it should fall back to instance3 (group 2)
    let group_id = strategy.get_helix_group_id(1, -1);
    assert_eq!(group_id, 1);
    let selected = strategy.get_replicas(1, group_id, &replicas);
    assert_eq!(
        selected,
        Some(INSTANCE3.to_string()),
        "Should skip blocked instance2 and select instance3"
    );

    // Request 2 should select group 2 (instance3) - normal case
    let group_id = strategy.get_helix_group_id(2, -1);
    assert_eq!(group_id, 2);
    let selected = strategy.get_replicas(2, group_id, &replicas);
    assert_eq!(selected, Some(INSTANCE3.to_string()));
}

/// Test: Get replicas without any filtered replicas (empty list).
/// Java test: testGetReplicasWithoutAnyFilteredReplicas (lines 89-92).
#[test]
fn test_get_replicas_without_any_filtered_replicas() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
    strategy.update_helix_group_info(get_helix_group_info());

    let replicas: Vec<String> = vec![];
    let group_id = strategy.get_helix_group_id(0, -1);
    let selected = strategy.get_replicas(0, group_id, &replicas);

    // Should return None for empty replicas list
    assert_eq!(selected, None);
}

/// Test: Large request ID handling.
/// Java test: testLargeRequestId (lines 95-100).
#[test]
fn test_large_request_id() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
    strategy.update_helix_group_info(get_helix_group_info());

    let replicas = vec![INSTANCE1.to_string()];
    // Java uses Integer.MAX_VALUE + 100, which is 2147483747
    let request_id: i64 = (i32::MAX as i64) + 100;

    // Calculate expected group: 2147483747 % 3 = 2
    let group_id = strategy.get_helix_group_id(request_id, -1);
    assert_eq!(group_id, 2);

    let selected = strategy.get_replicas(request_id, group_id, &replicas);
    assert_eq!(selected, Some(INSTANCE1.to_string()));
}

/// Test: Get group ID calculation.
/// Java test: testGetGroupId (lines 103-113).
#[test]
fn test_get_group_id() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
    strategy.update_helix_group_info(get_helix_group_info());

    // Basic round-robin: request_id % 3
    assert_eq!(strategy.get_helix_group_id(0, -1), 0);
    assert_eq!(strategy.get_helix_group_id(1, -1), 1);
    assert_eq!(strategy.get_helix_group_id(2, -1), 2);
    assert_eq!(strategy.get_helix_group_id(3, -1), 0);

    // Retry avoidance: if original request used group 0, select next group
    assert_eq!(strategy.get_helix_group_id(3, 0), 1);

    // Request 4 % 3 = 1, but original used group 1, so select group 2
    assert_eq!(strategy.get_helix_group_id(4, 1), 2);
}

/// Test: Track request and verify metrics recording.
/// Java test: testTrackRequest (lines 116-138).
///
/// Note: Java test uses Mockito to verify recordGroupNum, recordGroupRequest,
/// and recordGroupResponseWaitingTime are called. In Rust, we verify the behavior
/// but cannot verify the stub calls without a mocking framework.
#[test]
fn test_track_request() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
    strategy.update_helix_group_info(get_helix_group_info());

    // Single-get requests should not be tracked
    let single_get_ctx = RequestContext::new(123, RequestType::SingleGet).with_helix_group_id(0);
    assert!(!strategy.track_request(&single_get_ctx));

    // Retry requests should not be tracked
    let mut retry_ctx = RequestContext::new(123, RequestType::MultiGet).with_helix_group_id(0);
    retry_ctx.set_retry_request(true);
    assert!(!strategy.track_request(&retry_ctx));

    // Invalid group ID should not be tracked
    let invalid_group_ctx = RequestContext::new(123, RequestType::MultiGet);
    assert!(!strategy.track_request(&invalid_group_ctx));

    // Valid multi-get request with group ID should be tracked
    let valid_ctx = RequestContext::new(123, RequestType::MultiGet).with_helix_group_id(1);
    assert!(strategy.track_request(&valid_ctx));

    // Complete the request to trigger latency callback
    valid_ctx.complete_request();

    // Java: verify(mockStats).recordGroupResponseWaitingTime(eq(1), anyDouble())
    assert!(
        strategy
            .helix_group_stats
            .group_response_waiting_time_avg(1)
            .is_some()
    );
    for untracked_group in [0, 2] {
        assert_eq!(
            strategy
                .helix_group_stats
                .group_response_waiting_time_avg(untracked_group),
            None
        );
    }
}

/// Test: Get replicas with missing helix group info.
/// Java test: testGetReplicasWithMissingHelixGroupInfo (lines 166-180).
///
/// Tests defensive behavior when there's a race condition between routing info
/// and helix group info updates.
#[test]
fn test_get_replicas_with_missing_helix_group_info() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
    strategy.update_helix_group_info(get_helix_group_info());

    // Create a replica list with an unknown instance (not in helixGroupInfo)
    let unknown_instance = "https://unknown:1234";
    let replicas = vec![
        INSTANCE1.to_string(),
        INSTANCE2.to_string(),
        unknown_instance.to_string(),
    ];

    // This should NOT panic, even though unknownInstance is not in helixGroupInfo
    let selected = strategy.get_replicas(0, 0, &replicas);

    // Should select instance1 (the known instance in group 0)
    assert_eq!(selected, Some(INSTANCE1.to_string()));
}

/// Test: Get replicas with race condition scenario.
/// Java test: testGetReplicasWithRaceConditionScenario (lines 187-211).
///
/// Simulates scenario where:
/// - New replica appears in routing info (from CustomizedView)
/// - But not yet in helix group info (InstanceConfig update lagging)
#[test]
fn test_get_replicas_with_race_condition_scenario() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());

    // Initial helix group info (only has instance1 and instance2)
    let mut initial_mapping = HashMap::new();
    initial_mapping.insert(INSTANCE1.to_string(), 0);
    initial_mapping.insert(INSTANCE2.to_string(), 1);
    strategy.update_helix_group_info(initial_mapping);

    // Simulate race condition: routing info has new instance3
    // but helix group info hasn't been updated yet
    let replicas = vec![
        INSTANCE1.to_string(),
        INSTANCE2.to_string(),
        INSTANCE3.to_string(),
    ];

    // Request that would select group 2 (where instance3 should be, but isn't yet)
    let request_id = 2;
    let group_id = 2;

    // This should NOT panic - should handle gracefully
    let selected = strategy.get_replicas(request_id, group_id, &replicas);

    // Should fall back to one of the known instances or return None
    assert!(
        selected.is_none()
            || selected == Some(INSTANCE1.to_string())
            || selected == Some(INSTANCE2.to_string())
    );
}

/// Test: Get replicas when all replicas are missing from helix group info.
/// Java test: testGetReplicasWhenAllReplicasMissing (lines 217-228).
#[test]
fn test_get_replicas_when_all_replicas_missing() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
    strategy.update_helix_group_info(get_helix_group_info());

    // All replicas are unknown
    let unknown_replicas = vec![
        "https://unknown1:1234".to_string(),
        "https://unknown2:1234".to_string(),
    ];

    // Should return None, not panic
    let selected = strategy.get_replicas(0, 0, &unknown_replicas);
    assert_eq!(selected, None);
}

/// Test: Normal operation with all known replicas.
/// Java test: testGetReplicasNormalOperation (lines 234-251).
///
/// Regression test to verify normal operation still works correctly.
#[test]
fn test_get_replicas_normal_operation() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
    strategy.update_helix_group_info(get_helix_group_info());

    // All replicas are known
    let replicas = vec![
        INSTANCE1.to_string(),
        INSTANCE2.to_string(),
        INSTANCE3.to_string(),
    ];

    // Should work normally - each request selects the correct group
    let selected = strategy.get_replicas(0, 0, &replicas);
    assert_eq!(selected, Some(INSTANCE1.to_string()));

    let selected = strategy.get_replicas(1, 1, &replicas);
    assert_eq!(selected, Some(INSTANCE2.to_string()));

    let selected = strategy.get_replicas(2, 2, &replicas);
    assert_eq!(selected, Some(INSTANCE3.to_string()));
}

/// Java indexes the groups with `(i + groupId) % groupCnt` in int arithmetic, so a negative group
/// gives a negative index and `groupIds.get` throws, failing the read. With one group every index
/// is 0, and the read is served.
#[test]
fn test_get_replicas_with_negative_group_id() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());
    let mut mapping = HashMap::new();
    mapping.insert(INSTANCE1.to_string(), 0);
    mapping.insert(INSTANCE2.to_string(), 1);
    strategy.update_helix_group_info(mapping);

    let both = vec![INSTANCE1.to_string(), INSTANCE2.to_string()];
    assert_eq!(strategy.get_replicas(0, -1, &both), None);
    let group_0_only = vec![INSTANCE1.to_string()];
    assert_eq!(strategy.get_replicas(0, -1, &group_0_only), None);

    let mut one_group = HashMap::new();
    one_group.insert(INSTANCE1.to_string(), 0);
    strategy.update_helix_group_info(one_group);
    assert_eq!(
        strategy.get_replicas(0, -1, &group_0_only),
        Some(INSTANCE1.to_string())
    );
}

/// Test: Latency tracking callback registration (Rust-specific).
///
/// Verifies that the completion callback mechanism works for latency tracking.
/// This complements the Java testTrackRequest by explicitly testing the callback system.
#[test]
fn test_latency_tracking_callback() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());

    // Setup group info
    let mut mapping = HashMap::new();
    mapping.insert("http://host1:8080".to_string(), 0);
    strategy.update_helix_group_info(mapping);

    // Create request context and track it
    let ctx = RequestContext::new(123, RequestType::MultiGet).with_helix_group_id(0);

    // Track the request - this should register a latency callback
    let tracked = strategy.track_request(&ctx);
    assert!(tracked, "Request should be tracked");

    // Simulate request completion after some time
    std::thread::sleep(std::time::Duration::from_millis(10));

    // Complete the request - this should invoke the latency callback
    ctx.complete_request();

    let recorded = strategy
        .helix_group_stats
        .group_response_waiting_time_avg(0)
        .expect("the completed request's latency is recorded");
    assert!(recorded >= 10.0, "recorded {recorded} ms");
}

/// Test: Track request registers callback correctly (Rust-specific).
///
/// Explicitly verifies that callbacks are invoked when the request completes.
#[test]
fn test_track_request_registers_callback() {
    let health_monitor = make_health_monitor();
    let strategy =
        HelixGroupRoutingStrategy::new(Arc::new(health_monitor), "test_store".to_string());

    // Setup group info
    let mut mapping = HashMap::new();
    mapping.insert("http://host1:8080".to_string(), 0);
    strategy.update_helix_group_info(mapping);

    // Create request context
    let ctx = RequestContext::new(456, RequestType::MultiGet).with_helix_group_id(0);

    // Register a test callback to verify callbacks are actually invoked
    let callback_invoked = Arc::new(AtomicBool::new(false));
    let callback_clone = callback_invoked.clone();
    ctx.when_complete(Box::new(move || {
        callback_clone.store(true, Ordering::Release);
    }));

    // Track the request - this should register the latency callback
    let tracked = strategy.track_request(&ctx);
    assert!(tracked);

    // Callback should not be invoked yet
    assert!(!callback_invoked.load(Ordering::Acquire));

    // Complete the request
    ctx.complete_request();

    // Callback should now be invoked
    assert!(callback_invoked.load(Ordering::Acquire));
}

// ---------------------------------------------------------------------------
// Least-loaded group selection
//
// Java: HelixLeastLoadedGroupRoutingStrategyTest. Java mocks
// `HelixGroupStats.getGroupResponseWaitingTimeAvg`; these record one sample per group into the
// real stats instead, so each group's average is that sample.
// ---------------------------------------------------------------------------

/// A least-loaded strategy over the three test groups, where group `i` has average latency
/// `averages[i]`, or no sample when `None`.
fn least_loaded_with_averages(averages: [Option<f64>; 3]) -> HelixLeastLoadedGroupRoutingStrategy {
    let strategy = HelixLeastLoadedGroupRoutingStrategy::from_base(
        HelixGroupRoutingStrategy::new_with_monitor(
            Arc::new(MockHealthMonitor::new()),
            "test_store".to_string(),
        ),
    );
    strategy.update_helix_group_info(get_helix_group_info());
    for (group_id, average) in averages.into_iter().enumerate() {
        if let Some(average) = average {
            strategy
                .base
                .helix_group_stats
                .record_group_response_waiting_time(group_id as i32, average);
        }
    }
    strategy
}

/// Every group `get_helix_group_id` returns over many calls, for a choice that is random among
/// candidates.
fn chosen_groups(
    strategy: &HelixLeastLoadedGroupRoutingStrategy,
    request_id: i64,
    original_group: i32,
) -> HashSet<i32> {
    (0..200)
        .map(|_| strategy.get_helix_group_id(request_id, original_group))
        .collect()
}

/// Java: testGetHelixGroupId, case by case.
#[test]
fn test_least_loaded_get_helix_group_id() {
    // A group with no traffic in the window is chosen at once.
    let strategy = least_loaded_with_averages([None, Some(5.0), Some(10.0)]);
    assert_eq!(strategy.get_helix_group_id(0, -1), 0);
    // A retry avoids the original request's group, and 10 is more than 1.5x the fastest 5.
    assert_eq!(strategy.get_helix_group_id(0, 0), 1);

    // Groups within 1.5x of the fastest are picked at random.
    let strategy = least_loaded_with_averages([Some(5.0), Some(5.0), Some(10.0)]);
    assert_eq!(chosen_groups(&strategy, 0, -1), HashSet::from([0, 1]));
    assert_eq!(strategy.get_helix_group_id(0, 1), 0);

    // 7.5 is exactly 1.5x the fastest, so still a candidate.
    let strategy = least_loaded_with_averages([Some(5.0), Some(5.0), Some(7.5)]);
    assert_eq!(chosen_groups(&strategy, 0, 0), HashSet::from([1, 2]));

    // No data anywhere: the scan starts at request_id % group_count.
    let strategy = least_loaded_with_averages([None, None, None]);
    assert_eq!(strategy.get_helix_group_id(0, -1), 0);
    assert_eq!(strategy.get_helix_group_id(1, -1), 1);
    assert_eq!(strategy.get_helix_group_id(2, -1), 2);
    assert_eq!(strategy.get_helix_group_id(3, -1), 0);
    assert_eq!(strategy.get_helix_group_id(3, 0), 1);

    // A retry takes the least loaded group other than the original's.
    let strategy = least_loaded_with_averages([Some(5.0), Some(12.0), Some(12.0)]);
    assert_eq!(strategy.get_helix_group_id(1, 1), 0);
}

/// With one group, a retry has nowhere else to go and goes back to it, as with round-robin.
/// Java's least-loaded strategy throws here; an empty group map gives -1, as round-robin does.
#[test]
fn test_least_loaded_with_one_group_or_none() {
    let strategy = HelixLeastLoadedGroupRoutingStrategy::from_base(
        HelixGroupRoutingStrategy::new_with_monitor(
            Arc::new(MockHealthMonitor::new()),
            "test_store".to_string(),
        ),
    );
    assert_eq!(strategy.get_helix_group_id(0, -1), -1);

    strategy.update_helix_group_info(HashMap::from([(INSTANCE1.to_string(), 0)]));
    strategy
        .base
        .helix_group_stats
        .record_group_response_waiting_time(0, 5.0);
    assert_eq!(strategy.get_helix_group_id(7, -1), 0);
    assert_eq!(strategy.get_helix_group_id(7, 0), 0);
}

/// End to end through `track_request`: the multi-key latency the strategy records for each group
/// is what steers later requests. Group 1 answered ten times slower, so every request goes to
/// group 0, while round-robin over the same groups alternates.
#[tokio::test(start_paused = true)]
async fn test_least_loaded_follows_recorded_multi_key_latency() {
    let strategy = HelixLeastLoadedGroupRoutingStrategy::from_base(
        HelixGroupRoutingStrategy::new_with_monitor(
            Arc::new(MockHealthMonitor::new()),
            "test_store".to_string(),
        ),
    );
    strategy.update_helix_group_info(HashMap::from([
        (INSTANCE1.to_string(), 0),
        (INSTANCE2.to_string(), 1),
    ]));

    let fast = RequestContext::new(1, RequestType::MultiGet).with_helix_group_id(0);
    let slow = RequestContext::new(2, RequestType::MultiGet).with_helix_group_id(1);
    assert!(strategy.track_request(&fast));
    assert!(strategy.track_request(&slow));
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    fast.complete_request();
    tokio::time::sleep(std::time::Duration::from_millis(90)).await;
    slow.complete_request();

    for request_id in 0..20 {
        assert_eq!(strategy.get_helix_group_id(request_id, -1), 0);
    }
    let round_robin: HashSet<i32> = (0..20)
        .map(|request_id| strategy.base.get_helix_group_id(request_id, -1))
        .collect();
    assert_eq!(round_robin, HashSet::from([0, 1]));
}
