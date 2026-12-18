//! Instance health monitoring for Venice Fast Client.
//!
//! Java: `com.linkedin.venice.fastclient.meta.InstanceHealthMonitor` (InstanceHealthMonitor.java)
//!
//! # Strategy (Java lines 34-46)
//!
//! 1. Maintains a pending request map to track pending request count per instance.
//! 2. If pending request count exceeds threshold, the instance is blocked.
//! 3. If a request times out, the instance is marked suspicious.
//! 4. Background heartbeat checks suspicious/unhealthy instances periodically.
//! 5. Fast Client won't send requests to blocked or unhealthy instances.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
use dashmap::DashMap;
use log::{error, info, warn};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::meta::instance_health_monitor_config::InstanceHealthMonitorConfig;
use crate::meta::load_controller::InstanceLoadController;
use crate::metrics::SC_GONE;
use crate::transport::HyperHttpClient;
use crate::transport::TransportClient;

/// HTTP status: Service Unavailable (503).
/// Java: `SC_SERVICE_UNAVAILABLE` (InstanceHealthMonitor.java:4)
const SC_SERVICE_UNAVAILABLE: i32 = 503;

// ============================================================
// RequestTracker
// Rust equivalent of Java's ChainedCompletableFuture<Integer, Integer>
// Java: InstanceHealthMonitor.java:141-217
// ============================================================

/// Tracks a pending request to an instance.
/// Must be completed with an HTTP status code when the request finishes.
///
/// Java equivalent: `ChainedCompletableFuture<Integer, Integer>` returned by
/// `trackHealthBasedOnRequestToInstance` (InstanceHealthMonitor.java:198).
///
/// The caller completes this tracker with the HTTP status code, which triggers
/// counter decrement and load recording. If dropped without completing, it
/// treats the request as a service unavailable (503) error.
pub struct RequestTracker {
    inner: Option<RequestTrackerInner>,
}

struct RequestTrackerInner {
    state: Arc<InstanceHealthMonitorState>,
    instance: String,
    timeout_handle: Option<JoinHandle<()>>,
    /// Fires as soon as the timeout elapses, before the timeout task's own logging, so a slow
    /// logger cannot delay waking the caller past `routing_request_default_timeout_ms`.
    timeout_rx: Option<oneshot::Receiver<()>>,
}

impl RequestTracker {
    /// Resolves once the `routing_request_default_timeout_ms` timeout has elapsed for this
    /// request, by which point the instance has already been marked suspicious.
    ///
    /// Callers race this against the in-flight transport call (via `tokio::select!`) so a
    /// stuck route fails the caller at `routing_request_default_timeout_ms` instead of the much
    /// larger transport-level `request_timeout`, mirroring Java's
    /// `transportFuture.completeExceptionally(SC_GONE)` (InstanceHealthMonitor.java).
    ///
    /// Never resolves if this tracker has no timeout armed, if the timeout task went away
    /// without firing, or if a prior call already consumed it, so it is safe to poll again.
    pub async fn timed_out(&mut self) {
        let fired = match self
            .inner
            .as_mut()
            .and_then(|inner| inner.timeout_rx.as_mut())
        {
            // A dropped sender means the timeout task went away without firing, so no timeout
            // will ever arrive for this tracker.
            Some(rx) => Some(rx.await.is_ok()),
            None => None,
        };
        if fired.is_some() {
            // A `oneshot::Receiver` panics if polled after it has resolved, so drop it here:
            // any later call takes the `pending()` branch below instead.
            if let Some(inner) = self.inner.as_mut() {
                inner.timeout_rx = None;
            }
        }
        if fired == Some(true) {
            return;
        }
        std::future::pending().await
    }

    /// Complete the tracked request with the given HTTP status code.
    ///
    /// Java equivalent: completing `requestFuture` which triggers `whenComplete` chain
    /// (InstanceHealthMonitor.java:188-214)
    ///
    /// This will:
    /// 1. Cancel the timeout if still pending
    /// 2. Decrement pending counter (immediately or delayed for timeouts)
    /// 3. Record the response against the instance's load controller
    pub fn complete(mut self, http_status: i32) {
        if let Some(inner) = self.inner.take() {
            Self::complete_inner(inner, http_status);
        }
    }

    fn complete_inner(mut inner: RequestTrackerInner, http_status: i32) {
        if let Some(handle) = inner.timeout_handle.take() {
            handle.abort();
        }

        if http_status == SC_GONE {
            // Java lines 252-258: For timeout cases, delay the counter reset to reduce
            // traffic to this suspicious instance before heartbeat makes a decision
            let state = Arc::clone(&inner.state);
            let instance = inner.instance.clone();
            let delay_ms = state
                .config
                .routing_timed_out_request_counter_reset_delay_ms;
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                state.decrement_pending_counter(&instance);
            });
        } else {
            inner.state.decrement_pending_counter(&inner.instance);
        }

        // Java: loadController.recordResponse(instance, httpStatus)
        inner
            .state
            .load_controller
            .record_response(&inner.instance, http_status);
    }
}

impl Drop for RequestTracker {
    fn drop(&mut self) {
        // If not explicitly completed, treat as service unavailable
        if let Some(inner) = self.inner.take() {
            Self::complete_inner(inner, SC_SERVICE_UNAVAILABLE);
        }
    }
}

// ============================================================
// InstanceHealthMonitorState (shared inner state)
// ============================================================

/// Shared state for InstanceHealthMonitor, wrapped in Arc.
struct InstanceHealthMonitorState {
    config: InstanceHealthMonitorConfig,

    heartbeat_client: Arc<HyperHttpClient>,

    /// Pending request count per instance.
    /// Java: `pendingRequestCounterMap` (InstanceHealthMonitor.java:53)
    pending_request_counter_map: DashMap<String, u32>,

    /// Instances confirmed unhealthy via heartbeat failure.
    /// Java: `unhealthyInstanceSet` (InstanceHealthMonitor.java:54)
    unhealthy_instance_set: DashMap<String, ()>,

    /// Instances with timeouts, pending heartbeat verification.
    /// Java: `suspiciousInstanceSet` (InstanceHealthMonitor.java:55)
    suspicious_instance_set: DashMap<String, ()>,

    /// Instances currently serving this store, refreshed from metadata.
    /// Empty before the first refresh; see [`InstanceHealthMonitor::is_instance_live`].
    ///
    /// Java: `volatile ImmutableSet<String> liveInstanceSet` (InstanceHealthMonitor.java).
    /// `ArcSwap` gives the same property Java's volatile-immutable-reference does: the value is
    /// never mutated in place, so the metadata task can swap it while readers are running.
    live_instance_set: ArcSwap<HashSet<String>>,

    /// Instances with a heartbeat in flight. A round skips them, so a host that does not answer
    /// has one heartbeat outstanding at a time rather than one more per round.
    heartbeat_in_flight: DashMap<String, ()>,

    /// Per-instance client-side load shedding.
    /// Java: `loadController` (InstanceHealthMonitor.java)
    load_controller: InstanceLoadController,

    /// Flag to signal heartbeat task shutdown.
    shutdown: AtomicBool,
}

impl InstanceHealthMonitorState {
    /// Whether `instance` still serves this store.
    ///
    /// Returns `true` when the serving set is empty (before the first metadata refresh), so a
    /// host is never excluded before the serving set is known.
    ///
    /// Java: `isInstanceLive` (InstanceHealthMonitor.java)
    fn is_instance_live(&self, instance: &str) -> bool {
        let live = self.live_instance_set.load();
        live.is_empty() || live.contains(instance)
    }

    /// Decrement pending request counter for an instance.
    /// Java: `counterResetConsumer` lambda (InstanceHealthMonitor.java:70-85)
    fn decrement_pending_counter(&self, instance: &str) {
        self.pending_request_counter_map
            .entry(instance.to_string())
            .and_modify(|v| {
                if *v == 0 {
                    error!(
                        "Pending request counter for instance: {} is 0 when trying to reset for a completed request",
                        instance
                    );
                } else {
                    *v -= 1;
                }
            })
            .or_insert_with(|| {
                error!(
                    "Pending request counter for instance: {} doesn't exist when trying to reset for a completed request",
                    instance
                );
                0
            });
    }

    /// Increment pending request counter for an instance.
    /// Java: `pendingRequestCounterMap.compute` (InstanceHealthMonitor.java:190-197)
    fn increment_pending_counter(&self, instance: &str) {
        self.pending_request_counter_map
            .entry(instance.to_string())
            .and_modify(|v| *v += 1)
            .or_insert(1);
    }
}

/// Marks a heartbeat to `instance` as in flight until dropped.
struct HeartbeatInFlight {
    state: Arc<InstanceHealthMonitorState>,
    instance: String,
}

impl Drop for HeartbeatInFlight {
    fn drop(&mut self) {
        self.state.heartbeat_in_flight.remove(&self.instance);
    }
}

// ============================================================
// HealthMonitor trait
// ============================================================

/// Trait for instance health monitoring.
///
/// Defines the interface for checking if requests to instances are allowed.
/// This trait enables mocking in tests while providing a concrete implementation
/// for production use.
pub trait HealthMonitor: Send + Sync {
    /// Check if requests are allowed to this instance.
    ///
    /// # Arguments
    ///
    /// * `instance` - Instance URL (e.g., "http://host1:8080")
    ///
    /// # Returns
    ///
    /// `true` if requests can be sent to this instance, `false` if the instance
    /// is unhealthy, blocked, or overloaded.
    fn is_request_allowed(&self, instance: &str) -> bool;

    /// Get the number of pending requests for an instance.
    ///
    /// Used by least-loaded routing to sort replicas by load.
    /// Default returns 0 for implementations that don't track pending requests.
    fn get_pending_request_counter(&self, _instance: &str) -> u32 {
        0
    }
}

// ============================================================
// InstanceHealthMonitor
// Java: InstanceHealthMonitor.java
// ============================================================

/// Instance health monitor for tracking server health.
///
/// Java: `InstanceHealthMonitor implements Closeable` (InstanceHealthMonitor.java:47)
///
/// Tracks the health of Venice storage instances based on pending requests,
/// timeouts, and heartbeat responses. Instances can be:
/// - **Healthy**: Normal state, accepts all requests
/// - **Suspicious**: Request timed out, heartbeat in progress (Java lines 39-40)
/// - **Unhealthy**: Heartbeat failed, requests are blocked (Java lines 41-44)
/// - **Blocked**: Too many pending requests, temporarily blocked (Java line 38)
pub struct InstanceHealthMonitor {
    /// Shared state accessed by heartbeat task and request tracking.
    state: Arc<InstanceHealthMonitorState>,

    /// Background heartbeat task handle, set by [`InstanceHealthMonitor::start_heartbeat`].
    /// Java: `heartBeatScheduler` (InstanceHealthMonitor.java:69-70)
    heartbeat_handle: std::sync::Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for InstanceHealthMonitor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstanceHealthMonitor")
            .field(
                "pending_instances",
                &self.state.pending_request_counter_map.len(),
            )
            .field(
                "unhealthy_instances",
                &self.state.unhealthy_instance_set.len(),
            )
            .field(
                "suspicious_instances",
                &self.state.suspicious_instance_set.len(),
            )
            .finish()
    }
}

impl InstanceHealthMonitor {
    /// Create a health monitor with the given configuration and HTTP client.
    ///
    /// The heartbeat does not run until [`start_heartbeat`](Self::start_heartbeat). A client
    /// starts it in `start()` and stops it in `close()`.
    ///
    /// Java: `new InstanceHealthMonitor(InstanceHealthMonitorConfig)` where config
    /// contains the client via `setClient(this.r2Client)`.
    pub fn new(config: InstanceHealthMonitorConfig, http_client: Arc<HyperHttpClient>) -> Self {
        let load_controller = InstanceLoadController::new(&config);

        let state = Arc::new(InstanceHealthMonitorState {
            config,
            heartbeat_client: http_client,
            pending_request_counter_map: DashMap::new(),
            unhealthy_instance_set: DashMap::new(),
            suspicious_instance_set: DashMap::new(),
            live_instance_set: ArcSwap::from_pointee(HashSet::new()),
            heartbeat_in_flight: DashMap::new(),
            load_controller,
            shutdown: AtomicBool::new(false),
        });

        Self {
            state,
            heartbeat_handle: std::sync::Mutex::new(None),
        }
    }

    /// Start sending heartbeats to suspicious and unhealthy instances.
    ///
    /// Does nothing when the heartbeat is already running, after
    /// [`stop_heartbeat`](Self::stop_heartbeat), or outside a Tokio runtime.
    ///
    /// Java starts the heartbeat in the constructor:
    /// `heartBeatScheduler.scheduleAtFixedRate(this::heartBeat, ...)`.
    pub fn start_heartbeat(&self) {
        let mut handle = self
            .heartbeat_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.state.shutdown.load(Ordering::Acquire)
            || handle.as_ref().is_some_and(|task| !task.is_finished())
        {
            return;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            warn!("No Tokio runtime available; the instance heartbeat will not start");
            return;
        }
        let state = Arc::clone(&self.state);
        *handle = Some(tokio::spawn(Self::heartbeat_loop(state)));
    }

    /// Stop the heartbeat for good: a later [`start_heartbeat`](Self::start_heartbeat) does
    /// nothing.
    ///
    /// Java: `heartBeatScheduler.shutdownNow()` in `close()`
    pub fn stop_heartbeat(&self) {
        self.state.shutdown.store(true, Ordering::Release);
        if let Some(task) = self
            .heartbeat_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            task.abort();
        }
    }

    /// Whether the heartbeat task is running.
    #[cfg(test)]
    pub(crate) fn is_heartbeat_running(&self) -> bool {
        self.heartbeat_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|task| !task.is_finished())
    }

    /// Background heartbeat loop checking suspicious/unhealthy instances.
    /// Java: heartBeat() scheduled via heartBeatScheduler.scheduleAtFixedRate
    /// (InstanceHealthMonitor.java:107-108)
    async fn heartbeat_loop(state: Arc<InstanceHealthMonitorState>) {
        // The config fields are public, so a zero interval can reach a monitor built without
        // the builder's check, and `tokio::time::interval` panics on a zero period.
        let interval_secs = state.config.heartbeat_interval_secs.max(1);
        let timeout_ms = state.config.heartbeat_request_timeout_ms;
        let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
        loop {
            interval.tick().await;
            if state.shutdown.load(Ordering::Relaxed) {
                break;
            }
            Self::heartbeat_once(&state, timeout_ms).await;
        }
    }

    /// Single heartbeat round: sends a heartbeat to each suspicious or unhealthy instance and
    /// returns without waiting for the answers.
    /// Java: `heartBeat()` (InstanceHealthMonitor.java:117-178)
    async fn heartbeat_once(state: &Arc<InstanceHealthMonitorState>, timeout_ms: u64) {
        // Java: Set<String> heartBeatInstances = new HashSet<>(suspiciousInstanceSet);
        //                    heartBeatInstances.addAll(unhealthyInstanceSet);
        let mut heartbeat_instances: HashSet<String> = HashSet::new();
        for entry in state.suspicious_instance_set.iter() {
            heartbeat_instances.insert(entry.key().clone());
        }
        for entry in state.unhealthy_instance_set.iter() {
            heartbeat_instances.insert(entry.key().clone());
        }

        // Java: if (heartBeatInstances.isEmpty()) return;
        if heartbeat_instances.is_empty() {
            return;
        }

        // Java: for each instance, send heartbeat. Java does not wait for the answers, so a host
        // that does not answer cannot hold up the next round for the others. Unlike Java, a host
        // whose last heartbeat is still in flight is skipped: Java sends it another one every
        // round until the first times out.
        for instance in heartbeat_instances {
            if state
                .heartbeat_in_flight
                .insert(instance.clone(), ())
                .is_some()
            {
                continue;
            }
            // Java: heartBeatUrl = instance + "/" + QueryAction.HEALTH.toString().toLowerCase()
            let heartbeat_url = format!("{}/health", instance);
            let client_clone = Arc::clone(&state.heartbeat_client);
            let state_clone = Arc::clone(state);
            let timeout = Duration::from_millis(timeout_ms);

            tokio::spawn(async move {
                // Clears the in-flight mark however this task ends, after the outcome below is
                // recorded, so the next round heartbeats the host again.
                let _in_flight = HeartbeatInFlight {
                    state: Arc::clone(&state_clone),
                    instance: instance.clone(),
                };
                // Java: send heartbeat with timeout via timeoutProcessor.schedule
                let result = tokio::time::timeout(timeout, client_clone.get(&heartbeat_url)).await;

                match result {
                    Ok(Ok(_response)) => {
                        // Java: heartbeat succeeded, remove from both sets
                        info!(
                            "Heartbeat to instance: {} succeeded, will remove it from unhealthy instance set",
                            instance
                        );
                        state_clone.unhealthy_instance_set.remove(&instance);
                        state_clone.suspicious_instance_set.remove(&instance);
                    }
                    Ok(Err(e)) => {
                        // Java: heartbeat failed with error
                        // A heartbeat in flight during a prune must not
                        // re-add a host that has since stopped serving this store.
                        if state_clone.is_instance_live(&instance)
                            && !state_clone.unhealthy_instance_set.contains_key(&instance)
                        {
                            warn!(
                                "Heartbeat to instance: {} failed with exception: {}, will add it to unhealthy instance set",
                                instance, e
                            );
                            state_clone
                                .unhealthy_instance_set
                                .insert(instance.clone(), ());
                        }
                        state_clone.suspicious_instance_set.remove(&instance);
                    }
                    Err(_elapsed) => {
                        // Java: heartbeat timed out
                        warn!(
                            "Heartbeat request to instance: {} timed out after {} ms",
                            instance,
                            timeout.as_millis()
                        );
                        // Timed-out heartbeat is treated same as error:
                        // move from suspicious to unhealthy
                        if state_clone.is_instance_live(&instance)
                            && !state_clone.unhealthy_instance_set.contains_key(&instance)
                        {
                            state_clone
                                .unhealthy_instance_set
                                .insert(instance.clone(), ());
                        }
                        state_clone.suspicious_instance_set.remove(&instance);
                    }
                }
            });
        }
    }

    /// Track health based on a request to an instance.
    /// Returns a RequestTracker that must be completed with the HTTP status code.
    ///
    /// Java: `trackHealthBasedOnRequestToInstance` (InstanceHealthMonitor.java:198-267)
    ///
    /// This function:
    /// 1. Increments pending request counter (Java lines 205-212)
    /// 2. Schedules a timeout that marks the instance as suspicious (Java lines 214-238)
    /// 3. Returns a tracker whose completion triggers cleanup (Java lines 240-266)
    ///
    /// The Rust version has no `transportFuture` parameter — the caller completes the returned
    /// `RequestTracker` instead, racing [`RequestTracker::timed_out`] against the in-flight
    /// transport call so the same timeout that marks the instance suspicious also fails the
    /// caller, matching Java's `transportFuture.completeExceptionally(SC_GONE)`. The timeout is
    /// always armed because all production callers have a transport future.
    pub fn track_health_based_on_request_to_instance(&self, instance: &str) -> RequestTracker {
        // Java: pendingRequestCounterMap.compute(instance, (k, v) -> v == null ? 1 : v + 1)
        self.state.increment_pending_counter(instance);

        // Java: schedule timeout that marks instance suspicious.
        // Note: Each call spawns a tokio task that sleeps until the timeout. Under high
        // throughput this creates many short-lived tasks. The Java implementation uses a
        // shared `TimeoutProcessor` (ScheduledExecutorService) which is more efficient.
        // If this becomes a bottleneck, consider a shared timer wheel or
        // `tokio_util::time::DelayQueue` to batch timeouts.
        let timeout_ms = self.state.config.routing_request_default_timeout_ms;
        let state_clone = Arc::clone(&self.state);
        let instance_owned = instance.to_string();
        let (timeout_tx, timeout_rx) = oneshot::channel();
        let timeout_handle = tokio::spawn(async move {
            // Java: timeoutProcessor.schedule(...)
            tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
            // Java: suspiciousInstanceSet.add(instance)
            //
            // Marked before waking the caller: the woken caller completes this tracker with
            // SC_GONE, which aborts this task, so anything sequenced after the wake can be
            // dropped mid-flight.
            // Skip hosts that no longer serve this store.
            let newly_suspicious = state_clone.is_instance_live(&instance_owned)
                && state_clone
                    .suspicious_instance_set
                    .insert(instance_owned.clone(), ())
                    .is_none();
            // Logging is sequenced after the wake so a slow logger cannot delay failing the
            // caller. The receiver may already be gone if the request completed normally.
            let _ = timeout_tx.send(());
            // Only the transition is worth a line: a stalled replica times out every in-flight
            // request, and heartbeats are already running for one that is already suspicious.
            // Java suppresses the repeats with `RedundantExceptionFilter`.
            if newly_suspicious {
                warn!(
                    "Request to instance: {} timed out after {} ms, will start sending heart-beat to this instance to check whether it is healthy or not",
                    instance_owned, timeout_ms
                );
            }
        });

        // Java: return new ChainedCompletableFuture<>(requestFuture, resultFuture)
        RequestTracker {
            inner: Some(RequestTrackerInner {
                state: Arc::clone(&self.state),
                instance: instance.to_string(),
                timeout_handle: Some(timeout_handle),
                timeout_rx: Some(timeout_rx),
            }),
        }
    }

    /// Reconcile per-instance health tracking with the set of instances currently serving this
    /// store, so hosts that have gone away stop being tracked and heartbeated.
    ///
    /// Java: `updateLiveInstanceSet` (InstanceHealthMonitor.java)
    pub fn update_live_instance_set(&self, live_instances: HashSet<String>) {
        // Ignore an empty set rather than treating every host as departed.
        if live_instances.is_empty() {
            return;
        }
        // Publish before pruning, as Java does: a concurrent timeout task or heartbeat
        // completion that reads the old set could otherwise re-insert a host being pruned.
        self.state
            .live_instance_set
            .store(Arc::new(live_instances.clone()));
        self.state
            .unhealthy_instance_set
            .retain(|instance, _| live_instances.contains(instance));
        self.state
            .suspicious_instance_set
            .retain(|instance, _| live_instances.contains(instance));
        // Drop counters for departed hosts, but keep in-flight (non-zero)
        // ones so the completion reset of a request still in flight stays correct.
        self.state
            .pending_request_counter_map
            .retain(|instance, count| *count != 0 || live_instances.contains(instance));
        // Java: loadController.retainInstances(liveSnapshot)
        self.state.load_controller.retain_instances(&live_instances);
    }

    /// Whether `instance` still serves this store.
    ///
    /// Java: `isInstanceLive` (InstanceHealthMonitor.java)
    pub fn is_instance_live(&self, instance: &str) -> bool {
        self.state.is_instance_live(instance)
    }

    /// Check if an instance is healthy (not in unhealthy set).
    /// Java: `isInstanceHealthy` (InstanceHealthMonitor.java:295-297)
    pub fn is_instance_healthy(&self, instance: &str) -> bool {
        // Java: return !unhealthyInstanceSet.contains(instance)
        !self.state.unhealthy_instance_set.contains_key(instance)
    }

    /// Check if an instance is blocked due to too many pending requests.
    /// Java: `isInstanceBlocked` (InstanceHealthMonitor.java:303-305)
    pub fn is_instance_blocked(&self, instance: &str) -> bool {
        // Java: return getPendingRequestCounter(instance) >= config.getRoutingPendingRequestCounterInstanceBlockThreshold()
        self.get_pending_request_counter(instance)
            >= self
                .state
                .config
                .routing_pending_request_counter_instance_block_threshold
    }

    /// Check if request should be rejected due to load.
    /// Java: `shouldRejectRequest` (InstanceHealthMonitor.java)
    pub fn should_reject_request(&self, instance: &str) -> bool {
        // Java: return loadController.shouldRejectRequest(instance)
        self.state.load_controller.should_reject_request(instance)
    }

    /// Get number of blocked instances.
    /// Java: `getBlockedInstanceCount` (InstanceHealthMonitor.java:315-324)
    pub fn get_blocked_instance_count(&self) -> u32 {
        let threshold = self
            .state
            .config
            .routing_pending_request_counter_instance_block_threshold;
        // Java: iterate pendingRequestCounterMap, count where >= threshold
        self.state
            .pending_request_counter_map
            .iter()
            .filter(|entry| *entry.value() >= threshold)
            .count() as u32
    }

    /// Get number of overloaded instances.
    /// Java: `getOverloadedInstanceCount` (InstanceHealthMonitor.java:326-328)
    ///
    /// The client records it in its cluster metrics once per request, as Java's
    /// `StatsAvroGenericStoreClient` does (StatsAvroGenericStoreClient.java:255).
    pub fn get_overloaded_instance_count(&self) -> u32 {
        // Java: return loadController.getTotalNumberOfOverLoadedInstances()
        self.state.load_controller.overloaded_instance_count()
    }

    /// Get rejection ratio for an instance.
    /// Java: `getRejectionRatio` (InstanceHealthMonitor.java)
    pub fn get_rejection_ratio(&self, instance: &str) -> f64 {
        // Java: return loadController.getRejectionRatio(instance)
        self.state.load_controller.rejection_ratio(instance)
    }

    /// Whether an instance is currently in the suspicious set (awaiting heartbeat verification).
    #[cfg(test)]
    pub(crate) fn is_instance_suspicious(&self, instance: &str) -> bool {
        self.state.suspicious_instance_set.contains_key(instance)
    }

    /// Get number of unhealthy instances.
    /// Java: `getUnhealthyInstanceCount` (InstanceHealthMonitor.java:334-336)
    pub fn get_unhealthy_instance_count(&self) -> u32 {
        // Java: return unhealthyInstanceSet.size()
        self.state.unhealthy_instance_set.len() as u32
    }

    /// Get pending request count for an instance.
    /// Java: `getPendingRequestCounter` (InstanceHealthMonitor.java:371-374)
    pub fn get_pending_request_counter(&self, instance: &str) -> u32 {
        // Java: return pendingRequestCounter == null ? 0 : pendingRequestCounter
        self.state
            .pending_request_counter_map
            .get(instance)
            .map(|v| *v.value())
            .unwrap_or(0)
    }
}

/// Java: `isRequestAllowed` (InstanceHealthMonitor.java:311-313)
impl HealthMonitor for InstanceHealthMonitor {
    fn is_request_allowed(&self, instance: &str) -> bool {
        // Java: return isInstanceHealthy(instance) && !isInstanceBlocked(instance) && !shouldRejectRequest(instance)
        self.is_instance_healthy(instance)
            && !self.is_instance_blocked(instance)
            && !self.should_reject_request(instance)
    }

    fn get_pending_request_counter(&self, instance: &str) -> u32 {
        // Use fully-qualified syntax to call the inherent method, not this trait method.
        InstanceHealthMonitor::get_pending_request_counter(self, instance)
    }
}

/// Java: `close()` (InstanceHealthMonitor.java:382-402)
/// Shuts down heartbeat scheduler and timeout processor.
impl Drop for InstanceHealthMonitor {
    fn drop(&mut self) {
        self.stop_heartbeat();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::load_controller::SC_SERVICE_OVERLOADED;
    use crate::metrics::SC_OK;

    fn make_monitor() -> InstanceHealthMonitor {
        let http_client = Arc::new(HyperHttpClient::new_insecure());
        InstanceHealthMonitor::new(InstanceHealthMonitorConfig::default(), http_client)
    }

    fn make_monitor_with_config(config: InstanceHealthMonitorConfig) -> InstanceHealthMonitor {
        let http_client = Arc::new(HyperHttpClient::new_insecure());
        InstanceHealthMonitor::new(config, http_client)
    }

    /// A zero heartbeat interval set directly on the config, without the builder's check,
    /// runs the heartbeat once a second instead of panicking it.
    #[tokio::test(start_paused = true)]
    async fn a_zero_heartbeat_interval_runs_once_a_second() {
        let monitor = make_monitor_with_config(InstanceHealthMonitorConfig {
            heartbeat_interval_secs: 0,
            ..InstanceHealthMonitorConfig::default()
        });
        monitor.start_heartbeat();
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(monitor.is_heartbeat_running());
        monitor.stop_heartbeat();
    }

    /// A local h2c server that counts the heartbeats it receives and holds each one until
    /// `answer` is set, then answers 200.
    async fn spawn_health_server(
        answer: tokio::sync::watch::Receiver<bool>,
    ) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&requests);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let counter = Arc::clone(&counter);
                let answer = answer.clone();
                let service = hyper::service::service_fn(move |_request| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    let mut answer = answer.clone();
                    async move {
                        let _ = answer.wait_for(|answered| *answered).await;
                        Ok::<_, std::convert::Infallible>(hyper::Response::new(
                            http_body_util::Empty::<bytes::Bytes>::new(),
                        ))
                    }
                });
                tokio::spawn(
                    hyper::server::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), service),
                );
            }
        });
        (url, requests)
    }

    /// A heartbeat round sends its heartbeats and returns, as Java's does, so a host that does
    /// not answer cannot hold up the next round for the others. A host whose heartbeat is still
    /// in flight gets no second one, and once that one is answered it is heartbeated again.
    #[tokio::test]
    async fn a_heartbeat_round_does_not_wait_for_a_host_that_does_not_answer() {
        let (answer, answer_rx) = tokio::sync::watch::channel(false);
        let (host, requests) = spawn_health_server(answer_rx).await;
        let monitor = make_monitor();
        monitor
            .state
            .unhealthy_instance_set
            .insert(host.clone(), ());
        let heartbeat_timeout_ms = 60_000;
        let requests_reach = |count: usize| {
            let requests = Arc::clone(&requests);
            async move {
                for _ in 0..200 {
                    if requests.load(Ordering::SeqCst) >= count {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                requests.load(Ordering::SeqCst)
            }
        };

        tokio::time::timeout(
            Duration::from_secs(5),
            InstanceHealthMonitor::heartbeat_once(&monitor.state, heartbeat_timeout_ms),
        )
        .await
        .expect("a round must not wait for its heartbeats");
        assert_eq!(requests_reach(1).await, 1);

        InstanceHealthMonitor::heartbeat_once(&monitor.state, heartbeat_timeout_ms).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            requests.load(Ordering::SeqCst),
            1,
            "a host with a heartbeat in flight must not get a second one"
        );

        answer.send(true).unwrap();
        for _ in 0..200 {
            if monitor.is_instance_healthy(&host) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(monitor.is_instance_healthy(&host));
        monitor
            .state
            .unhealthy_instance_set
            .insert(host.clone(), ());
        InstanceHealthMonitor::heartbeat_once(&monitor.state, heartbeat_timeout_ms).await;
        assert_eq!(
            requests_reach(2).await,
            2,
            "an answered heartbeat must not keep the host from the next one"
        );
    }

    #[test]
    fn test_instance_health_monitor_creation() {
        let monitor = make_monitor();
        assert!(monitor.is_request_allowed("http://host1:8080"));
    }

    #[test]
    fn test_is_instance_healthy() {
        let monitor = make_monitor();
        assert!(monitor.is_instance_healthy("http://host1:8080"));
    }

    #[test]
    fn test_is_instance_blocked() {
        let monitor = make_monitor();
        assert!(!monitor.is_instance_blocked("http://host1:8080"));
    }

    #[test]
    fn test_is_request_allowed() {
        let monitor = make_monitor();
        assert!(monitor.is_request_allowed("http://host1:8080"));
        assert!(monitor.is_request_allowed("http://host2:8080"));
        assert!(monitor.is_request_allowed("http://unhealthy:8080"));
    }

    #[test]
    fn test_default() {
        let monitor = make_monitor();
        assert!(monitor.is_request_allowed("http://host1:8080"));
    }

    #[test]
    fn test_unhealthy_instance_blocks_requests() {
        let monitor = make_monitor();
        let instance = "http://host1:8080";
        // Mark as unhealthy
        monitor
            .state
            .unhealthy_instance_set
            .insert(instance.to_string(), ());
        assert!(!monitor.is_instance_healthy(instance));
        assert!(!monitor.is_request_allowed(instance));
    }

    #[test]
    fn test_pending_request_counter() {
        let monitor = make_monitor();
        let instance = "http://host1:8080";
        assert_eq!(monitor.get_pending_request_counter(instance), 0);

        // Increment
        monitor.state.increment_pending_counter(instance);
        assert_eq!(monitor.get_pending_request_counter(instance), 1);

        monitor.state.increment_pending_counter(instance);
        assert_eq!(monitor.get_pending_request_counter(instance), 2);

        // Decrement
        monitor.state.decrement_pending_counter(instance);
        assert_eq!(monitor.get_pending_request_counter(instance), 1);

        monitor.state.decrement_pending_counter(instance);
        assert_eq!(monitor.get_pending_request_counter(instance), 0);
    }

    #[test]
    fn test_instance_blocked_by_pending_requests() {
        let config = InstanceHealthMonitorConfig {
            routing_pending_request_counter_instance_block_threshold: 3,
            ..Default::default()
        };
        let monitor = make_monitor_with_config(config);
        let instance = "http://host1:8080";

        // Not blocked initially
        assert!(!monitor.is_instance_blocked(instance));

        // Increment to threshold
        for _ in 0..3 {
            monitor.state.increment_pending_counter(instance);
        }
        assert!(monitor.is_instance_blocked(instance));
        assert!(!monitor.is_request_allowed(instance));
    }

    #[test]
    fn test_get_blocked_instance_count() {
        let config = InstanceHealthMonitorConfig {
            routing_pending_request_counter_instance_block_threshold: 2,
            ..Default::default()
        };
        let monitor = make_monitor_with_config(config);
        assert_eq!(monitor.get_blocked_instance_count(), 0);

        // Block one instance
        monitor.state.increment_pending_counter("http://host1:8080");
        monitor.state.increment_pending_counter("http://host1:8080");
        assert_eq!(monitor.get_blocked_instance_count(), 1);

        // Block another
        monitor.state.increment_pending_counter("http://host2:8080");
        monitor.state.increment_pending_counter("http://host2:8080");
        assert_eq!(monitor.get_blocked_instance_count(), 2);
    }

    #[test]
    fn test_get_unhealthy_instance_count() {
        let monitor = make_monitor();
        assert_eq!(monitor.get_unhealthy_instance_count(), 0);

        monitor
            .state
            .unhealthy_instance_set
            .insert("http://host1:8080".to_string(), ());
        assert_eq!(monitor.get_unhealthy_instance_count(), 1);

        monitor
            .state
            .unhealthy_instance_set
            .insert("http://host2:8080".to_string(), ());
        assert_eq!(monitor.get_unhealthy_instance_count(), 2);
    }

    #[test]
    fn test_suspicious_instance_tracked() {
        let monitor = make_monitor();
        let instance = "http://host1:8080";

        // Add to suspicious
        monitor
            .state
            .suspicious_instance_set
            .insert(instance.to_string(), ());
        assert!(monitor.state.suspicious_instance_set.contains_key(instance));

        // Suspicious doesn't block requests (only unhealthy does)
        assert!(monitor.is_request_allowed(instance));
    }

    #[tokio::test]
    async fn test_track_request_increments_counter() {
        let monitor = make_monitor();
        let instance = "http://host1:8080";

        let tracker = monitor.track_health_based_on_request_to_instance(instance);
        assert_eq!(monitor.get_pending_request_counter(instance), 1);

        // Complete the request
        tracker.complete(200);
        assert_eq!(monitor.get_pending_request_counter(instance), 0);
    }

    #[tokio::test]
    async fn test_track_request_drop_decrements_counter() {
        let monitor = make_monitor();
        let instance = "http://host1:8080";

        {
            let _tracker = monitor.track_health_based_on_request_to_instance(instance);
            assert_eq!(monitor.get_pending_request_counter(instance), 1);
        }
        // Dropped, counter should be decremented
        assert_eq!(monitor.get_pending_request_counter(instance), 0);
    }

    #[tokio::test]
    async fn test_track_request_timeout_delays_decrement() {
        let config = InstanceHealthMonitorConfig {
            routing_timed_out_request_counter_reset_delay_ms: 100,
            ..Default::default()
        };
        let monitor = make_monitor_with_config(config);
        let instance = "http://host1:8080";

        let tracker = monitor.track_health_based_on_request_to_instance(instance);
        assert_eq!(monitor.get_pending_request_counter(instance), 1);

        // Complete with timeout status (SC_GONE)
        tracker.complete(SC_GONE);
        // Counter is NOT immediately decremented for timeouts
        assert_eq!(monitor.get_pending_request_counter(instance), 1);

        // Wait for delayed decrement
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(monitor.get_pending_request_counter(instance), 0);
    }

    #[tokio::test]
    async fn test_track_request_timeout_marks_suspicious() {
        let config = InstanceHealthMonitorConfig {
            routing_request_default_timeout_ms: 50,
            ..Default::default()
        };
        let monitor = make_monitor_with_config(config);
        let instance = "http://host1:8080";

        let _tracker = monitor.track_health_based_on_request_to_instance(instance);
        assert!(!monitor.state.suspicious_instance_set.contains_key(instance));

        // Wait for timeout to fire
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(monitor.state.suspicious_instance_set.contains_key(instance));
    }

    #[tokio::test(start_paused = true)]
    async fn test_timed_out_resolves_after_configured_timeout() {
        let config = InstanceHealthMonitorConfig {
            routing_request_default_timeout_ms: 50,
            ..Default::default()
        };
        let monitor = make_monitor_with_config(config);
        let instance = "http://host1:8080";
        let mut tracker = monitor.track_health_based_on_request_to_instance(instance);
        // Let the spawned timeout task register its sleep before racing it, so the paused
        // clock has a timer to auto-advance to.
        tokio::task::yield_now().await;

        let not_yet = tokio::time::timeout(Duration::from_millis(20), tracker.timed_out()).await;
        assert!(
            not_yet.is_err(),
            "timed_out() resolved before routing_request_default_timeout_ms elapsed"
        );

        // Resolves once the timeout elapses, by which point the instance is marked suspicious.
        tokio::time::timeout(Duration::from_millis(200), tracker.timed_out())
            .await
            .expect("timed_out() should resolve once the timeout elapses");
        assert!(monitor.state.suspicious_instance_set.contains_key(instance));
    }

    #[tokio::test(start_paused = true)]
    async fn test_racing_transport_call_against_timed_out_fails_fast_and_delays_decrement() {
        // Mirrors the race at the dispatch call sites: a transport call that never completes
        // on its own loses to `timed_out()`, and completing with SC_GONE afterwards must still
        // delay the pending-counter reset.
        let config = InstanceHealthMonitorConfig {
            routing_request_default_timeout_ms: 30,
            routing_timed_out_request_counter_reset_delay_ms: 100,
            ..Default::default()
        };
        let monitor = make_monitor_with_config(config);
        let instance = "http://host1:8080";
        let mut tracker = monitor.track_health_based_on_request_to_instance(instance);
        tokio::task::yield_now().await;

        let never_completes = std::future::pending::<()>();
        tokio::pin!(never_completes);
        tokio::select! {
            _ = &mut never_completes => panic!("transport branch should never win this race"),
            _ = tracker.timed_out() => {}
        }

        tracker.complete(SC_GONE);
        // SC_GONE delays the reset — the caller failing fast must not immediately free
        // the instance's pending slot.
        assert_eq!(monitor.get_pending_request_counter(instance), 1);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(monitor.get_pending_request_counter(instance), 0);
    }

    /// A resolved `oneshot::Receiver` panics if polled again, and a caller's `select!` can poll
    /// `timed_out()` on a later loop iteration after it has already fired. It must pend instead.
    #[tokio::test(start_paused = true)]
    async fn test_timed_out_is_safe_to_poll_after_it_resolved() {
        let monitor = make_monitor_with_config(InstanceHealthMonitorConfig {
            routing_request_default_timeout_ms: 50,
            ..Default::default()
        });
        let mut tracker = monitor.track_health_based_on_request_to_instance("http://host1:8080");
        tokio::task::yield_now().await;

        tokio::time::timeout(Duration::from_millis(200), tracker.timed_out())
            .await
            .expect("the timeout elapses and resolves it once");

        let again = tokio::time::timeout(Duration::from_millis(200), tracker.timed_out()).await;
        assert!(
            again.is_err(),
            "a second poll must pend rather than resolve again or panic"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_timed_out_never_resolves_without_armed_timeout() {
        // A tracker with no timeout armed must pend forever rather than resolving immediately,
        // which would make a caller's `select!` treat it as freshly timed out.
        let mut tracker = RequestTracker { inner: None };

        let result = tokio::time::timeout(Duration::from_millis(50), tracker.timed_out()).await;
        assert!(
            result.is_err(),
            "timed_out() must never resolve when no timeout is armed"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_timed_out_never_resolves_when_timeout_task_goes_away() {
        // If the timeout task disappears without firing, its sender drops. That must pend
        // rather than resolve, which would make a caller's `select!` fabricate a routing
        // timeout — completing the request with SC_GONE and delaying its counter reset —
        // for an instance that was never marked suspicious.
        let config = InstanceHealthMonitorConfig {
            routing_request_default_timeout_ms: 50,
            ..Default::default()
        };
        let monitor = make_monitor_with_config(config);
        let instance = "http://host1:8080";
        let mut tracker = monitor.track_health_based_on_request_to_instance(instance);
        tokio::task::yield_now().await;

        tracker
            .inner
            .as_mut()
            .expect("tracker must have inner state")
            .timeout_handle
            .take()
            .expect("timeout must be armed")
            .abort();
        tokio::task::yield_now().await;

        let result = tokio::time::timeout(Duration::from_secs(30), tracker.timed_out()).await;
        assert!(
            result.is_err(),
            "a timeout task that went away without firing must not be reported as a timeout"
        );
        assert!(
            !monitor.state.suspicious_instance_set.contains_key(instance),
            "no timeout fired, so the instance must not be marked suspicious"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_timeout_does_not_mark_departed_instance_suspicious() {
        let config = InstanceHealthMonitorConfig {
            routing_request_default_timeout_ms: 50,
            ..Default::default()
        };
        let monitor = make_monitor_with_config(config);
        let departed = "http://host1:8080";
        let live = "http://host2:8080";
        monitor.update_live_instance_set(HashSet::from([live.to_string()]));

        let mut tracker = monitor.track_health_based_on_request_to_instance(departed);
        tokio::task::yield_now().await;
        tokio::time::timeout(Duration::from_millis(200), tracker.timed_out())
            .await
            .expect("timed_out() should still resolve so the caller fails fast");

        assert!(
            !monitor.state.suspicious_instance_set.contains_key(departed),
            "a host that no longer serves this store must not be heartbeated"
        );
    }

    #[test]
    fn test_update_live_instance_set_prunes_departed_instances() {
        let monitor = make_monitor_with_config(InstanceHealthMonitorConfig::default());
        let departed = "http://host1:8080";
        let live = "http://host2:8080";

        monitor
            .state
            .unhealthy_instance_set
            .insert(departed.to_string(), ());
        monitor
            .state
            .suspicious_instance_set
            .insert(departed.to_string(), ());
        monitor.state.increment_pending_counter(departed);
        monitor.state.decrement_pending_counter(departed);

        monitor.update_live_instance_set(HashSet::from([live.to_string()]));

        assert!(monitor.is_instance_healthy(departed));
        assert!(!monitor.state.suspicious_instance_set.contains_key(departed));
        assert!(
            !monitor
                .state
                .pending_request_counter_map
                .contains_key(departed),
            "a settled counter for a departed host must be dropped"
        );
        assert!(!monitor.is_instance_live(departed));
        assert!(monitor.is_instance_live(live));
    }

    /// The load controller is pruned by the same refresh that prunes the other per-instance
    /// maps, so a decommissioned host does not keep a rejection ratio indefinitely.
    #[tokio::test(start_paused = true)]
    async fn test_update_live_instance_set_prunes_the_load_controller() {
        let monitor = make_monitor_with_config(InstanceHealthMonitorConfig {
            load_controller_enabled: true,
            load_controller_rejection_ratio_update_interval_secs: 1,
            ..Default::default()
        });
        let departed = "http://host1:8080";
        let live = "http://host2:8080";

        for _ in 0..500 {
            monitor
                .track_health_based_on_request_to_instance(departed)
                .complete(crate::meta::load_controller::SC_SERVICE_OVERLOADED);
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(
            monitor.get_rejection_ratio(departed) > 0.0,
            "the departed host must have a ratio to lose"
        );

        monitor.update_live_instance_set(HashSet::from([live.to_string()]));

        assert_eq!(
            monitor.get_rejection_ratio(departed),
            0.0,
            "a decommissioned host must not keep its rejection ratio"
        );
    }

    #[test]
    fn test_update_live_instance_set_keeps_in_flight_counter_for_departed_instance() {
        let monitor = make_monitor_with_config(InstanceHealthMonitorConfig::default());
        let departed = "http://host1:8080";
        // A request is still in flight, so its counter must survive the prune: its completion
        // decrements this entry, and dropping it would log a spurious reset error.
        monitor.state.increment_pending_counter(departed);

        monitor.update_live_instance_set(HashSet::from(["http://host2:8080".to_string()]));

        assert_eq!(monitor.get_pending_request_counter(departed), 1);
    }

    #[test]
    fn test_empty_live_instance_set_is_ignored() {
        let monitor = make_monitor_with_config(InstanceHealthMonitorConfig::default());
        let instance = "http://host1:8080";
        monitor
            .state
            .suspicious_instance_set
            .insert(instance.to_string(), ());

        monitor.update_live_instance_set(HashSet::new());

        assert!(
            monitor.state.suspicious_instance_set.contains_key(instance),
            "an empty serving set must not be read as every host having departed"
        );
        assert!(monitor.is_instance_live(instance));
    }

    #[test]
    fn test_config_defaults() {
        let config = InstanceHealthMonitorConfig::default();
        assert_eq!(config.routing_request_default_timeout_ms, 1000);
        assert_eq!(
            config.routing_timed_out_request_counter_reset_delay_ms,
            10000
        );
        assert_eq!(
            config.routing_pending_request_counter_instance_block_threshold,
            50
        );
        assert_eq!(config.heartbeat_interval_secs, 30);
        assert_eq!(config.heartbeat_request_timeout_ms, 10000);
    }

    #[test]
    fn test_load_controller_disabled_by_default() {
        let monitor = make_monitor();
        assert!(!monitor.should_reject_request("http://host1:8080"));
        assert_eq!(monitor.get_rejection_ratio("http://host1:8080"), 0.0);
    }

    /// An overloaded instance must stop being routed to, which is the point of load shedding:
    /// `is_request_allowed` is what both routing strategies consult when picking a replica.
    ///
    /// Java: `isRequestAllowed` (InstanceHealthMonitor.java)
    #[tokio::test(start_paused = true)]
    async fn test_overloaded_instance_is_not_allowed_to_be_routed_to() {
        let monitor = make_monitor_with_config(InstanceHealthMonitorConfig {
            load_controller_enabled: true,
            ..Default::default()
        });
        let instance = "http://host1:8080";
        assert!(monitor.is_request_allowed(instance));

        // The server signals it is shedding load.
        for _ in 0..500 {
            monitor
                .track_health_based_on_request_to_instance(instance)
                .complete(SC_SERVICE_OVERLOADED);
        }
        tokio::time::sleep(Duration::from_secs(4)).await;

        assert!(monitor.get_rejection_ratio(instance) > 0.0);
        assert_eq!(monitor.get_overloaded_instance_count(), 1);
        // Rejection is probabilistic. The ratio is pinned at `max_rejection_ratio` (0.9) and
        // cached for the whole loop, so this is Binomial(1000, 0.9): mean 900, sd ~9.5. The
        // bounds pin the proportion itself and sit over 8 sd from the mean.
        let refused = (0..1000)
            .filter(|_| !monitor.is_request_allowed(instance))
            .count();
        assert!(
            (820..=970).contains(&refused),
            "an overloaded instance must be refused in proportion to its ratio; refused {refused}"
        );
    }

    /// Successful responses never raise the rejection ratio, so the instance stays routable.
    #[tokio::test(start_paused = true)]
    async fn test_successful_responses_leave_instance_routable() {
        let monitor = make_monitor_with_config(InstanceHealthMonitorConfig {
            load_controller_enabled: true,
            ..Default::default()
        });
        let instance = "http://host1:8080";
        for _ in 0..500 {
            monitor
                .track_health_based_on_request_to_instance(instance)
                .complete(SC_OK);
        }
        tokio::time::sleep(Duration::from_secs(4)).await;

        assert_eq!(monitor.get_rejection_ratio(instance), 0.0);
        assert!(monitor.is_request_allowed(instance));
    }

    #[test]
    fn test_decrement_counter_error_on_missing_instance() {
        let monitor = make_monitor();
        // Should log error but not panic
        monitor
            .state
            .decrement_pending_counter("http://nonexistent:8080");
        assert_eq!(
            monitor.get_pending_request_counter("http://nonexistent:8080"),
            0
        );
    }

    #[test]
    fn test_decrement_counter_error_on_zero() {
        let monitor = make_monitor();
        let instance = "http://host1:8080";
        // Set counter to 0 explicitly
        monitor
            .state
            .pending_request_counter_map
            .insert(instance.to_string(), 0);
        // Should log error but not panic
        monitor.state.decrement_pending_counter(instance);
        assert_eq!(monitor.get_pending_request_counter(instance), 0);
    }

    #[test]
    fn test_multiple_instances_independent() {
        let monitor = make_monitor();
        let host1 = "http://host1:8080";
        let host2 = "http://host2:8080";

        monitor.state.increment_pending_counter(host1);
        monitor.state.increment_pending_counter(host1);
        monitor.state.increment_pending_counter(host2);

        assert_eq!(monitor.get_pending_request_counter(host1), 2);
        assert_eq!(monitor.get_pending_request_counter(host2), 1);

        monitor
            .state
            .unhealthy_instance_set
            .insert(host2.to_string(), ());

        assert!(monitor.is_request_allowed(host1));
        assert!(!monitor.is_request_allowed(host2));
    }

    #[test]
    fn test_is_request_allowed_checks_all_conditions() {
        let config = InstanceHealthMonitorConfig {
            routing_pending_request_counter_instance_block_threshold: 2,
            ..Default::default()
        };
        let monitor = make_monitor_with_config(config);
        let instance = "http://host1:8080";

        // Initially allowed
        assert!(monitor.is_request_allowed(instance));

        // Block by pending requests
        monitor.state.increment_pending_counter(instance);
        monitor.state.increment_pending_counter(instance);
        assert!(!monitor.is_request_allowed(instance));

        // Unblock
        monitor.state.decrement_pending_counter(instance);
        assert!(monitor.is_request_allowed(instance));

        // Mark unhealthy
        monitor
            .state
            .unhealthy_instance_set
            .insert(instance.to_string(), ());
        assert!(!monitor.is_request_allowed(instance));

        // Recover from unhealthy
        monitor.state.unhealthy_instance_set.remove(instance);
        assert!(monitor.is_request_allowed(instance));
    }

    #[tokio::test]
    async fn test_multiple_trackers_same_instance() {
        let monitor = make_monitor();
        let instance = "http://host1:8080";

        let tracker1 = monitor.track_health_based_on_request_to_instance(instance);
        let tracker2 = monitor.track_health_based_on_request_to_instance(instance);
        assert_eq!(monitor.get_pending_request_counter(instance), 2);

        tracker1.complete(200);
        assert_eq!(monitor.get_pending_request_counter(instance), 1);

        tracker2.complete(200);
        assert_eq!(monitor.get_pending_request_counter(instance), 0);
    }
}
