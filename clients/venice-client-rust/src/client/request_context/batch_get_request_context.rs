//! Request context for multi-key scatter-gather operations (batch get).
//!
//! **Java reference**: `com.linkedin.venice.fastclient.MultiKeyRequestContext`
//! and `com.linkedin.venice.fastclient.BatchGetRequestContext`

use super::{RequestContext, RequestType};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

/// Information about a single key within a scatter-gather batch request.
///
/// Holds the original typed key, the already-serialized wire bytes, and
/// the partition the key maps to.
///
/// **Java equivalent**: `MultiKeyRequestContext.KeyInfo<K>`
/// (`MultiKeyRequestContext.java` lines 243–270)
#[derive(Debug, Clone)]
pub struct KeyInfo<K> {
    /// Original key object.
    ///
    /// **Java**: `private final K key;`
    key: K,

    /// Serialized key bytes sent on the wire.
    ///
    /// **Java**: `private final byte[] serializedKey;`
    serialized_key: Vec<u8>,

    /// Partition this key maps to.
    ///
    /// **Java**: `private final int partitionId;`
    partition_id: i32,
}

impl<K> KeyInfo<K> {
    /// Create a new `KeyInfo`.
    ///
    /// **Java**: `public KeyInfo(K key, byte[] serializedKey, int partitionId)`
    pub fn new(key: K, serialized_key: Vec<u8>, partition_id: i32) -> Self {
        Self {
            key,
            serialized_key,
            partition_id,
        }
    }

    /// Return a reference to the key.
    ///
    /// **Java**: `public K getKey()`
    pub fn get_key(&self) -> &K {
        &self.key
    }

    /// Return the serialized key bytes.
    ///
    /// **Java**: `public byte[] getSerializedKey()`
    pub fn get_serialized_key(&self) -> &[u8] {
        &self.serialized_key
    }

    /// Return the partition ID.
    ///
    /// **Java**: `public int getPartitionId()`
    pub fn get_partition_id(&self) -> i32 {
        self.partition_id
    }
}

/// Per-route request tracking for a multi-key scatter-gather operation.
///
/// Holds the list of keys sent to a specific replica and accumulates
/// per-route timing statistics that are later rolled up into the overall
/// request context by `MultiKeyRequestContext::complete`.
///
/// **Java equivalent**: private `MultiKeyRequestContext.RouteRequestContext<K>`
/// (`MultiKeyRequestContext.java` lines 253-264)
#[derive(Debug)]
pub(crate) struct RouteRequestContext<K> {
    /// Keys dispatched to this route.
    ///
    /// **Java**: `List<KeyInfo<K>> keysRequested`
    pub(crate) keys_requested: Vec<KeyInfo<K>>,

    /// Accumulated decompression latency in nanoseconds.
    ///
    /// **Java**: `AtomicLong decompressionTime`
    pub(crate) decompression_time_ns: AtomicI64,

    /// Accumulated response deserialization latency in nanoseconds.
    ///
    /// **Java**: `AtomicLong responseDeserializationTime`
    pub(crate) response_deserialization_time_ns: AtomicI64,

    /// Accumulated record deserialization latency in nanoseconds.
    ///
    /// **Java**: `AtomicLong recordDeserializationTime`
    pub(crate) record_deserialization_time_ns: AtomicI64,

    /// Accumulated request serialization latency in nanoseconds.
    ///
    /// **Java**: `AtomicLong requestSerializationTime`
    pub(crate) request_serialization_time_ns: AtomicI64,
}

/// Cloneable recorder for the first route response timestamp.
///
/// Multi-key route requests are processed in spawned tasks while the owning
/// request context stays in the orchestrator task. Sharing only this atomic
/// keeps the timestamp update lock-free and avoids moving the full context into
/// every route task.
#[derive(Debug, Clone)]
pub(crate) struct ResponseReceivedTimestampRecorder {
    first_response_received_ts: Arc<AtomicI64>,
    origin: Instant,
}

impl ResponseReceivedTimestampRecorder {
    fn new(first_response_received_ts: Arc<AtomicI64>, origin: Instant) -> Self {
        Self {
            first_response_received_ts,
            origin,
        }
    }

    pub(crate) fn record_now(&self) {
        self.first_response_received_ts
            .compare_exchange(
                -1,
                self.origin.elapsed().as_nanos() as i64,
                Ordering::SeqCst,
                Ordering::Relaxed,
            )
            .ok();
    }
}

/// What [`MultiKeyRequestContext::complete`] rolls up, taken from a request once its routes are
/// sent, so that what they add as they answer is read when it is rolled up.
///
/// Only the task that sends the routes writes their own times, before it waits on them, so those
/// are taken as they stand. What the routes add as they answer goes to counters they share.
///
/// **Java**: `MultiKeyRequestContext.complete` (lines 123-147), which the retry layer calls on the
/// original's context when the read completes, whether or not the original is done
/// (`RetriableAvroGenericStoreClient.java` line 483).
#[derive(Debug)]
pub(crate) struct MultiKeyTimingSource {
    route_decompression_ns: i64,
    route_deserialization_ns: i64,
    request_serialization_ns: i64,
    first_request_sent_ns: i64,
    first_response_received_ns: Arc<AtomicI64>,
    decompression_ns: Arc<AtomicI64>,
    deserialization_ns: Arc<AtomicI64>,
}

/// A multi-key request's times so far, in milliseconds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct MultiKeyTimings {
    pub(crate) decompression_ms: f64,
    pub(crate) deserialization_ms: f64,
    pub(crate) serialization_ms: f64,
    /// From the first route sent to the first response, once a response arrived.
    pub(crate) submission_to_handling_ms: Option<f64>,
}

impl MultiKeyTimingSource {
    /// The request's times as they stand.
    pub(crate) fn roll_up(&self) -> MultiKeyTimings {
        let to_ms = |ns: i64| ns as f64 / 1_000_000.0;
        let received = self.first_response_received_ns.load(Ordering::Relaxed);
        MultiKeyTimings {
            decompression_ms: to_ms(
                self.route_decompression_ns + self.decompression_ns.load(Ordering::Relaxed),
            ),
            deserialization_ms: to_ms(
                self.route_deserialization_ns + self.deserialization_ns.load(Ordering::Relaxed),
            ),
            serialization_ms: to_ms(self.request_serialization_ns),
            submission_to_handling_ms: (self.first_request_sent_ns != -1 && received != -1)
                .then(|| to_ms(received - self.first_request_sent_ns)),
        }
    }
}

impl<K> Default for RouteRequestContext<K> {
    fn default() -> Self {
        Self {
            keys_requested: Vec::new(),
            decompression_time_ns: AtomicI64::new(0),
            response_deserialization_time_ns: AtomicI64::new(0),
            record_deserialization_time_ns: AtomicI64::new(0),
            request_serialization_time_ns: AtomicI64::new(0),
        }
    }
}

impl<K> RouteRequestContext<K> {
    /// Append a key to this route's dispatch list.
    ///
    /// **Java**: `void addKeyInfo(K key, byte[] serializedKey, int partitionId)`
    fn add_key_info(&mut self, key: K, serialized_key: Vec<u8>, partition_id: i32) {
        self.keys_requested
            .push(KeyInfo::new(key, serialized_key, partition_id));
    }
}

/// Base context for multi-key scatter-gather requests (batch get and compute).
///
/// Tracks all per-route sub-requests and their associated timing data, the
/// full set of keys in the original request, partial-failure state, and
/// fanout bookkeeping.
///
/// In Java this is an abstract class; in Rust it is a concrete struct held by
/// `BatchGetRequestContext` (and in the future by `ComputeRequestContext`).
///
/// **Java equivalent**: `abstract MultiKeyRequestContext<K, V> extends RequestContext`
/// (`MultiKeyRequestContext.java` lines 25–303)
pub struct MultiKeyRequestContext<K> {
    /// Shared request context (version, routing state, timing, …).
    ///
    /// **Java**: fields inherited from `RequestContext`
    base: RequestContext,

    /// Per-route dispatch contexts, keyed by replica URL.
    ///
    /// **Java**: `private final Map<String, RouteRequestContext<K>> routeRequests`
    route_requests: HashMap<String, RouteRequestContext<K>>,

    /// Replicas already used per partition — consulted when building retry
    /// requests so the same replica is not chosen again.
    ///
    /// **Java**: `private Map<Integer, Set<String>> routesForPartition`
    routes_for_partition: HashMap<i32, HashSet<String>>,

    /// Total number of keys in the original (non-retry) request.
    ///
    /// **Java**: `final int numKeysInRequest`
    num_keys_in_request: usize,

    /// Number of keys whose responses have been received so far.
    ///
    /// **Java**: `AtomicInteger numKeysCompleted`
    num_keys_completed: AtomicI32,

    /// Whether a partial result is acceptable (some keys found, some not).
    ///
    /// **Java**: `final boolean isPartialSuccessAllowed`
    is_partial_success_allowed: bool,

    /// Set once all fanout responses (or errors) have been processed.
    ///
    /// **Java**: `private boolean completed`
    completed: bool,

    /// Number of distinct routes the request was fanned out to.
    ///
    /// **Java**: `private int fanoutSize`
    fanout_size: usize,

    /// Keys in the original request.
    ///
    /// **Java**: `private Set<K> keys`
    keys: HashSet<K>,

    /// Monotonic origin the two timestamps below are measured against. Java reads
    /// `System.nanoTime()` directly; both are arbitrary-origin monotonic clocks, so only
    /// differences are meaningful. A wall clock would let an NTP correction land between the
    /// two samples and yield a skewed or negative latency.
    origin: Instant,

    /// Nanoseconds from `origin` to the first sub-request being sent.
    /// `-1` means not yet recorded.
    ///
    /// **Java**: `private final AtomicLong firstRequestSentTS`
    first_request_sent_ts: AtomicI64,

    /// Nanoseconds from `origin` to the first response being received.
    /// `-1` means not yet recorded.
    ///
    /// **Java**: `private final AtomicLong firstResponseReceivedTS`
    first_response_received_ts: Arc<AtomicI64>,

    /// Error from any failed sub-request (set once, first error wins).
    ///
    /// **Java**: `private final AtomicReference<Throwable> partialResponseException`
    partial_response_error: Mutex<Option<String>>,

    /// Shared accumulator for total decompression time (nanoseconds) across
    /// all routes. Populated by the `route_response_handler` closure which
    /// captures a clone. Read before `complete()` to set the base context's
    /// `decompression_time`.
    ///
    /// This is separate from the per-route `RouteRequestContext.decompression_time_ns`
    /// because the handler closure cannot access the per-route map.
    decompression_ns_accumulator: Arc<AtomicI64>,

    /// Shared accumulator for total deserialization time (nanoseconds) across
    /// all routes. Same pattern as `decompression_ns_accumulator`.
    deserialization_ns_accumulator: Arc<AtomicI64>,

    /// Shared retry metadata. `None` means retry is not configured.
    /// Set via `init_retry_context()` by the retry layer before passing
    /// the context to `multi_key_streaming_request`. The `Arc` is shared
    /// so the retry client can call `set_retry_request_triggered()` after
    /// the timer fires, while the spawn task can read it for metrics.
    ///
    /// **Java field**: `MultiKeyRetryContext<K, V> retryContext`
    /// (`MultiKeyRequestContext.java` line 46)
    retry_context: Option<Arc<MultiKeyRetryContext>>,
}

/// Retry metadata for multi-key operations.
///
/// Shared via `Arc` between the original request context (owned by the
/// streaming spawn task) and the retry client. Uses `AtomicBool` for
/// lock-free updates.
///
/// **Java equivalent**: `MultiKeyRequestContext.RetryContext<K, V>`
/// (`MultiKeyRequestContext.java` lines 300-307)
#[derive(Debug)]
pub struct MultiKeyRetryContext {
    /// Whether the retry request was actually triggered (timer fired and
    /// budget allowed).
    ///
    /// **Java**: `retryRequestContext != null` signals the retry fired.
    /// (`RetriableAvroGenericStoreClient.java` line 413)
    retry_request_triggered: AtomicBool,
}

impl Default for MultiKeyRetryContext {
    fn default() -> Self {
        Self {
            retry_request_triggered: AtomicBool::new(false),
        }
    }
}

impl MultiKeyRetryContext {
    /// Mark that the retry was actually triggered.
    pub fn set_retry_request_triggered(&self) {
        self.retry_request_triggered.store(true, Ordering::Relaxed);
    }

    /// Whether the retry was triggered.
    pub fn is_retry_request_triggered(&self) -> bool {
        self.retry_request_triggered.load(Ordering::Relaxed)
    }
}

impl<K> MultiKeyRequestContext<K> {
    /// Create a new multi-key request context.
    ///
    /// **Java**: `public MultiKeyRequestContext(int numKeysInRequest, boolean isPartialSuccessAllowed)`
    /// (`MultiKeyRequestContext.java` lines 53–64)
    pub fn new(num_keys_in_request: usize, is_partial_success_allowed: bool) -> Self {
        Self {
            base: RequestContext::new(0, RequestType::MultiGetStreaming),
            route_requests: HashMap::new(),
            routes_for_partition: HashMap::new(),
            num_keys_in_request,
            num_keys_completed: AtomicI32::new(0),
            is_partial_success_allowed,
            completed: false,
            fanout_size: 0,
            keys: HashSet::new(),
            origin: Instant::now(),
            first_request_sent_ts: AtomicI64::new(-1),
            first_response_received_ts: Arc::new(AtomicI64::new(-1)),
            partial_response_error: Mutex::new(None),
            decompression_ns_accumulator: Arc::new(AtomicI64::new(0)),
            deserialization_ns_accumulator: Arc::new(AtomicI64::new(0)),
            retry_context: None,
        }
    }

    /// Initialize retry context — signals this request is retry-eligible.
    /// Returns an `Arc` clone for the retry client to call
    /// `set_retry_request_triggered()` after the timer fires.
    ///
    /// **Java**: `requestContext.retryContext = new MultiKeyRetryContext<K, V>()`
    /// (`RetriableAvroGenericStoreClient.java` line 377)
    pub fn init_retry_context(&mut self) -> Arc<MultiKeyRetryContext> {
        let ctx = Arc::new(MultiKeyRetryContext::default());
        self.retry_context = Some(Arc::clone(&ctx));
        ctx
    }

    /// Get the retry context, if initialized.
    pub fn get_retry_context(&self) -> Option<&Arc<MultiKeyRetryContext>> {
        self.retry_context.as_ref()
    }

    /// Get a clone of the decompression time accumulator for use in handler closures.
    ///
    /// The handler closure captures this `Arc<AtomicI64>` and calls `fetch_add`
    /// per-record. The accumulated value is read before `complete()` to set the
    /// base context's `decompression_time`.
    pub fn decompression_ns_accumulator(&self) -> Arc<AtomicI64> {
        Arc::clone(&self.decompression_ns_accumulator)
    }

    /// Get a clone of the deserialization time accumulator for use in handler closures.
    pub fn deserialization_ns_accumulator(&self) -> Arc<AtomicI64> {
        Arc::clone(&self.deserialization_ns_accumulator)
    }

    /// Return a lightweight recorder that route tasks can use to mark the
    /// first response without moving the full request context into the task.
    pub(crate) fn response_received_timestamp_recorder(&self) -> ResponseReceivedTimestampRecorder {
        ResponseReceivedTimestampRecorder::new(
            Arc::clone(&self.first_response_received_ts),
            self.origin,
        )
    }

    /// Get a reference to the base request context.
    pub fn base(&self) -> &RequestContext {
        &self.base
    }

    /// Get a mutable reference to the base request context.
    pub fn base_mut(&mut self) -> &mut RequestContext {
        &mut self.base
    }

    /// Set the full key set for this request.
    ///
    /// **Java**: `public void setKeys(Set<K> keys)`
    pub fn set_keys(&mut self, keys: HashSet<K>) {
        self.keys = keys;
    }

    /// Return all keys in this request.
    ///
    /// **Java**: `public Set<K> getKeys()`
    pub fn get_keys(&self) -> &HashSet<K> {
        &self.keys
    }

    /// Take all keys out of this context, leaving it empty.
    /// Used by routing to avoid borrow conflicts with `add_key`.
    pub fn take_keys(&mut self) -> HashSet<K> {
        std::mem::take(&mut self.keys)
    }
}

impl<K> MultiKeyRequestContext<K> {
    /// Assign a key to a route and record the partition mapping.
    ///
    /// **Java**: `public void addKey(String route, K key, byte[] serializedKey, int partitionId)`
    /// (`MultiKeyRequestContext.java` lines 98-102)
    pub fn add_key(&mut self, route: String, key: K, serialized_key: Vec<u8>, partition_id: i32) {
        self.route_requests
            .entry(route.clone())
            .or_default()
            .add_key_info(key, serialized_key, partition_id);
        self.routes_for_partition
            .entry(partition_id)
            .or_default()
            .insert(route);
    }

    /// Return the set of route URLs that have keys assigned.
    ///
    /// **Java**: `public Set<String> getRoutes()`
    pub fn get_routes(&self) -> impl Iterator<Item = &String> {
        self.route_requests.keys()
    }

    /// Return the keys dispatched to a specific route.
    ///
    /// **Java**: `List<KeyInfo<K>> keysForRoutes(String route)`
    pub fn keys_for_route(&self, route: &str) -> &[KeyInfo<K>] {
        self.route_requests
            .get(route)
            .map(|rrc| rrc.keys_requested.as_slice())
            .unwrap_or(&[])
    }

    /// Move the keys dispatched to `route` out of the context, for the route
    /// task to own. Nothing reads them from the context after dispatch.
    pub(crate) fn take_keys_for_route(&mut self, route: &str) -> Vec<KeyInfo<K>> {
        self.route_requests
            .get_mut(route)
            .map(|rrc| std::mem::take(&mut rrc.keys_requested))
            .unwrap_or_default()
    }

    /// Return the set of routes already used for a given partition.
    /// Used during retry routing to exclude previously-tried replicas.
    ///
    /// **Java**: `public Map<Integer, Set<String>> getRoutesForPartitionMapping()`
    pub fn get_routes_for_partition_mapping(&self) -> &HashMap<i32, HashSet<String>> {
        &self.routes_for_partition
    }

    /// Replace the routes-for-partition mapping (used when copying state to a
    /// retry context).
    ///
    /// **Java**: `public void setRoutesForPartitionMapping(...)`
    /// (`MultiKeyRequestContext.java` lines 224-237)
    pub fn set_routes_for_partition_mapping(&mut self, mapping: HashMap<i32, HashSet<String>>) {
        self.routes_for_partition = mapping;
    }

    /// Set the fanout size (number of distinct routes).
    ///
    /// **Java**: `public void setFanoutSize(int fanoutSize)`
    pub fn set_fanout_size(&mut self, size: usize) {
        self.fanout_size = size;
    }

    /// Return the fanout size.
    ///
    /// **Java**: `public int getFanoutSize()`
    pub fn get_fanout_size(&self) -> usize {
        self.fanout_size
    }

    /// Return the total number of keys in the original request.
    ///
    /// **Java**: `final int numKeysInRequest`
    pub fn get_num_keys_in_request(&self) -> usize {
        self.num_keys_in_request
    }

    /// Increment the count of completed keys and return the new total.
    ///
    /// **Java**: `AtomicInteger numKeysCompleted` (incremented externally)
    pub fn increment_num_keys_completed(&self) -> i32 {
        self.num_keys_completed.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Return the number of keys completed so far.
    pub fn get_num_keys_completed(&self) -> i32 {
        self.num_keys_completed.load(Ordering::Relaxed)
    }

    /// Return whether partial success is allowed.
    ///
    /// **Java**: `final boolean isPartialSuccessAllowed`
    pub fn is_partial_success_allowed(&self) -> bool {
        self.is_partial_success_allowed
    }

    /// Record the decompression time for a specific route (in nanoseconds).
    ///
    /// **Java**: `void recordDecompressionTime(String routeId, long latencyInNS)`
    pub fn record_decompression_time(&self, route: &str, latency_ns: i64) {
        if let Some(rrc) = self.route_requests.get(route) {
            rrc.decompression_time_ns
                .fetch_add(latency_ns, Ordering::Relaxed);
        }
    }

    /// Record the response deserialization time for a route (in nanoseconds).
    ///
    /// **Java**: `void recordRequestDeserializationTime(String routeId, long latencyInNS)`
    pub fn record_response_deserialization_time(&self, route: &str, latency_ns: i64) {
        if let Some(rrc) = self.route_requests.get(route) {
            rrc.response_deserialization_time_ns
                .fetch_add(latency_ns, Ordering::Relaxed);
        }
    }

    /// Record the record deserialization time for a route (in nanoseconds).
    ///
    /// **Java**: `void recordRecordDeserializationTime(String routeId, long latencyInNS)`
    pub fn record_record_deserialization_time(&self, route: &str, latency_ns: i64) {
        if let Some(rrc) = self.route_requests.get(route) {
            rrc.record_deserialization_time_ns
                .fetch_add(latency_ns, Ordering::Relaxed);
        }
    }

    /// Record the request serialization time for a route (in nanoseconds).
    ///
    /// **Java**: `void recordRequestSerializationTime(String routeId, long latencyInNS)`
    pub fn record_request_serialization_time(&self, route: &str, latency_ns: i64) {
        if let Some(rrc) = self.route_requests.get(route) {
            rrc.request_serialization_time_ns
                .fetch_add(latency_ns, Ordering::Relaxed);
        }
    }

    /// Record that a sub-request was sent for the given route.
    /// Only the first call sets `first_request_sent_ts`.
    ///
    /// **Java**: `void recordRequestSentTimeStamp(String routeId)`
    /// (`MultiKeyRequestContext.java` lines 182-188)
    pub fn record_request_sent_timestamp(&self) {
        self.first_request_sent_ts
            .compare_exchange(
                -1,
                self.origin.elapsed().as_nanos() as i64,
                Ordering::SeqCst,
                Ordering::Relaxed,
            )
            .ok();
    }

    /// Record that a response was received (first call sets the timestamp).
    ///
    /// **Java**: `void recordRequestSubmissionToResponseHandlingTime(String routeId)`
    pub fn record_response_received_timestamp(&self) {
        self.response_received_timestamp_recorder().record_now();
    }

    /// Store the first partial-response error (subsequent errors are dropped).
    ///
    /// **Java**: `void setPartialResponseExceptionIfNull(Throwable exception)`
    pub fn set_partial_response_error_if_absent(&self, error: String) {
        if let Ok(mut guard) = self.partial_response_error.lock()
            && guard.is_none()
        {
            *guard = Some(error);
        }
    }

    /// Return the partial-response error, if any.
    ///
    /// **Java**: `Optional<Throwable> getPartialResponseException()`
    pub fn get_partial_response_error(&self) -> Option<String> {
        self.partial_response_error
            .lock()
            .ok()
            .and_then(|g| g.clone())
    }

    /// Whether the request completed without any errors.
    ///
    /// **Java**: `private boolean isCompletedWithoutErrors()`
    fn is_completed_without_errors(&self) -> bool {
        self.completed && self.get_partial_response_error().is_none()
    }

    /// Whether the request completed with a partial response that is acceptable.
    ///
    /// **Java**: `boolean isCompletedSuccessfullyWithPartialResponse()`
    pub fn is_completed_successfully_with_partial_response(&self) -> bool {
        self.completed
            && self.is_partial_success_allowed
            && self.get_partial_response_error().is_some()
    }

    /// Whether the overall outcome is acceptable (full success or allowed partial).
    ///
    /// **Java**: `boolean isCompletedAcceptably()`
    pub fn is_completed_acceptably(&self) -> bool {
        if !self.completed {
            return false;
        }
        if self.is_completed_without_errors() {
            return true;
        }
        self.is_partial_success_allowed && self.is_completed_successfully_with_partial_response()
    }

    /// Roll up per-route timing into the base context and compute
    /// submission-to-first-response latency. Must be called once all
    /// sub-requests have completed.
    ///
    /// **Java**: `void complete()`
    /// (`MultiKeyRequestContext.java` lines 123-147)
    pub fn complete(&mut self) {
        if self.completed {
            return;
        }
        self.completed = true;

        let timings = self.timing_source().roll_up();
        self.base.set_decompression_time(timings.decompression_ms);
        self.base
            .set_response_deserialization_time(timings.deserialization_ms);
        self.base
            .set_request_serialization_time(timings.serialization_ms);

        let sent = self.first_request_sent_ts.load(Ordering::Relaxed);
        if sent != -1 {
            self.base.set_request_sent_timestamp_ns(sent);
        }
        if let Some(submission_to_handling_ms) = timings.submission_to_handling_ms {
            self.base
                .set_request_submission_to_response_handling_time(submission_to_handling_ms);
        }

        // Run what was registered to fire when the request completes, such as the Helix group
        // routing strategy's latency recording. The `completed` guard keeps this to one run.
        self.base.complete_request();
    }

    /// What [`complete`](Self::complete) rolls up, with the times the routes add as they answer
    /// read when it is rolled up. The routes' own times, and when the first was sent, are taken
    /// as they stand, so this is taken once the routes are sent.
    pub(crate) fn timing_source(&self) -> MultiKeyTimingSource {
        let mut route_decompression_ns = 0;
        let mut route_deserialization_ns = 0;
        let mut request_serialization_ns = 0;
        for rrc in self.route_requests.values() {
            route_decompression_ns += rrc.decompression_time_ns.load(Ordering::Relaxed);
            route_deserialization_ns +=
                rrc.response_deserialization_time_ns.load(Ordering::Relaxed)
                    + rrc.record_deserialization_time_ns.load(Ordering::Relaxed);
            request_serialization_ns += rrc.request_serialization_time_ns.load(Ordering::Relaxed);
        }
        MultiKeyTimingSource {
            route_decompression_ns,
            route_deserialization_ns,
            request_serialization_ns,
            first_request_sent_ns: self.first_request_sent_ts.load(Ordering::Relaxed),
            first_response_received_ns: Arc::clone(&self.first_response_received_ts),
            decompression_ns: Arc::clone(&self.decompression_ns_accumulator),
            deserialization_ns: Arc::clone(&self.deserialization_ns_accumulator),
        }
    }

    /// Copy state needed to construct a retry request context.
    ///
    /// **Java**: `protected void copyStateToRetryRequestContext(MultiKeyRequestContext retryContext)`
    /// (`MultiKeyRequestContext.java` lines 149-157)
    pub fn copy_state_to_retry_context(&self, retry: &mut MultiKeyRequestContext<K>) {
        retry
            .base
            .set_current_version(self.base.get_current_version());
        retry
            .base
            .set_helix_group_id(self.base.get_helix_group_id());
        retry.base.set_retry_request(true);
        retry.set_routes_for_partition_mapping(self.routes_for_partition.clone());
        for route in self.base.get_route_request_map().keys() {
            retry
                .base
                .get_route_request_map_mut()
                .insert(route.clone(), Box::pin(std::future::ready(200i32)));
        }
    }
}

/// Request context for Venice batch-get (multi-key scatter-gather) operations.
///
/// Thin wrapper over [`MultiKeyRequestContext`] that fixes the request type to
/// `MultiGetStreaming` and adds batch-get-specific retry context creation.
///
/// **Java equivalent**: `BatchGetRequestContext<K, V> extends MultiKeyRequestContext<K, V>`
/// (`BatchGetRequestContext.java`)
pub struct BatchGetRequestContext<K> {
    /// Shared multi-key request state.
    ///
    /// **Java**: fields inherited from `MultiKeyRequestContext`
    inner: MultiKeyRequestContext<K>,
}

impl<K> BatchGetRequestContext<K> {
    /// Create a new batch-get request context.
    ///
    /// **Java**: `public BatchGetRequestContext(int numKeysInRequest, boolean isPartialSuccessAllowed)`
    pub fn new(num_keys_in_request: usize, is_partial_success_allowed: bool) -> Self {
        Self {
            inner: MultiKeyRequestContext::new(num_keys_in_request, is_partial_success_allowed),
        }
    }

    /// Wrap an existing [`MultiKeyRequestContext`] into a `BatchGetRequestContext`.
    ///
    /// Used to wrap a retry context created via `copy_state_to_retry_context`.
    pub(crate) fn from_inner(inner: MultiKeyRequestContext<K>) -> Self {
        Self { inner }
    }

    /// Get a reference to the inner multi-key request context.
    pub fn inner(&self) -> &MultiKeyRequestContext<K> {
        &self.inner
    }

    /// Get a mutable reference to the inner multi-key request context.
    pub fn inner_mut(&mut self) -> &mut MultiKeyRequestContext<K> {
        &mut self.inner
    }

    /// Consume this wrapper and return the inner `MultiKeyRequestContext`.
    pub fn into_inner(self) -> MultiKeyRequestContext<K> {
        self.inner
    }

    /// The request type is always `MultiGetStreaming` for batch get.
    ///
    /// **Java**: `public RequestType getRequestType() { return RequestType.MULTI_GET_STREAMING; }`
    pub fn get_request_type(&self) -> RequestType {
        RequestType::MultiGetStreaming
    }
}

/// Request context for Venice compute (multi-key scatter-gather) operations.
///
/// Thin wrapper over [`MultiKeyRequestContext`] that fixes the request type to
/// `ComputeStreaming` and adds compute-specific retry context creation.
///
/// **Java equivalent**: `ComputeRequestContext<K, V> extends MultiKeyRequestContext<K, V>`
/// (`ComputeRequestContext.java`)
pub struct ComputeRequestContext<K> {
    /// Shared multi-key request state.
    ///
    /// **Java**: fields inherited from `MultiKeyRequestContext`
    inner: MultiKeyRequestContext<K>,
}

impl<K> ComputeRequestContext<K> {
    /// Create a new compute request context.
    ///
    /// **Java**: `public ComputeRequestContext(int numKeysInRequest, boolean isPartialSuccessAllowed)`
    pub fn new(num_keys_in_request: usize, is_partial_success_allowed: bool) -> Self {
        Self {
            inner: MultiKeyRequestContext::new(num_keys_in_request, is_partial_success_allowed),
        }
    }

    /// Wrap an existing [`MultiKeyRequestContext`] into a `ComputeRequestContext`.
    ///
    /// Used to wrap a retry context created via `copy_state_to_retry_context`.
    pub(crate) fn from_inner(inner: MultiKeyRequestContext<K>) -> Self {
        Self { inner }
    }

    /// Get a reference to the inner multi-key request context.
    pub fn inner(&self) -> &MultiKeyRequestContext<K> {
        &self.inner
    }

    /// Get a mutable reference to the inner multi-key request context.
    pub fn inner_mut(&mut self) -> &mut MultiKeyRequestContext<K> {
        &mut self.inner
    }

    /// Consume this wrapper and return the inner `MultiKeyRequestContext`.
    pub fn into_inner(self) -> MultiKeyRequestContext<K> {
        self.inner
    }

    /// The request type is always `ComputeStreaming` for compute.
    ///
    /// **Java**: `public RequestType getRequestType() { return RequestType.COMPUTE_STREAMING; }`
    pub fn get_request_type(&self) -> RequestType {
        RequestType::ComputeStreaming
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // -----------------------------------------------------------------------
    // KeyInfo
    // -----------------------------------------------------------------------

    #[test]
    fn test_key_info_with_typed_key() {
        let ki = KeyInfo::new("my_key".to_string(), b"ser".to_vec(), 5);
        assert_eq!(ki.get_key(), "my_key");
        assert_eq!(ki.get_serialized_key(), b"ser");
        assert_eq!(ki.get_partition_id(), 5);
    }

    #[test]
    fn test_key_info_with_byte_key() {
        let ki = KeyInfo::new(b"key".to_vec(), b"ser".to_vec(), 3);
        assert_eq!(ki.get_key(), &b"key".to_vec());
        assert_eq!(ki.get_serialized_key(), b"ser");
        assert_eq!(ki.get_partition_id(), 3);
    }

    // -----------------------------------------------------------------------
    // MultiKeyRequestContext — construction & basic accessors
    // -----------------------------------------------------------------------

    #[test]
    fn test_multi_key_context_new() {
        let ctx = MultiKeyRequestContext::<Vec<u8>>::new(10, true);
        assert_eq!(ctx.get_num_keys_in_request(), 10);
        assert!(ctx.is_partial_success_allowed());
        assert_eq!(ctx.get_num_keys_completed(), 0);
        assert_eq!(ctx.get_fanout_size(), 0);
        assert!(ctx.get_keys().is_empty());
        assert!(!ctx.is_completed_acceptably());
    }

    #[test]
    fn test_set_and_get_keys() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(2, false);
        ctx.set_keys([b"a".to_vec(), b"b".to_vec()].into_iter().collect());
        // len() + contains() together guarantee both distinct keys are present:
        // if a key were duplicated, len would be 2 but one contains would fail.
        assert_eq!(ctx.get_keys().len(), 2);
        assert!(ctx.get_keys().contains(&b"a".to_vec()));
        assert!(ctx.get_keys().contains(&b"b".to_vec()));
    }

    // -----------------------------------------------------------------------
    // add_key / get_routes / keys_for_route / routes_for_partition
    // -----------------------------------------------------------------------

    #[test]
    fn test_add_key_groups_by_route() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(3, false);
        ctx.add_key("r1".into(), b"k1".to_vec(), b"k1".to_vec(), 0);
        ctx.add_key("r1".into(), b"k2".to_vec(), b"k2".to_vec(), 0);
        ctx.add_key("r2".into(), b"k3".to_vec(), b"k3".to_vec(), 1);

        let routes: Vec<&String> = ctx.get_routes().collect();
        assert_eq!(routes.len(), 2);

        assert_eq!(ctx.keys_for_route("r1").len(), 2);
        assert_eq!(ctx.keys_for_route("r2").len(), 1);
        assert!(ctx.keys_for_route("r_nonexistent").is_empty());
    }

    #[test]
    fn test_add_key_with_string_typed_key() {
        let mut ctx = MultiKeyRequestContext::<String>::new(1, false);
        ctx.add_key("r1".into(), "hello".to_string(), b"ser_hello".to_vec(), 0);

        let infos = ctx.keys_for_route("r1");
        assert_eq!(infos.len(), 1);
        assert_eq!(infos[0].get_key(), "hello");
        assert_eq!(infos[0].get_serialized_key(), b"ser_hello");
    }

    #[test]
    fn test_routes_for_partition_mapping() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(2, false);
        ctx.add_key("r1".into(), b"k1".to_vec(), b"k1".to_vec(), 0);
        ctx.add_key("r2".into(), b"k2".to_vec(), b"k2".to_vec(), 0);

        let mapping = ctx.get_routes_for_partition_mapping();
        let routes_for_p0 = mapping.get(&0).unwrap();
        assert!(routes_for_p0.contains("r1"));
        assert!(routes_for_p0.contains("r2"));
    }

    // -----------------------------------------------------------------------
    // fanout_size
    // -----------------------------------------------------------------------

    #[test]
    fn test_fanout_size() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        assert_eq!(ctx.get_fanout_size(), 0);
        ctx.set_fanout_size(3);
        assert_eq!(ctx.get_fanout_size(), 3);
    }

    // -----------------------------------------------------------------------
    // num_keys_completed (atomic)
    // -----------------------------------------------------------------------

    #[test]
    fn test_increment_num_keys_completed() {
        let ctx = MultiKeyRequestContext::<Vec<u8>>::new(5, false);
        assert_eq!(ctx.get_num_keys_completed(), 0);
        assert_eq!(ctx.increment_num_keys_completed(), 1);
        assert_eq!(ctx.increment_num_keys_completed(), 2);
        assert_eq!(ctx.get_num_keys_completed(), 2);
    }

    // -----------------------------------------------------------------------
    // Partial-response error tracking
    // -----------------------------------------------------------------------

    #[test]
    fn test_partial_response_error_first_wins() {
        let ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, true);
        assert!(ctx.get_partial_response_error().is_none());

        ctx.set_partial_response_error_if_absent("first error".into());
        assert_eq!(ctx.get_partial_response_error().unwrap(), "first error");

        ctx.set_partial_response_error_if_absent("second error".into());
        assert_eq!(
            ctx.get_partial_response_error().unwrap(),
            "first error",
            "only the first error should be stored"
        );
    }

    // -----------------------------------------------------------------------
    // Timing recording
    // -----------------------------------------------------------------------

    #[test]
    fn test_record_timing_accumulates() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(2, false);
        ctx.add_key("r1".into(), b"k1".to_vec(), b"k1".to_vec(), 0);

        ctx.record_decompression_time("r1", 100);
        ctx.record_decompression_time("r1", 200);
        ctx.record_response_deserialization_time("r1", 50);
        ctx.record_record_deserialization_time("r1", 30);
        ctx.record_request_serialization_time("r1", 10);

        ctx.record_decompression_time("r_missing", 999);

        ctx.complete();
        assert!(ctx.base().get_decompression_time() > 0.0);
        assert!(ctx.base().get_response_deserialization_time() > 0.0);
        assert!(ctx.base().get_request_serialization_time() > 0.0);
    }

    /// A timing source taken once the routes are sent reads what they add as they answer, which
    /// a read's recorder rolls up when the read completes, and rolls it up as `complete` does.
    #[test]
    fn test_timing_source_reads_what_the_routes_add_after_it_is_taken() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        ctx.add_key("r1".into(), b"k1".to_vec(), b"k1".to_vec(), 0);
        ctx.record_request_serialization_time("r1", 3_000_000);
        ctx.record_request_sent_timestamp();
        let source = ctx.timing_source();
        assert_eq!(source.roll_up().submission_to_handling_ms, None);

        ctx.decompression_ns_accumulator()
            .fetch_add(1_000_000, Ordering::Relaxed);
        ctx.deserialization_ns_accumulator()
            .fetch_add(2_000_000, Ordering::Relaxed);
        ctx.record_response_received_timestamp();
        let rolled_up = source.roll_up();
        assert_eq!(
            (
                rolled_up.decompression_ms,
                rolled_up.deserialization_ms,
                rolled_up.serialization_ms,
            ),
            (1.0, 2.0, 3.0)
        );
        assert!(rolled_up.submission_to_handling_ms.is_some());

        ctx.complete();
        assert_eq!(
            (
                ctx.base().get_decompression_time(),
                ctx.base().get_response_deserialization_time(),
                ctx.base().get_request_serialization_time(),
                Some(
                    ctx.base()
                        .get_request_submission_to_response_handling_time()
                ),
            ),
            (
                rolled_up.decompression_ms,
                rolled_up.deserialization_ms,
                rolled_up.serialization_ms,
                rolled_up.submission_to_handling_ms,
            )
        );
    }

    // -----------------------------------------------------------------------
    // complete() — timing rollup & idempotence
    // -----------------------------------------------------------------------

    /// A batch request finishes through `complete()`, and the Helix group routing strategy
    /// records its latency in a callback on the base context, so `complete()` runs the
    /// callbacks, once.
    #[test]
    fn test_complete_runs_the_completion_callbacks_once() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        ctx.base().when_complete(Box::new(move || {
            counter.fetch_add(1, Ordering::Relaxed);
        }));

        ctx.complete();
        ctx.complete();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    // -----------------------------------------------------------------------
    // decompression_ns_accumulator — shared atomic for handler closure
    // -----------------------------------------------------------------------

    #[test]
    fn test_decompression_accumulator_starts_at_zero() {
        let ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        let acc = ctx.decompression_ns_accumulator();
        assert_eq!(acc.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_decompression_accumulator_shared_across_clones() {
        let ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        let acc1 = ctx.decompression_ns_accumulator();
        let acc2 = ctx.decompression_ns_accumulator();

        acc1.fetch_add(100, Ordering::Relaxed);
        acc2.fetch_add(200, Ordering::Relaxed);

        // Both clones write to the same AtomicI64.
        assert_eq!(acc1.load(Ordering::Relaxed), 300);
        assert_eq!(acc2.load(Ordering::Relaxed), 300);
    }

    #[test]
    fn test_complete_includes_decompression_accumulator() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        ctx.add_key("r1".into(), b"k".to_vec(), b"k".to_vec(), 0);

        // Simulate handler closure writing to the accumulator.
        let acc = ctx.decompression_ns_accumulator();
        acc.fetch_add(5_000_000, Ordering::Relaxed); // 5ms

        ctx.complete();
        // complete() should include the accumulator value.
        assert!(
            ctx.base().get_decompression_time() >= 5.0,
            "expected >= 5.0ms, got {}ms",
            ctx.base().get_decompression_time()
        );
    }

    #[test]
    fn test_complete_sums_per_route_and_accumulator() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(2, false);
        ctx.add_key("r1".into(), b"k1".to_vec(), b"k1".to_vec(), 0);

        // Per-route decompression (existing mechanism).
        ctx.record_decompression_time("r1", 1_000_000); // 1ms

        // Handler accumulator (new mechanism).
        let acc = ctx.decompression_ns_accumulator();
        acc.fetch_add(2_000_000, Ordering::Relaxed); // 2ms

        ctx.complete();
        // Should be sum of both: 3ms.
        assert!(
            ctx.base().get_decompression_time() >= 3.0,
            "expected >= 3.0ms, got {}ms",
            ctx.base().get_decompression_time()
        );
    }

    // -----------------------------------------------------------------------
    // deserialization_ns_accumulator — shared atomic for handler closure
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialization_accumulator_starts_at_zero() {
        let ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        let acc = ctx.deserialization_ns_accumulator();
        assert_eq!(acc.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_deserialization_accumulator_shared_across_clones() {
        let ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        let acc1 = ctx.deserialization_ns_accumulator();
        let acc2 = ctx.deserialization_ns_accumulator();

        acc1.fetch_add(100, Ordering::Relaxed);
        acc2.fetch_add(200, Ordering::Relaxed);

        assert_eq!(acc1.load(Ordering::Relaxed), 300);
    }

    #[test]
    fn test_complete_includes_deserialization_accumulator() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        ctx.add_key("r1".into(), b"k".to_vec(), b"k".to_vec(), 0);

        let acc = ctx.deserialization_ns_accumulator();
        acc.fetch_add(3_000_000, Ordering::Relaxed); // 3ms

        ctx.complete();
        assert!(
            ctx.base().get_response_deserialization_time() >= 3.0,
            "expected >= 3.0ms, got {}ms",
            ctx.base().get_response_deserialization_time()
        );
    }

    #[test]
    fn test_complete_is_idempotent() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        ctx.add_key("r1".into(), b"k".to_vec(), b"k".to_vec(), 0);
        ctx.record_decompression_time("r1", 1_000_000);

        ctx.complete();
        let first = ctx.base().get_decompression_time();

        ctx.record_decompression_time("r1", 9_000_000);
        ctx.complete();
        assert_eq!(ctx.base().get_decompression_time(), first);
    }

    // -----------------------------------------------------------------------
    // Timestamps (request sent / response received)
    // -----------------------------------------------------------------------

    #[test]
    fn test_record_request_sent_timestamp_first_wins() {
        let ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        ctx.record_request_sent_timestamp();
        let ts1 = ctx.first_request_sent_ts.load(Ordering::Relaxed);
        assert_ne!(ts1, -1);

        std::thread::sleep(std::time::Duration::from_millis(1));
        ctx.record_request_sent_timestamp();
        let ts2 = ctx.first_request_sent_ts.load(Ordering::Relaxed);
        assert_eq!(ts1, ts2);
    }

    #[test]
    fn test_record_response_received_timestamp_first_wins() {
        let ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        ctx.record_response_received_timestamp();
        let ts1 = ctx.first_response_received_ts.load(Ordering::Relaxed);
        assert_ne!(ts1, -1);

        std::thread::sleep(std::time::Duration::from_millis(1));
        ctx.record_response_received_timestamp();
        let ts2 = ctx.first_response_received_ts.load(Ordering::Relaxed);
        assert_eq!(ts1, ts2);
    }

    #[test]
    fn test_complete_sets_submission_to_response_time() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        ctx.add_key("r1".into(), b"k".to_vec(), b"k".to_vec(), 0);

        ctx.record_request_sent_timestamp();
        std::thread::sleep(std::time::Duration::from_millis(5));
        ctx.record_response_received_timestamp();

        ctx.complete();
        let latency = ctx
            .base()
            .get_request_submission_to_response_handling_time();
        assert!(latency >= 4.0, "Expected at least 4ms, got {latency}ms");
        assert_ne!(ctx.base().get_request_sent_timestamp_ns(), -1);
    }

    // -----------------------------------------------------------------------
    // Completion predicates
    // -----------------------------------------------------------------------

    #[test]
    fn test_is_completed_acceptably_full_success() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(1, false);
        assert!(!ctx.is_completed_acceptably());
        ctx.complete();
        assert!(ctx.is_completed_acceptably());
    }

    #[test]
    fn test_is_completed_acceptably_partial_allowed() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(2, true);
        ctx.set_partial_response_error_if_absent("some route failed".into());
        ctx.complete();
        assert!(ctx.is_completed_acceptably());
        assert!(ctx.is_completed_successfully_with_partial_response());
    }

    #[test]
    fn test_is_completed_acceptably_partial_not_allowed() {
        let mut ctx = MultiKeyRequestContext::<Vec<u8>>::new(2, false);
        ctx.set_partial_response_error_if_absent("some route failed".into());
        ctx.complete();
        assert!(!ctx.is_completed_acceptably());
    }

    // -----------------------------------------------------------------------
    // copy_state_to_retry_context
    // -----------------------------------------------------------------------

    #[test]
    fn test_copy_state_to_retry_context() {
        let mut original = MultiKeyRequestContext::<Vec<u8>>::new(3, true);
        original.base_mut().set_current_version(5);
        original.base_mut().set_helix_group_id(2);
        original.add_key("r1".into(), b"k".to_vec(), b"k".to_vec(), 0);

        let mut retry = MultiKeyRequestContext::<Vec<u8>>::new(1, true);
        original.copy_state_to_retry_context(&mut retry);

        assert_eq!(retry.base().get_current_version(), 5);
        assert_eq!(retry.base().get_helix_group_id(), 2);
        assert!(retry.base().is_retry_request());
        let mapping = retry.get_routes_for_partition_mapping();
        assert!(mapping.get(&0).unwrap().contains("r1"));
    }

    // -----------------------------------------------------------------------
    // BatchGetRequestContext
    // -----------------------------------------------------------------------

    #[test]
    fn test_batch_get_request_type() {
        let ctx = BatchGetRequestContext::<Vec<u8>>::new(5, false);
        assert_eq!(ctx.get_request_type(), RequestType::MultiGetStreaming);
    }

    #[test]
    fn test_batch_get_delegates_to_inner() {
        let mut ctx = BatchGetRequestContext::<Vec<u8>>::new(3, true);
        ctx.inner_mut()
            .add_key("r1".into(), b"k1".to_vec(), b"k1".to_vec(), 0);
        assert_eq!(ctx.inner().keys_for_route("r1").len(), 1);
        assert!(ctx.inner().is_partial_success_allowed());
    }

    // -----------------------------------------------------------------------
    // ComputeRequestContext
    // -----------------------------------------------------------------------

    #[test]
    fn test_compute_request_type() {
        let ctx = ComputeRequestContext::<Vec<u8>>::new(5, false);
        assert_eq!(ctx.get_request_type(), RequestType::ComputeStreaming);
    }

    #[test]
    fn test_compute_delegates_to_inner() {
        let mut ctx = ComputeRequestContext::<Vec<u8>>::new(3, true);
        ctx.inner_mut()
            .add_key("r1".into(), b"k1".to_vec(), b"k1".to_vec(), 0);
        assert_eq!(ctx.inner().keys_for_route("r1").len(), 1);
        assert!(ctx.inner().is_partial_success_allowed());
    }
}
