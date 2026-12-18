//! Request context for Venice Fast Client.
//!
//! This module provides the `RequestContext` type which carries all the intermediate
//! fields required for communication between different tiers during request processing.
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.fastclient.RequestContext`
//!
//! # Overview
//!
//! `RequestContext` is used to:
//! - Track request metadata (ID, type, version)
//! - Store timing information (serialization, decompression, latency)
//! - Manage routing state (Helix group, retry status)
//! - Track replica availability
//! - Hold references to health monitor and result futures
//!
//! # Example
//!
//! ```
//! use venice_client::client::request_context::{RequestContext, RequestType};
//!
//! let mut ctx = RequestContext::new(12345, RequestType::MultiGet);
//! ctx.set_helix_group_id(2);
//! ctx.set_retry_request(false);
//! ctx.set_current_version(5);
//!
//! assert_eq!(ctx.get_request_id(), 12345);
//! assert_eq!(ctx.get_request_type(), RequestType::MultiGet);
//! assert_eq!(ctx.get_helix_group_id(), 2);
//! assert!(!ctx.is_retry_request());
//! ```

mod batch_get_request_context;
mod get_request_context;

pub(crate) use batch_get_request_context::MultiKeyTimingSource;
pub use batch_get_request_context::{
    BatchGetRequestContext, ComputeRequestContext, KeyInfo, MultiKeyRequestContext,
};
pub use get_request_context::GetRequestContext;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};

/// Type alias for completion callback registry to reduce complexity.
type CompletionCallbacks = Arc<Mutex<Vec<Box<dyn FnOnce() + Send>>>>;

/// Request type enumeration.
///
/// Maps to `com.linkedin.venice.read.RequestType` in Java.
///
/// # Variants
///
/// - `SingleGet`: Single key GET request
/// - `MultiGet`: Batch GET request for multiple keys
/// - `MultiGetStreaming`: Streaming batch GET request
/// - `ComputeStreaming`: Streaming compute request
///
/// Note: Java's `RequestType` enum also has a non-streaming `COMPUTE` variant,
/// but the fast client exclusively uses `COMPUTE_STREAMING` — the non-streaming
/// `COMPUTE` is only used by the thin client (Router-based) path. Since this
/// Rust crate only implements the fast client, we omit the `Compute` variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestType {
    SingleGet,
    MultiGet,
    MultiGetStreaming,
    ComputeStreaming,
}

impl RequestType {
    /// Check if this is a single-get request.
    pub fn is_single_get(&self) -> bool {
        matches!(self, RequestType::SingleGet)
    }

    /// Check if this is a streaming request.
    pub fn is_streaming(&self) -> bool {
        matches!(
            self,
            RequestType::MultiGetStreaming | RequestType::ComputeStreaming
        )
    }

    /// Return the OTel dimension value for the `venice.request.method` dimension.
    ///
    /// Matches Java's `RequestType.getDimensionValue()` which defaults to
    /// `name().toLowerCase()`.
    ///
    /// **Java**: `VeniceDimensionInterface.getDimensionValue()`
    /// (`internal/venice-client-common/src/main/java/com/linkedin/venice/stats/dimensions/VeniceDimensionInterface.java` line 31)
    pub fn dimension_value(&self) -> &'static str {
        match self {
            RequestType::SingleGet => "single_get",
            RequestType::MultiGet => "multi_get",
            RequestType::MultiGetStreaming => "multi_get_streaming",
            RequestType::ComputeStreaming => "compute_streaming",
        }
    }
}

/// Request context for tracking routing and metrics.
///
/// Contains all the intermediate fields required for communication between different tiers
/// during request processing. This struct tracks request state, timing information, routing
/// decisions, and replica availability.
///
/// Maps to `com.linkedin.venice.fastclient.RequestContext` in Java.
///
/// # Fields
///
/// ## Request Identification
/// - `request_id`: Unique identifier for the request
/// - `request_type`: Type of request (single-get, multi-get, etc.)
///
/// ## Routing State
/// - `helix_group_id`: Selected Helix group ID for this request (-1 if not set)
/// - `is_retry_request`: Whether this is a retry of a previous request
/// - `server_cluster_name`: Name of the server cluster handling the request
/// - `current_version`: Current store version being accessed
///
/// ## Timing Information
/// - `decompression_time`: Time spent decompressing response (milliseconds)
/// - `response_deserialization_time`: Time spent deserializing response (milliseconds)
/// - `request_serialization_time`: Time spent serializing request (milliseconds)
/// - `request_submission_to_response_handling_time`: End-to-end latency (milliseconds)
/// - `request_sent_timestamp_ns`: Nanoseconds from the request's own start to the moment it was
///   sent. Monotonic and relative, like Java's `System.nanoTime()` difference — not a wall clock.
///
/// ## Replica Tracking
/// - `no_available_replica`: Whether any partition has no available replicas
/// - `partitions_with_no_available_replica`: Set of partition IDs with no available replicas
///
/// ## Load Control
/// - `request_rejected_by_load_controller`: Whether request was rejected due to load
/// - `request_rejection_ratio`: Rejection ratio from load controller
///
/// ## Async Coordination
/// - `completion_callbacks`: Callbacks invoked when request completes (similar to Java's `CompletableFuture.whenComplete()`)
/// - `route_request_map`: Map of route URLs to their completion futures
///
/// ## Success Tracking
/// - `success_request_key_count`: Number of successfully processed keys
///
/// # Example
///
/// ```
/// use venice_client::client::request_context::{RequestContext, RequestType};
///
/// // Create a new context for a multi-get request
/// let mut ctx = RequestContext::new(12345, RequestType::MultiGet);
///
/// // Set routing information
/// ctx.set_helix_group_id(2);
/// ctx.set_current_version(5);
/// ctx.set_server_cluster_name("my-cluster".to_string());
///
/// // Track timing
/// ctx.set_request_serialization_time(1.5);
/// assert_eq!(ctx.get_request_serialization_time(), 1.5);
///
/// // Mark as retry if needed
/// ctx.set_retry_request(true);
/// assert!(ctx.is_retry_request());
///
/// // Track replica availability
/// ctx.add_non_available_replica_partition(3);
/// assert!(ctx.has_non_available_partition());
/// ```
pub struct RequestContext {
    // Request identification
    /// Unique request ID
    request_id: i64,

    /// Type of request
    request_type: RequestType,

    // Routing state
    /// Helix group ID for this request (-1 if not set)
    helix_group_id: i32,

    /// Whether this is a retry request
    is_retry_request: bool,

    /// Server cluster name
    server_cluster_name: Option<String>,

    /// Current store version
    current_version: i32,

    // Timing information (in milliseconds unless otherwise noted)
    /// Decompression time (ms)
    decompression_time: f64,

    /// Response deserialization time (ms)
    response_deserialization_time: f64,

    /// Request serialization time (ms)
    request_serialization_time: f64,

    /// Time spent transcoding the request (ns), accumulated per-request: key
    /// transcoding through the store's key transcoder, plus any request-body
    /// transcoding a compute caller reported. Rust-only — no Java equivalent.
    transcode_time_ns: i64,

    /// Request submission to response handling time (ms)
    request_submission_to_response_handling_time: f64,

    /// Nanoseconds from the request's own start to the moment it was sent. Relative and
    /// monotonic, matching Java's `System.nanoTime()` semantics rather than a wall clock.
    request_sent_timestamp_ns: i64,

    // Replica tracking
    /// Whether any partition has no available replicas
    no_available_replica: bool,

    /// Partitions with no available replicas
    partitions_with_no_available_replica: HashSet<i32>,

    // Load control
    /// Whether request was rejected by load controller
    request_rejected_by_load_controller: bool,

    /// Request rejection ratio from load controller
    request_rejection_ratio: f64,

    // Async coordination
    /// Callbacks to invoke when request completes (similar to Java's CompletableFuture.whenComplete)
    ///
    /// This allows registering callbacks that will be executed when the request finishes,
    /// enabling latency tracking, metrics collection, and other completion handlers.
    completion_callbacks: CompletionCallbacks,

    /// Map of route URLs to their completion futures.
    ///
    /// In Java, the values are `CompletableFuture<Integer>` from
    /// `routeRequestFuture.getOriginalFuture()` — live futures that carry the HTTP
    /// status code and can be awaited by other code. In Rust, health tracking is
    /// handled by `RequestTracker` (which is completed separately via
    /// `request_tracker.complete(status)`), so the future values here are unused
    /// placeholders (`std::future::ready(0)`).
    ///
    /// Only the **keys** of this map are read — `route_request()` in
    /// `request_metadata.rs` collects them as `excluded_instances` to ensure
    /// speculative retry queries pick a different replica (see `RequestBasedMetadata::get_replica`).
    ///
    /// Keep consistency with Java design. But since only keys are used,
    /// consider simplifying to `HashSet<String>` to avoid the unnecessary
    /// `Pin<Box<dyn Future>>` allocation per route.
    route_request_map: HashMap<String, Pin<Box<dyn Future<Output = i32> + Send>>>,

    // Success tracking
    /// Number of successfully processed keys
    success_request_key_count: Arc<AtomicI32>,
}

impl RequestContext {
    /// Create a new request context.
    ///
    /// # Arguments
    ///
    /// * `request_id` - Unique identifier for the request
    /// * `request_type` - Type of request (single-get, multi-get, etc.)
    ///
    /// # Returns
    ///
    /// A new `RequestContext` with default values:
    /// - `helix_group_id`: -1 (not set)
    /// - `current_version`: -1 (not set)
    /// - All timing fields: -1.0 (not measured)
    /// - All boolean flags: false
    /// - All collections: empty
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::client::request_context::{RequestContext, RequestType};
    ///
    /// let ctx = RequestContext::new(12345, RequestType::SingleGet);
    /// assert_eq!(ctx.get_request_id(), 12345);
    /// assert_eq!(ctx.get_request_type(), RequestType::SingleGet);
    /// assert_eq!(ctx.get_helix_group_id(), -1);
    /// assert_eq!(ctx.get_current_version(), -1);
    /// ```
    pub fn new(request_id: i64, request_type: RequestType) -> Self {
        Self {
            request_id,
            request_type,
            helix_group_id: -1,
            is_retry_request: false,
            server_cluster_name: None,
            current_version: -1,
            decompression_time: -1.0,
            response_deserialization_time: -1.0,
            request_serialization_time: -1.0,
            transcode_time_ns: 0,
            request_submission_to_response_handling_time: -1.0,
            request_sent_timestamp_ns: -1,
            no_available_replica: false,
            partitions_with_no_available_replica: HashSet::new(),
            request_rejected_by_load_controller: false,
            request_rejection_ratio: 0.0,
            completion_callbacks: Arc::new(Mutex::new(Vec::new())),
            route_request_map: HashMap::new(),
            success_request_key_count: Arc::new(AtomicI32::new(0)),
        }
    }

    /// Builder method to set the Helix group ID.
    pub fn with_helix_group_id(mut self, group_id: i32) -> Self {
        self.helix_group_id = group_id;
        self
    }

    /// Set the Helix group ID.
    pub fn set_helix_group_id(&mut self, group_id: i32) {
        self.helix_group_id = group_id;
    }

    /// Get the Helix group ID.
    pub fn get_helix_group_id(&self) -> i32 {
        self.helix_group_id
    }

    /// Set whether this is a retry request.
    pub fn set_retry_request(&mut self, is_retry: bool) {
        self.is_retry_request = is_retry;
    }

    /// Check if this is a retry request.
    pub fn is_retry_request(&self) -> bool {
        self.is_retry_request
    }

    /// Set the server cluster name.
    pub fn set_server_cluster_name(&mut self, name: String) {
        self.server_cluster_name = Some(name);
    }

    /// Get the server cluster name.
    pub fn get_server_cluster_name(&self) -> Option<&str> {
        self.server_cluster_name.as_deref()
    }

    /// Set the current store version.
    pub fn set_current_version(&mut self, version: i32) {
        self.current_version = version;
    }

    /// Get the current store version.
    pub fn get_current_version(&self) -> i32 {
        self.current_version
    }

    /// Set request serialization time in milliseconds.
    pub fn set_request_serialization_time(&mut self, time_ms: f64) {
        self.request_serialization_time = time_ms;
    }

    /// Get request serialization time in milliseconds.
    pub fn get_request_serialization_time(&self) -> f64 {
        self.request_serialization_time
    }

    /// Accumulate request transcoding time in nanoseconds.
    pub fn add_transcode_time_ns(&mut self, ns: i64) {
        self.transcode_time_ns += ns;
    }

    /// Get the accumulated request transcoding time in nanoseconds.
    pub fn get_transcode_time_ns(&self) -> i64 {
        self.transcode_time_ns
    }

    /// Set decompression time in milliseconds.
    pub fn set_decompression_time(&mut self, time_ms: f64) {
        self.decompression_time = time_ms;
    }

    /// Get decompression time in milliseconds.
    pub fn get_decompression_time(&self) -> f64 {
        self.decompression_time
    }

    /// Set response deserialization time in milliseconds.
    pub fn set_response_deserialization_time(&mut self, time_ms: f64) {
        self.response_deserialization_time = time_ms;
    }

    /// Get response deserialization time in milliseconds.
    pub fn get_response_deserialization_time(&self) -> f64 {
        self.response_deserialization_time
    }

    /// Set request submission to response handling time in milliseconds.
    pub fn set_request_submission_to_response_handling_time(&mut self, time_ms: f64) {
        self.request_submission_to_response_handling_time = time_ms;
    }

    /// Get request submission to response handling time in milliseconds.
    pub fn get_request_submission_to_response_handling_time(&self) -> f64 {
        self.request_submission_to_response_handling_time
    }

    /// Set the nanoseconds elapsed from the request's start to when it was sent.
    pub fn set_request_sent_timestamp_ns(&mut self, timestamp_ns: i64) {
        self.request_sent_timestamp_ns = timestamp_ns;
    }

    /// Get the nanoseconds elapsed from the request's start to when it was sent. This is an
    /// interval, not a wall-clock instant: subtracting it from `now` yields nothing meaningful.
    pub fn get_request_sent_timestamp_ns(&self) -> i64 {
        self.request_sent_timestamp_ns
    }

    /// Add a partition that has no available replicas.
    ///
    /// # Arguments
    ///
    /// * `partition_id` - ID of the partition with no available replicas
    pub fn add_non_available_replica_partition(&mut self, partition_id: i32) {
        self.no_available_replica = true;
        self.partitions_with_no_available_replica
            .insert(partition_id);
    }

    /// Get the set of partitions with no available replicas.
    pub fn get_non_available_replica_partitions(&self) -> &HashSet<i32> {
        &self.partitions_with_no_available_replica
    }

    /// Check if there are any partitions with no available replicas.
    pub fn has_non_available_partition(&self) -> bool {
        !self.partitions_with_no_available_replica.is_empty()
    }

    /// Get the request ID.
    pub fn get_request_id(&self) -> i64 {
        self.request_id
    }

    /// Set the request ID.
    pub fn set_request_id(&mut self, request_id: i64) {
        self.request_id = request_id;
    }

    /// Get the request type.
    pub fn get_request_type(&self) -> RequestType {
        self.request_type
    }

    /// Increment the success request key count.
    pub fn increment_success_key_count(&self) -> i32 {
        self.success_request_key_count
            .fetch_add(1, Ordering::Relaxed)
    }

    /// Get the current success request key count.
    pub fn get_success_key_count(&self) -> i32 {
        self.success_request_key_count.load(Ordering::Relaxed)
    }

    /// Set whether the request was rejected by the load controller.
    pub fn set_request_rejected_by_load_controller(&mut self, rejected: bool) {
        self.request_rejected_by_load_controller = rejected;
    }

    /// Check if the request was rejected by the load controller.
    pub fn is_request_rejected_by_load_controller(&self) -> bool {
        self.request_rejected_by_load_controller
    }

    /// Set the request rejection ratio.
    pub fn set_request_rejection_ratio(&mut self, ratio: f64) {
        self.request_rejection_ratio = ratio;
    }

    /// Get the request rejection ratio.
    pub fn get_request_rejection_ratio(&self) -> f64 {
        self.request_rejection_ratio
    }

    /// Get a reference to the route request map.
    pub fn get_route_request_map(
        &self,
    ) -> &HashMap<String, Pin<Box<dyn Future<Output = i32> + Send>>> {
        &self.route_request_map
    }

    /// Get a mutable reference to the route request map.
    pub fn get_route_request_map_mut(
        &mut self,
    ) -> &mut HashMap<String, Pin<Box<dyn Future<Output = i32> + Send>>> {
        &mut self.route_request_map
    }

    /// Check if any partition has no available replicas.
    pub fn has_no_available_replica(&self) -> bool {
        self.no_available_replica
    }

    /// Register a callback to be invoked when the request completes.
    ///
    /// This is similar to Java's `CompletableFuture.whenComplete()`. The callback will be
    /// executed when `complete_request()` is called, typically by the client after the
    /// request finishes (successfully or with error).
    ///
    /// # Arguments
    ///
    /// * `callback` - Function to call when request completes
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::client::request_context::{RequestContext, RequestType};
    ///
    /// let ctx = RequestContext::new(123, RequestType::MultiGet);
    ///
    /// // Register a callback to track latency
    /// let start = tokio::time::Instant::now();
    /// ctx.when_complete(Box::new(move || {
    ///     let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    ///     println!("Request took {:.2}ms", elapsed_ms);
    /// }));
    /// ```
    pub fn when_complete(&self, callback: Box<dyn FnOnce() + Send>) {
        if let Ok(mut callbacks) = self.completion_callbacks.lock() {
            callbacks.push(callback);
        }
    }

    /// Complete the request and invoke all registered callbacks.
    ///
    /// This should be called by the client code when the request finishes (successfully
    /// or with error). All callbacks registered via `when_complete()` will be invoked.
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::client::request_context::{RequestContext, RequestType};
    /// use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
    ///
    /// let ctx = RequestContext::new(123, RequestType::MultiGet);
    /// let called = Arc::new(AtomicBool::new(false));
    /// let called_clone = called.clone();
    ///
    /// ctx.when_complete(Box::new(move || {
    ///     called_clone.store(true, Ordering::SeqCst);
    /// }));
    ///
    /// // When request completes
    /// ctx.complete_request();
    /// assert!(called.load(Ordering::SeqCst));
    /// ```
    pub fn complete_request(&self) {
        if let Ok(mut callbacks) = self.completion_callbacks.lock() {
            // Invoke all callbacks
            for callback in callbacks.drain(..) {
                callback();
            }
        }
    }
}

impl std::fmt::Debug for RequestContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestContext")
            .field("request_id", &self.request_id)
            .field("request_type", &self.request_type)
            .field("helix_group_id", &self.helix_group_id)
            .field("is_retry_request", &self.is_retry_request)
            .field("server_cluster_name", &self.server_cluster_name)
            .field("current_version", &self.current_version)
            .field("decompression_time", &self.decompression_time)
            .field(
                "response_deserialization_time",
                &self.response_deserialization_time,
            )
            .field(
                "request_serialization_time",
                &self.request_serialization_time,
            )
            .field(
                "request_submission_to_response_handling_time",
                &self.request_submission_to_response_handling_time,
            )
            .field("request_sent_timestamp_ns", &self.request_sent_timestamp_ns)
            .field("no_available_replica", &self.no_available_replica)
            .field(
                "partitions_with_no_available_replica",
                &self.partitions_with_no_available_replica,
            )
            .field(
                "request_rejected_by_load_controller",
                &self.request_rejected_by_load_controller,
            )
            .field("request_rejection_ratio", &self.request_rejection_ratio)
            .field(
                "completion_callbacks",
                &format!(
                    "<{} callbacks>",
                    self.completion_callbacks
                        .lock()
                        .map(|cb| cb.len())
                        .unwrap_or(0)
                ),
            )
            .field(
                "route_request_map",
                &format!("<{} routes>", self.route_request_map.len()),
            )
            .field(
                "success_request_key_count",
                &self.success_request_key_count.load(Ordering::Relaxed),
            )
            .finish()
    }
}

/// Retry context for tracking retry state.
///
/// Maps to `com.linkedin.venice.fastclient.GetRequestContext.RetryContext` in Java.
///
/// # Fields
///
/// - `long_tail_retry_request_triggered`: Whether a long-tail retry was triggered
/// - `error_retry_request_triggered`: Whether an error retry was triggered
/// - `retry_win`: Whether the retry request won over the original request
#[derive(Debug, Clone)]
pub struct RetryContext {
    /// Whether a long-tail retry request was triggered
    long_tail_retry_request_triggered: bool,

    /// Whether an error retry request was triggered
    error_retry_request_triggered: bool,

    /// Whether the retry request won over the original request
    ///
    /// (Java `GetRequestContext.java` line 79): Explore whether adding a new boolean named
    /// `original_win` to properly differentiate and maybe add more strict tests around
    /// these 2 flags will be helpful.
    retry_win: bool,
}

impl RetryContext {
    /// Create a new retry context with default values.
    pub fn new() -> Self {
        Self {
            long_tail_retry_request_triggered: false,
            error_retry_request_triggered: false,
            retry_win: false,
        }
    }

    /// Check if long-tail retry was triggered.
    pub fn is_long_tail_retry_request_triggered(&self) -> bool {
        self.long_tail_retry_request_triggered
    }

    /// Set whether long-tail retry was triggered.
    pub fn set_long_tail_retry_request_triggered(&mut self, triggered: bool) {
        self.long_tail_retry_request_triggered = triggered;
    }

    /// Check if error retry was triggered.
    pub fn is_error_retry_request_triggered(&self) -> bool {
        self.error_retry_request_triggered
    }

    /// Set whether error retry was triggered.
    pub fn set_error_retry_request_triggered(&mut self, triggered: bool) {
        self.error_retry_request_triggered = triggered;
    }

    /// Check if retry won.
    pub fn is_retry_win(&self) -> bool {
        self.retry_win
    }

    /// Set whether retry won.
    pub fn set_retry_win(&mut self, win: bool) {
        self.retry_win = win;
    }
}

impl Default for RetryContext {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_request_type() {
        assert!(RequestType::SingleGet.is_single_get());
        assert!(!RequestType::MultiGet.is_single_get());

        assert!(RequestType::MultiGetStreaming.is_streaming());
        assert!(RequestType::ComputeStreaming.is_streaming());
        assert!(!RequestType::SingleGet.is_streaming());

        assert_eq!(RequestType::SingleGet.dimension_value(), "single_get");
        assert_eq!(RequestType::MultiGet.dimension_value(), "multi_get");
    }

    #[test]
    fn test_request_context_creation() {
        let ctx = RequestContext::new(123, RequestType::SingleGet);

        assert_eq!(ctx.get_request_id(), 123);
        assert_eq!(ctx.get_request_type(), RequestType::SingleGet);
        assert_eq!(ctx.get_helix_group_id(), -1);
        assert_eq!(ctx.get_current_version(), -1);
        assert!(!ctx.is_retry_request());
        assert!(!ctx.has_no_available_replica());
        assert_eq!(ctx.get_decompression_time(), -1.0);
        assert_eq!(ctx.get_request_serialization_time(), -1.0);
    }

    #[test]
    fn test_request_context_builder() {
        let ctx = RequestContext::new(456, RequestType::MultiGet).with_helix_group_id(5);

        assert_eq!(ctx.get_request_id(), 456);
        assert_eq!(ctx.get_helix_group_id(), 5);
    }

    #[test]
    fn test_request_context_setters() {
        let mut ctx = RequestContext::new(789, RequestType::ComputeStreaming);

        ctx.set_helix_group_id(3);
        assert_eq!(ctx.get_helix_group_id(), 3);

        ctx.set_retry_request(true);
        assert!(ctx.is_retry_request());

        ctx.set_server_cluster_name("test-cluster".to_string());
        assert_eq!(ctx.get_server_cluster_name(), Some("test-cluster"));

        ctx.set_current_version(10);
        assert_eq!(ctx.get_current_version(), 10);

        ctx.set_request_serialization_time(5.5);
        assert_eq!(ctx.get_request_serialization_time(), 5.5);

        ctx.set_decompression_time(2.3);
        assert_eq!(ctx.get_decompression_time(), 2.3);

        ctx.set_response_deserialization_time(3.7);
        assert_eq!(ctx.get_response_deserialization_time(), 3.7);

        ctx.set_request_submission_to_response_handling_time(10.5);
        assert_eq!(ctx.get_request_submission_to_response_handling_time(), 10.5);
    }

    #[test]
    fn test_transcode_time_defaults_to_zero() {
        let ctx = RequestContext::new(1, RequestType::MultiGetStreaming);
        assert_eq!(ctx.get_transcode_time_ns(), 0);
    }

    #[test]
    fn test_transcode_time_accumulates() {
        let mut ctx = RequestContext::new(1, RequestType::MultiGetStreaming);
        ctx.add_transcode_time_ns(1000);
        ctx.add_transcode_time_ns(2000);
        ctx.add_transcode_time_ns(3000);
        assert_eq!(ctx.get_transcode_time_ns(), 6000);
    }

    #[test]
    fn test_non_available_replica_partitions() {
        let mut ctx = RequestContext::new(111, RequestType::MultiGet);

        assert!(!ctx.has_non_available_partition());
        assert!(ctx.get_non_available_replica_partitions().is_empty());

        ctx.add_non_available_replica_partition(1);
        assert!(ctx.has_non_available_partition());
        assert!(ctx.has_no_available_replica());
        assert_eq!(ctx.get_non_available_replica_partitions().len(), 1);

        ctx.add_non_available_replica_partition(2);
        assert_eq!(ctx.get_non_available_replica_partitions().len(), 2);

        // Adding same partition again should not increase count (HashSet)
        ctx.add_non_available_replica_partition(1);
        assert_eq!(ctx.get_non_available_replica_partitions().len(), 2);
    }

    #[test]
    fn test_success_key_count() {
        let ctx = RequestContext::new(222, RequestType::MultiGet);

        assert_eq!(ctx.get_success_key_count(), 0);

        ctx.increment_success_key_count();
        assert_eq!(ctx.get_success_key_count(), 1);

        ctx.increment_success_key_count();
        ctx.increment_success_key_count();
        assert_eq!(ctx.get_success_key_count(), 3);
    }

    #[test]
    fn test_load_controller_fields() {
        let mut ctx = RequestContext::new(333, RequestType::MultiGet);

        assert!(!ctx.is_request_rejected_by_load_controller());
        assert_eq!(ctx.get_request_rejection_ratio(), 0.0);

        ctx.set_request_rejected_by_load_controller(true);
        assert!(ctx.is_request_rejected_by_load_controller());

        ctx.set_request_rejection_ratio(0.25);
        assert_eq!(ctx.get_request_rejection_ratio(), 0.25);
    }

    #[test]
    fn test_request_id_getter_setter() {
        let mut ctx = RequestContext::new(444, RequestType::SingleGet);

        assert_eq!(ctx.get_request_id(), 444);

        ctx.set_request_id(555);
        assert_eq!(ctx.get_request_id(), 555);
    }

    #[test]
    fn test_request_type_getter() {
        let ctx = RequestContext::new(666, RequestType::ComputeStreaming);

        assert_eq!(ctx.get_request_type(), RequestType::ComputeStreaming);
        assert!(ctx.get_request_type().is_streaming());
    }

    #[test]
    fn test_completion_callbacks() {
        use std::sync::atomic::AtomicBool;

        let ctx = RequestContext::new(777, RequestType::MultiGet);
        let called = Arc::new(AtomicBool::new(false));
        let called_clone = called.clone();

        // Register a callback
        ctx.when_complete(Box::new(move || {
            called_clone.store(true, Ordering::Release);
        }));

        // Callback should not be called yet
        assert!(!called.load(Ordering::Acquire));

        // Complete the request
        ctx.complete_request();

        // Callback should now be called
        assert!(called.load(Ordering::Acquire));
    }

    #[test]
    fn test_multiple_completion_callbacks() {
        use std::sync::atomic::AtomicI32;

        let ctx = RequestContext::new(888, RequestType::MultiGet);
        let counter = Arc::new(AtomicI32::new(0));

        // Register multiple callbacks
        for _ in 0..5 {
            let counter_clone = counter.clone();
            ctx.when_complete(Box::new(move || {
                counter_clone.fetch_add(1, Ordering::Relaxed);
            }));
        }

        assert_eq!(counter.load(Ordering::Relaxed), 0);

        // Complete the request
        ctx.complete_request();

        // All callbacks should be called
        assert_eq!(counter.load(Ordering::Relaxed), 5);

        // Completing again should not call callbacks again (they're drained)
        ctx.complete_request();
        assert_eq!(counter.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn test_completion_callback_with_timing() {
        use tokio::time::Instant;

        let ctx = RequestContext::new(999, RequestType::MultiGet);
        let elapsed_ms = Arc::new(Mutex::new(0.0f64));
        let elapsed_clone = elapsed_ms.clone();

        let start = Instant::now();

        // Register callback to measure latency
        ctx.when_complete(Box::new(move || {
            let elapsed = start.elapsed().as_secs_f64() * 1000.0;
            *elapsed_clone.lock().unwrap() = elapsed;
        }));

        // Simulate some work
        std::thread::sleep(std::time::Duration::from_millis(10));

        // Complete the request
        ctx.complete_request();

        // Verify latency was recorded
        let recorded = *elapsed_ms.lock().unwrap();
        assert!(
            recorded >= 10.0,
            "Expected at least 10ms, got {}ms",
            recorded
        );
    }

    #[test]
    fn test_retry_context_creation() {
        let ctx = RetryContext::new();

        assert!(!ctx.is_long_tail_retry_request_triggered());
        assert!(!ctx.is_error_retry_request_triggered());
        assert!(!ctx.is_retry_win());
    }

    #[test]
    fn test_retry_context_setters() {
        let mut ctx = RetryContext::new();

        ctx.set_long_tail_retry_request_triggered(true);
        assert!(ctx.is_long_tail_retry_request_triggered());

        ctx.set_error_retry_request_triggered(true);
        assert!(ctx.is_error_retry_request_triggered());

        ctx.set_retry_win(true);
        assert!(ctx.is_retry_win());
    }

    #[test]
    fn test_retry_context_default() {
        let ctx = RetryContext::default();

        assert!(!ctx.is_long_tail_retry_request_triggered());
        assert!(!ctx.is_error_retry_request_triggered());
        assert!(!ctx.is_retry_win());
    }
}
