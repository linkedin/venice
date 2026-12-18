//! Avro Generic Store Client - Main client implementation for Venice Fast Client
//!
//! This module provides the core client functionality for reading from Venice stores.
//!
//! **Java reference**: `com.linkedin.venice.fastclient.DispatchingAvroGenericStoreClient`
//! Location: `/venice/clients/venice-client/src/main/java/com/linkedin/venice/fastclient/DispatchingAvroGenericStoreClient.java`

use super::serialize_compute_request;
use super::serialize_multi_get_request;
use super::types::{EntityResponse, ValueRead, VeniceResponseMap, raw_bytes, raw_entity};
use crate::client::StreamingHandle;
use crate::client::VeniceKeyBound;
use crate::client::request_context::{
    BatchGetRequestContext, ComputeRequestContext, GetRequestContext, KeyInfo,
    MultiKeyRequestContext, MultiKeyTimingSource, RequestType,
};
use crate::config::ClientConfig;
use crate::error::{VeniceError, VeniceResult};
use crate::meta::{RequestBasedMetadata, RequestTracker};
use crate::metrics::{
    AbandonSignal, ClientMetrics, ClientRequestMetricsGuard, FanoutType, OriginalProgress,
    RejectionReason, RequestOutcome, RequestTimings, RouteRequestOutcome, SC_BAD_GATEWAY,
    SC_INTERNAL_SERVER_ERROR, SC_NOT_FOUND, SC_OK, app_http_status_from_error,
    route_http_status_from_error, route_metric_name,
};
use crate::schema::deserialize_multi_get_response;
use crate::schema::{compute_protocol_schemas, deserialize_compute_response};
use crate::transport::{
    CallContext, CompressionStrategy, RequestExtension, TransportClient, TransportClientResponse,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE as BASE64};
use bytes::Bytes;
use log::error;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use tokio::sync::{Notify, mpsc};
use tokio::time::Instant;

/// Result of processing a single route's transport response.
///
/// Returned by the per-request-type response handler closure passed to
/// `multi_key_streaming_request`. Lets the shared method distinguish
/// success, route-level failure, and streaming footer errors.
enum RouteResponseResult<K, V> {
    /// Successfully processed records: `(key, value)` pairs to send on the channel,
    /// plus the count of successful (found) keys for metrics.
    Ok {
        items: Vec<(K, V)>,
        success_key_count: u32,
    },

    /// Route-level error (transport, deserialization, protocol validation).
    /// The route is marked as failed.
    RouteError(VeniceError),

    /// A record failed after earlier records of the route were decoded. Those
    /// records are sent, then the route fails as with `RouteError`: its other
    /// keys stay unanswered, so the retry layer can ask for them again.
    /// **Java**: `decodeBatchGetResponse` hands each record to the callback as
    /// it decodes it, and a decompression failure fails the route.
    RouteErrorAfterRecords {
        items: Vec<(K, V)>,
        success_key_count: u32,
        error: VeniceError,
    },

    /// Streaming footer error from server. Any items produced before the footer
    /// are included so they can still be sent, but the route is marked failed.
    FooterError {
        status: i32,
        detail: String,
        items: Vec<(K, V)>,
    },
}

/// Map a panicked/aborted response-handler `spawn_blocking` task into a
/// route-level error so the route fails cleanly instead of aborting the whole
/// multi-key request. The caller keeps the original `route_keys` (the handler
/// only borrowed a clone), so the downstream error-fallback path still emits a
/// per-key entry for every key on the route.
fn route_error_from_handler_panic<K, V>(
    join_err: tokio::task::JoinError,
) -> RouteResponseResult<K, V> {
    error!("Response handler task panicked: {}", join_err);
    RouteResponseResult::RouteError(VeniceError::ClientException(format!(
        "Response handler task panicked: {}",
        join_err
    )))
}

/// URI separator constant
/// **Java**: `private static final String URI_SEPARATOR = "/";` (line 75)
pub(crate) const URI_SEPARATOR: &str = "/";

/// Storage type constant for URI composition
/// **Java**: `AbstractAvroStoreClient.TYPE_STORAGE` (line 186)
pub(crate) const TYPE_STORAGE: &str = "storage";

/// Compute type constant for URI composition
/// **Java**: `AbstractAvroStoreClient.TYPE_COMPUTE`
pub(crate) const TYPE_COMPUTE: &str = "compute";

/// Base64 format suffix for keys
/// **Java**: `AbstractAvroStoreClient.B64_FORMAT` (line 187)
const B64_FORMAT: &str = "?f=b64";

// ---------------------------------------------------------------------------
// Venice HTTP header constants
// **Java**: `com.linkedin.venice.HttpConstants`
// ---------------------------------------------------------------------------

/// Header key for Venice API version.
const HEADER_API_VERSION: &str = "X-VENICE-API-VERSION";

/// Header key for the number of keys in a multi-key request.
const HEADER_KEY_COUNT: &str = "X-VENICE-KEY-COUNT";

/// Header key signaling a streaming response is expected.
/// **Java**: `HttpConstants.VENICE_STREAMING`
const HEADER_STREAMING: &str = "X-VENICE-STREAMING";

/// Header key for the value schema ID in compute requests.
/// **Java**: `HttpConstants.VENICE_COMPUTE_VALUE_SCHEMA_ID`
const HEADER_COMPUTE_VALUE_SCHEMA_ID: &str = "X-VENICE-COMPUTE-VALUE-SCHEMA-ID";

/// API version for multi-get requests (protocol version 1).
/// **Java**: `ReadAvroProtocolDefinition.MULTI_GET_CLIENT_REQUEST_V1.getProtocolVersion()`
const API_VERSION_MULTI_GET: &str = "1";

/// API version for compute requests (protocol version 3, ComputeRequestV3).
/// **Java**: `ReadAvroProtocolDefinition.COMPUTE_REQUEST_V3.getProtocolVersion()`
const API_VERSION_COMPUTE: &str = "3";

/// Dispatching Avro Generic Store Client
///
/// This client handles routing, serialization, and deserialization for Venice store operations.
///
/// **Java equivalent**: `DispatchingAvroGenericStoreClient<K, V>`
/// (DispatchingAvroGenericStoreClient.java lines 73-1105)
pub struct AvroGenericStoreClient {
    /// Store metadata for routing and schema information
    /// **Java**: `protected final StoreMetadata metadata;` (line 82)
    metadata: Arc<RequestBasedMetadata>,

    /// Client configuration
    /// **Java**: `private final ClientConfig config;` (line 84)
    #[allow(dead_code)]
    config: ClientConfig,

    /// Transport client for Venice storage GET requests
    /// **Java**: `private final TransportClient transportClient;` (line 85)
    transport_client: Arc<dyn TransportClient>,

    /// Application-level OTel metrics (CallCount, CallTime).
    /// **Java equivalent**: `StatsAvroGenericStoreClient` wraps the dispatching client.
    client_metrics: ClientMetrics,
}

/// The first route failure of a multi-key fan-out: the message the caller is given and the
/// app-level status its metrics report. Java derives both from one `partialResponseException`,
/// so they are captured together rather than raced for independently.
#[derive(Debug)]
struct RouteFailure {
    message: String,
    app_status: u16,
}

/// What a read's multi-key original has done so far, which the read's recorder reads when the read
/// completes: its routes' times, rolled up as the request's own completion does, and its first
/// route failure.
#[derive(Debug)]
struct MultiKeyOriginalProgress {
    timings: MultiKeyTimingSource,
    first_route_failure: Arc<OnceLock<RouteFailure>>,
}

impl OriginalProgress for MultiKeyOriginalProgress {
    fn timings(&self) -> RequestTimings {
        let timings = self.timings.roll_up();
        RequestTimings {
            serialization_ms: timings.serialization_ms,
            submission_to_handling_ms: timings.submission_to_handling_ms.unwrap_or_default(),
            decompression_ms: timings.decompression_ms,
            deserialization_ms: timings.deserialization_ms,
        }
    }

    fn first_route_failure_status(&self) -> Option<u16> {
        self.first_route_failure
            .get()
            .map(|failure| failure.app_status)
    }
}

/// The replica an in-flight speculative attempt selected, published so its sibling can avoid it.
///
/// The invariant: an attempt's decision is resolved here before any sibling routes. Both attempts
/// run in spawned tasks and either may reach routing first, so a sibling blocks on
/// [`wait`](Self::wait) until this slot holds a decision. Java gets that ordering for free —
/// `super.get(...)` routes synchronously before the retry task is scheduled, and
/// `createRetryRequestContext` aliases the original's live `routeRequestMap` rather than copying
/// it, so the exclusion is always populated by the time the retry runs.
///
/// [`resolve_without_route`](Self::resolve_without_route) keeps the wait bounded: an attempt that
/// fails before selecting a replica must still release its sibling.
#[derive(Clone, Debug)]
pub(crate) struct SelectedRoute(Arc<(OnceLock<Option<RoutingDecision>>, Notify)>);

/// What an attempt chose, published so its sibling can avoid repeating it.
#[derive(Clone, Debug)]
pub(crate) struct RoutingDecision {
    /// The replica this attempt selected.
    pub(crate) route: String,
    /// The Helix group it was drawn from, or `-1` when Helix routing is not in use. The sibling
    /// passes this to `get_helix_group_id`, which then steps to a different group.
    pub(crate) helix_group_id: i32,
    /// The store version this attempt read, or `-1` if unknown. A sibling reads the same one.
    pub(crate) current_version: i32,
    /// The partition this attempt read, or `-1` if unknown. A sibling reads the same one.
    pub(crate) partition_id: i32,
}

/// `result`, abandoning `guard` when it is an error.
///
/// For the steps Java's `DispatchingAvroGenericStoreClient` runs before handing the request on:
/// `verifyMetadataInitialized()` and `metadata.routeRequest(...)`, which serializes the key and
/// picks the partition, throw synchronously, so `StatsAvroGenericStoreClient.recordMetrics` never
/// runs and the request records no `call_count`.
fn unrecorded_on_error<T>(
    guard: &mut ClientRequestMetricsGuard,
    result: VeniceResult<T>,
) -> VeniceResult<T> {
    if result.is_err() {
        guard.abandon();
    }
    result
}

/// Return `result`, leaving a read's original unrecorded if it failed: the original failed before
/// its metrics guard exists, and so before it was dispatched (see [`unrecorded_on_error`]).
fn unrecorded_original_on_error<T>(
    abandon_signal: Option<&AbandonSignal>,
    result: VeniceResult<T>,
) -> VeniceResult<T> {
    if result.is_err()
        && let Some(original) = abandon_signal.and_then(AbandonSignal::original)
    {
        original.mark_unrecorded();
    }
    result
}

/// Race `exchange` against `tracker`'s routing timeout.
///
/// At `routing_request_default_timeout_ms` the caller gets `RoutingTimeout` while the exchange
/// keeps running in a detached task, and its late response is discarded. Java completes the
/// transport future with SC_GONE at that point but does not cancel the R2 request, which has no
/// cancel hook (InstanceHealthMonitor.java:217-232, R2TransportClient.java:42). Dropping the
/// exchange instead would reset its HTTP/2 stream or close its HTTP/1.1 connection on a replica
/// that is already slow. The transport's own timeout (`HttpClientOptions::request_timeout` for the
/// built-in client) still bounds the detached exchange.
///
/// `biased` polls the exchange first, so a response that already arrived wins over a timeout that
/// fired in the same wakeup.
async fn race_routing_timeout<F>(
    exchange: F,
    tracker: &mut RequestTracker,
) -> VeniceResult<TransportClientResponse>
where
    F: std::future::Future<Output = VeniceResult<TransportClientResponse>> + Send + 'static,
{
    let mut exchange = Box::pin(exchange);
    tokio::select! {
        biased;
        result = &mut exchange => result,
        _ = tracker.timed_out() => {
            tokio::spawn(async move {
                let _ = exchange.await;
            });
            Err(VeniceError::RoutingTimeout)
        }
    }
}

/// The caller-facing outcome of a single get whose transport returned `response`, counting a
/// returned value as read: a healthy 200 or 404, or the failure's app-level status.
fn single_get_outcome(response: &VeniceResult<TransportClientResponse>) -> RequestOutcome {
    match response {
        // Java: healthy request with keyCount>=1 → HTTP 200
        Ok(_) => RequestOutcome {
            is_healthy: true,
            http_status: SC_OK as u16,
            request_key_count: 1,
            response_key_count: 1,
        },
        // Java: healthy request with keyCount=0 → HTTP 404
        Err(VeniceError::KeyNotFound) => RequestOutcome {
            is_healthy: true,
            http_status: SC_NOT_FOUND as u16,
            request_key_count: 1,
            response_key_count: 0,
        },
        // The caller-facing metric takes Java's app-level status: a routing timeout's 410, a
        // 429, a server's own status, or 500 for a failure that carries none.
        Err(e) => RequestOutcome {
            is_healthy: false,
            http_status: app_http_status_from_error(e),
            request_key_count: 1,
            response_key_count: 0,
        },
    }
}

/// The part of a single get that runs in its own task: the HTTP exchange, its routing timeout,
/// and what is recorded from the transport's result alone.
struct SingleGetExchange {
    transport: Arc<dyn TransportClient>,
    url: String,
    route: String,
    call_context: CallContext,
    request_tracker: RequestTracker,
    metrics_guard: ClientRequestMetricsGuard,
    abandon_signal: Option<AbandonSignal>,
    client_metrics: ClientMetrics,
    metadata: Arc<RequestBasedMetadata>,
    cluster_name: String,
    /// When the request was routed: Java's `nanoTsBeforeSendingRequest`.
    start_time: Instant,
    serialization_time_ms: f64,
    transcode_time_ns: i64,
}

/// What a [`SingleGetExchange`] hands back to its caller.
struct SingleGetExchangeOutcome {
    response: VeniceResult<TransportClientResponse>,
    metrics_guard: ClientRequestMetricsGuard,
    /// Java's `requestSubmissionToResponseHandlingTime`, in milliseconds.
    submission_to_handling_ms: f64,
}

impl SingleGetExchange {
    async fn run(self, outcome_tx: tokio::sync::oneshot::Sender<SingleGetExchangeOutcome>) {
        let Self {
            transport,
            url,
            route,
            call_context,
            mut request_tracker,
            metrics_guard,
            abandon_signal,
            client_metrics,
            metadata,
            cluster_name,
            start_time,
            serialization_time_ms,
            transcode_time_ns,
        } = self;

        // The route's own timer, started at its send, so `route.call_time` is this route's
        // latency. Java does not time a route this way: `recordPerRouteMetrics` measures every
        // route from the request's first send to when its callback runs after the request
        // completes, so Java's route times are close to the request's latency.
        let route_start = Instant::now();

        // **Java**: CompletableFuture<TransportClientResponse> transportFuture = transportClient.get(url);
        let exchange = async move { transport.get_with_context(&url, &call_context).await };
        let response = race_routing_timeout(exchange, &mut request_tracker).await;

        // See `AbandonSignal`: a discarded attempt records no transport or transcoding time.
        let discarded = abandon_signal
            .as_ref()
            .is_some_and(AbandonSignal::is_marked);

        // Record time spent inside the transport layer (wire + hyper body collect), captured
        // as soon as the transport returns.
        if !discarded {
            client_metrics.record_transport_time(
                RequestType::SingleGet,
                route_start.elapsed().as_secs_f64() * 1000.0,
                &response,
            );
        }
        // **Java**: requestContext.requestSubmissionToResponseHandlingTime = LatencyUtils.getElapsedTimeFromNSToMS(nanoTsBeforeSendingRequest); (lines 287-288)
        let submission_to_handling_ms = start_time.elapsed().as_micros() as f64 / 1000.0;

        // **Java**: routeRequestFutureFinal.complete(SC_OK) or complete(SC_NOT_FOUND), or
        // completeExceptionally(throwable). The route's own status must reach the health monitor
        // and the per-instance load controller, which both key off it: a routing timeout has to
        // arrive as SC_GONE for the delayed pending-counter reset, and a 529 has to arrive as 529
        // for shedding to engage. A value that later fails to read leaves the route healthy.
        let (route_http_status, route_is_healthy) = match &response {
            Ok(_) => (SC_OK as u16, true),
            Err(e) => (
                route_http_status_from_error(e),
                matches!(e, VeniceError::KeyNotFound),
            ),
        };
        request_tracker.complete(route_http_status as i32);

        // **Java**: StatsAvroGenericStoreClient.recordPerRouteMetrics()
        let health_monitor = metadata.get_instance_health_monitor();
        client_metrics.record_route_request(|| RouteRequestOutcome {
            cluster_name,
            route_name: route_metric_name(&route),
            request_type: RequestType::SingleGet,
            http_status: route_http_status,
            is_healthy: route_is_healthy,
            latency_ms: route_start.elapsed().as_secs_f64() * 1000.0,
            pending_request_count: health_monitor.get_pending_request_counter(&route),
            rejection_ratio: health_monitor.get_rejection_ratio(&route),
        });

        // **Java**: clusterStats.recordBlockedInstanceCount / recordUnhealthyInstanceCount /
        // recordOverloadedInstanceCount, once per caller-visible request from
        // StatsAvroGenericStoreClient.recordPerRouteMetrics, which sits above the retry layer and
        // reads the original's request context. A read's original records them whichever attempt
        // answered the read, and its retry leaves them to it.
        if abandon_signal
            .as_ref()
            .is_none_or(|signal| signal.original().is_some())
        {
            metadata.get_cluster_metrics().record_instance_error_counts(
                health_monitor.get_blocked_instance_count(),
                health_monitor.get_unhealthy_instance_count(),
                health_monitor.get_overloaded_instance_count(),
            );
        }

        // **Rust-only**: Report the key transcoding time to the metadata extension.
        // transcode_time_ns is 0 without a key transcoder.
        if !discarded
            && transcode_time_ns > 0
            && let Some(extension) = metadata.extension()
        {
            extension.on_request_transcoded(
                RequestType::SingleGet,
                transcode_time_ns as f64 / 1_000_000.0,
            );
        }

        let outcome = SingleGetExchangeOutcome {
            response,
            metrics_guard,
            submission_to_handling_ms,
        };
        if let Err(SingleGetExchangeOutcome {
            response,
            mut metrics_guard,
            ..
        }) = outcome_tx.send(outcome)
        {
            // The caller dropped the read. Java's stats layer records a read when it completes,
            // whatever its caller did, so this records it: the transport's outcome, with a
            // returned value counted as read since no one is left to read it. An attempt of a read
            // with long-tail retry records nothing here (see `ReadRecorder`).
            let outcome = single_get_outcome(&response);
            let healthy = outcome.is_healthy;
            metrics_guard.complete(outcome);
            if abandon_signal.is_none() && healthy {
                client_metrics.record_request_timings(
                    RequestType::SingleGet,
                    &RequestTimings {
                        serialization_ms: serialization_time_ms,
                        submission_to_handling_ms,
                        ..RequestTimings::default()
                    },
                );
            }
        }
    }
}

impl Default for SelectedRoute {
    fn default() -> Self {
        Self(Arc::new((OnceLock::new(), Notify::new())))
    }
}

impl SelectedRoute {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn set(&self, route: Option<RoutingDecision>) {
        // First writer wins, matching the single routing decision an attempt makes. `notify_waiters`
        // only wakes tasks already waiting, so the `OnceLock` is what a later waiter reads.
        if self.0.0.set(route).is_ok() {
            self.0.1.notify_waiters();
        }
    }

    fn publish(&self, route: &str, helix_group_id: i32, current_version: i32, partition_id: i32) {
        self.set(Some(RoutingDecision {
            route: route.to_string(),
            helix_group_id,
            current_version,
            partition_id,
        }));
    }

    /// Record that this attempt will never select a replica, so a sibling waiting on it can
    /// proceed instead of blocking until its own timeout.
    pub(crate) fn resolve_without_route(&self) {
        self.set(None);
    }

    #[cfg(test)]
    pub(crate) fn publish_for_test(&self, route: &str) {
        self.publish(route, -1, -1, -1);
    }

    /// Publish a decision that read `current_version` and `partition_id`.
    #[cfg(test)]
    pub(crate) fn publish_decision_for_test(
        &self,
        route: &str,
        current_version: i32,
        partition_id: i32,
    ) {
        self.publish(route, -1, current_version, partition_id);
    }

    /// Wait until the sibling attempt has either selected a replica or determined it never will.
    ///
    /// Bounded by [`RouteSlotGuard`], which resolves the slot when the sibling ends. A sibling
    /// stuck in transport has already routed, so it resolves this before it hangs.
    pub(crate) async fn wait(&self) -> Option<RoutingDecision> {
        loop {
            // Construct the future before reading the slot. `notified()` captures the current
            // `notify_waiters` generation at construction, so a publish landing between this
            // read and the first poll still completes it.
            let notified = self.0.1.notified();
            if let Some(route) = self.0.0.get() {
                return route.clone();
            }
            notified.await;
        }
    }
}

/// Resolves an attempt's route slot when the attempt ends, whatever the reason.
///
/// Held across the whole attempt rather than placed on the routing path, so the paths that end
/// before a replica is chosen release the sibling too.
struct RouteSlotGuard<'a>(Option<&'a SelectedRoute>);

impl Drop for RouteSlotGuard<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.0 {
            slot.resolve_without_route();
        }
    }
}

/// What `RetriableAvroGenericStoreClient`'s long-tail-retry race supplies to one attempt.
#[derive(Default)]
pub(crate) struct SpeculativeAttempt<'a> {
    /// Marks this attempt as one side of the race, so it records none of the read's app-level
    /// metrics, which the read records once (see `ReadRecorder`), and is marked if the race
    /// discards it.
    pub(crate) abandon_signal: Option<&'a AbandonSignal>,

    /// Slot to publish this attempt's selected replica into.
    pub(crate) publish_route: Option<&'a SelectedRoute>,

    /// The sibling attempt's slot, whose replica this attempt must not select.
    pub(crate) exclude_route: Option<&'a SelectedRoute>,
}

impl AvroGenericStoreClient {
    /// Create a new AvroGenericStoreClient
    ///
    /// **Java constructor**: `DispatchingAvroGenericStoreClient(StoreMetadata metadata, ClientConfig config)`
    /// (DispatchingAvroGenericStoreClient.java lines 106-128)
    pub fn new(
        metadata: Arc<RequestBasedMetadata>,
        config: impl Into<ClientConfig>,
    ) -> VeniceResult<Self> {
        let config = config.into();
        let transport_client: Arc<dyn TransportClient> =
            Arc::clone(&config.http_client) as Arc<dyn TransportClient>;
        let client_metrics =
            Self::client_metrics_for(&config, &metadata, config.metrics_settings().meter());
        Ok(Self {
            metadata,
            config,
            transport_client,
            client_metrics,
        })
    }

    /// Create a new AvroGenericStoreClient with a custom transport client.
    ///
    /// This is intended for testing with mock transport clients.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn new_with_transport(
        metadata: Arc<RequestBasedMetadata>,
        config: impl Into<ClientConfig>,
        transport_client: Arc<dyn TransportClient>,
    ) -> Self {
        let config = config.into();
        let client_metrics =
            Self::client_metrics_for(&config, &metadata, config.metrics_settings().meter());
        Self {
            metadata,
            config,
            transport_client,
            client_metrics,
        }
    }

    /// Like [`new_with_transport`](Self::new_with_transport), but records into `meter` instead
    /// of the global one, so a test asserting on metrics stays isolated from the sibling tests
    /// sharing this process.
    #[cfg(test)]
    pub(crate) fn new_with_transport_and_meter(
        metadata: Arc<RequestBasedMetadata>,
        config: impl Into<ClientConfig>,
        transport_client: Arc<dyn TransportClient>,
        meter: opentelemetry::metrics::Meter,
    ) -> Self {
        let config = config.into();
        let client_metrics = Self::client_metrics_for(&config, &metadata, meter);
        Self {
            metadata,
            config,
            transport_client,
            client_metrics,
        }
    }

    /// The client's metrics under `config` for the store `metadata` serves, recording into `meter`.
    fn client_metrics_for(
        config: &ClientConfig,
        metadata: &RequestBasedMetadata,
        meter: opentelemetry::metrics::Meter,
    ) -> ClientMetrics {
        ClientMetrics::with_meter_and_names(
            config.store_name(),
            meter,
            config.metrics_settings().names(),
        )
        .with_route_metrics(!config.disable_route_metrics)
        .with_cluster_name(metadata.cluster_name_dimension())
    }

    /// The context of one read made with `ctx`, carrying the application's execution context
    /// when the configuration has a provider.
    ///
    /// Call it on the task that called the read, before the read moves to tasks of its own: the
    /// provider captures that task's context. A context that already carries one is kept.
    pub(crate) fn call_context(&self, ctx: &impl RequestExtension) -> CallContext {
        let call_context = CallContext::new(ctx);
        match &self.config.execution_context_provider {
            Some(provider) if !call_context.has_execution_context() => {
                call_context.with_execution_context(provider.capture())
            }
            _ => call_context,
        }
    }

    /// Get a reference to the store metadata.
    #[doc(hidden)]
    pub fn metadata(&self) -> &Arc<RequestBasedMetadata> {
        &self.metadata
    }

    /// Get a reference to the client-level metrics.
    pub(crate) fn client_metrics(&self) -> &ClientMetrics {
        &self.client_metrics
    }

    /// Get a single value by key
    ///
    /// **Java method**: `protected CompletableFuture<V> get(GetRequestContext<K> requestContext, K key)`
    /// (DispatchingAvroGenericStoreClient.java lines 180-279)
    ///
    /// This method:
    /// 1. Verifies metadata is initialized
    /// 2. Routes the request to determine partition and replica
    /// 3. Composes the URI for the storage request
    /// 4. Makes an HTTP GET request via transport client
    /// 5. Decompresses and deserializes the response
    /// 6. Returns the deserialized value or error
    ///
    /// # Arguments
    /// * `key` - The key to retrieve (serialized via the store's key schema)
    ///
    /// # Returns
    /// The value bytes if found, or None if not found
    ///
    /// # Errors
    /// Returns error if:
    /// - Metadata is not ready
    /// - No route available for the key
    /// - Transport/network error
    /// - Decompression/deserialization error
    pub async fn get<K: VeniceKeyBound>(
        &self,
        key: &K,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<Option<EntityResponse>> {
        self.get_speculative(
            key,
            &self.call_context(ctx),
            SpeculativeAttempt::default(),
            &*raw_entity(),
        )
        .await
    }

    /// [`get`](Self::get), with the value read by `read` inside the request (see [`ValueRead`](super::types::ValueRead)).
    pub(crate) async fn get_read<K: VeniceKeyBound, T>(
        &self,
        key: &K,
        call_context: &CallContext,
        read: &(dyn Fn(EntityResponse) -> VeniceResult<T> + Send + Sync),
    ) -> VeniceResult<Option<T>> {
        self.get_speculative(key, call_context, SpeculativeAttempt::default(), read)
            .await
    }

    /// Same as [`get`](Self::get), but for one side of `RetriableAvroGenericStoreClient`'s
    /// long-tail-retry race.
    ///
    /// See [`SpeculativeAttempt`] for what the race supplies.
    pub(crate) async fn get_speculative<K: VeniceKeyBound, T>(
        &self,
        key: &K,
        call_context: &CallContext,
        attempt: SpeculativeAttempt<'_>,
        read: &(dyn Fn(EntityResponse) -> VeniceResult<T> + Send + Sync),
    ) -> VeniceResult<Option<T>> {
        // A sibling may be waiting on this attempt's routing decision, so every exit path has to
        // release it. Metadata not being ready and key serialization failure both end the attempt
        // before a replica is chosen, publishing nothing, and the sibling would otherwise wait out
        // its own timeout for a decision that will never come.
        let _route_slot_guard = RouteSlotGuard(attempt.publish_route);
        let abandon_signal = attempt.abandon_signal;
        // Start application-level metrics guard.
        // Java: StatsAvroGenericStoreClient.get() captures startTimeInNS before delegating.
        let mut metrics_guard =
            self.client_metrics
                .start_request(RequestType::SingleGet, 1, abandon_signal);

        // 1. Verify metadata initialized
        // **Java**: verifyMetadataInitialized(); (line 223)
        unrecorded_on_error(&mut metrics_guard, self.verify_metadata_initialized())?;

        // 2. Create request context and serialize the key upfront
        // **Java**: requestContext.key = key; (line 224)
        let serialization_start = Instant::now();
        let key_serializer = unrecorded_on_error(
            &mut metrics_guard,
            self.metadata.build_key_serializer().await,
        )?;
        let transcode_start = matches!(key_serializer, crate::client::KeySerializer::Transcoder(_))
            .then(Instant::now);
        let serialized = unrecorded_on_error(
            &mut metrics_guard,
            key.serialize_for_routing(&key_serializer),
        )?;
        let transcode_time_ns = transcode_start
            .map(|s| s.elapsed().as_nanos() as i64)
            .unwrap_or(0);
        let serialization_time_ms = serialization_start.elapsed().as_secs_f64() * 1000.0;
        // A read's original attempt leaves its timings for the read's recorder as it measures
        // them, as Java's original writes them into the request context its stats layer reads.
        let original = abandon_signal.and_then(AbandonSignal::original);
        if let Some(original) = original {
            original.set_serialization_ms(serialization_time_ms);
        }
        let mut request_context: GetRequestContext<K> = GetRequestContext::new();
        request_context.set_key(key.clone());
        request_context.set_serialized_key(serialized);
        // Seed the route map with the replica this attempt must avoid; `route_request` treats the
        // map's keys as `excluded_instances`, so this attempt selects a different replica.
        //
        // This waits for the sibling's routing decision rather than sampling it. The sibling
        // routes inside a spawned task, so sampling could find the slot empty and leave this
        // attempt free to re-select the very replica it exists to escape. Java has no such
        // window: it routes the original synchronously before scheduling the retry.
        if let Some(slot) = attempt.exclude_route
            && let Some(decision) = slot.wait().await
        {
            request_context
                .base_mut()
                .get_route_request_map_mut()
                .insert(decision.route, Box::pin(std::future::ready(0)));
            // Carried alongside the exclusion so `get_helix_group_id` steps to a different group,
            // as it does in Java where the retry context copies `helixGroupId`. Excluding only the
            // host would leave the retry free to pick another replica in the same group.
            request_context
                .base_mut()
                .set_helix_group_id(decision.helix_group_id);
            // **Java**: `GetRequestContext.createRetryRequestContext` copies `currentVersion` and
            // `partitionId`, so a retry reads what its original read even across a version swap.
            // `route_request` keeps a version and partition already set (`-1` means unset).
            request_context
                .base_mut()
                .set_current_version(decision.current_version);
            request_context.set_partition_id(decision.partition_id);
        }

        // Track start time for latency measurement
        // **Java**: long nanoTsBeforeSendingRequest = System.nanoTime(); (line 228)
        let start_time = Instant::now();

        // 3. Route the request: sets current_version, request_id, helix_group_id,
        // partition_id, and route on the context via the configured routing strategy.
        // **Java**: metadata.routeRequest(requestContext, keySerializer); (line 230)
        unrecorded_on_error(
            &mut metrics_guard,
            self.metadata.route_request(&mut request_context).await,
        )?;

        // **Java**: if (requestContext.hasNonAvailablePartition()) { ... } (line 244)
        if request_context.base().has_non_available_partition() {
            if attempt.exclude_route.is_some() {
                // A retry that excluded the only usable replica never reaches a server, so it is
                // not a request the store failed to serve. Java's stats layer sits above the
                // retry layer and only ever observes the original request context
                // (`StatsAvroGenericStoreClient.recordRequestMetrics` reads
                // `requestContext.noAvailableReplica`), so it records nothing here for either
                // retry type. Keying off the exclusion rather than the abandon signal matches
                // that: both the long-tail retry and the error retry carry one.
                metrics_guard.abandon();
                return Err(VeniceError::ClientException(format!(
                    "No available route for store: {}, version: {}, partition: {}",
                    self.metadata.get_store_name(),
                    request_context.base().get_current_version(),
                    request_context.get_partition_id(),
                )));
            }
            // **Java**: clientStats.recordNoAvailableReplicaRequest();
            // Note: metrics_guard will also fire on Drop (unhealthy 500 CallCount).
            // This is intentional — Java records both RejectionCount and CallCount.
            self.client_metrics.record_request_rejection(
                RequestType::SingleGet,
                RejectionReason::NoReplicasAvailable,
            );
            return Err(VeniceError::ClientException(format!(
                "No available route for store: {}, version: {}, partition: {}",
                self.metadata.get_store_name(),
                request_context.base().get_current_version(),
                request_context.get_partition_id(),
            )));
        }

        let current_version = request_context.base().get_current_version();
        let route = request_context.get_route().to_string();
        if let Some(slot) = attempt.publish_route {
            slot.publish(
                &route,
                request_context.base().get_helix_group_id(),
                current_version,
                request_context.get_partition_id(),
            );
        }

        // 4. Compose URI for single get (also caches it on the context)
        // **Java**: String url = requestContext.route + composeURIForSingleGet(requestContext); (line 218)
        let uri = self.compose_uri_for_single_get(&mut request_context)?;
        let url = format!("{}{}", route, uri);

        // Record request sent timestamp right before transport call
        // **Java**: requestContext.requestSentTimestampNS = System.nanoTime(); (line 272)
        // Java's `System.nanoTime()` is monotonic, so this is nanoseconds elapsed from the
        // request's own origin rather than a wall-clock epoch: the batch path stores the same
        // thing in this field, and a clock adjustment must not skew a value derived from it.
        request_context
            .base_mut()
            .set_request_sent_timestamp_ns(start_time.elapsed().as_nanos() as i64);

        // 5. Make transport request with tracking health
        // **Java**: routeRequestFuture = metadata.trackHealthBasedOnRequestToInstance(route, version, partitionId, transportFuture);
        let request_tracker = self
            .metadata
            .track_health_based_on_request_to_instance(&route);
        // Mark this route as in-use so speculative retry queries pick a different replica.
        // When a retry calls metadata.route_request(), it collects route_request_map keys
        // as excluded_instances and passes them to `RequestBasedMetadata::get_replica`,
        // ensuring the same server instance is not selected twice for the same key.
        // **Java**: requestContext.routeRequestMap.put(route, routeRequestFuture); (line 283)
        request_context
            .base_mut()
            .get_route_request_map_mut()
            .insert(route.clone(), Box::pin(std::future::ready(0)));

        // 6. Send the request. The exchange runs in its own task, as each multi-key route does, so
        // a caller that drops this read neither cancels the request nor completes its tracker
        // early. Java's caller cannot cancel the R2 request either: it keeps running, keeps its
        // replica's pending slot, and lets the routing timeout mark a hung replica suspicious
        // (InstanceHealthMonitor.java:214-238). The task records what follows from the transport's
        // result alone, and records the caller-facing outcome itself if the caller has gone.
        let (outcome_tx, outcome_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(
            SingleGetExchange {
                transport: Arc::clone(&self.transport_client),
                url,
                route: route.clone(),
                call_context: call_context.clone(),
                request_tracker,
                metrics_guard,
                abandon_signal: abandon_signal.cloned(),
                client_metrics: self.client_metrics.clone(),
                metadata: Arc::clone(&self.metadata),
                cluster_name: request_context
                    .base()
                    .get_server_cluster_name()
                    .unwrap_or("")
                    .to_string(),
                start_time,
                serialization_time_ms,
                transcode_time_ns,
            }
            .run(outcome_tx),
        );
        let Ok(SingleGetExchangeOutcome {
            response,
            mut metrics_guard,
            submission_to_handling_ms,
        }) = outcome_rx.await
        else {
            // Only a panic ends the exchange without an outcome; its guard recorded the request.
            return Err(VeniceError::ClientException(format!(
                "The single get sent to route {route} ended without a response"
            )));
        };

        // **Java**: requestContext.requestSubmissionToResponseHandlingTime = LatencyUtils.getElapsedTimeFromNSToMS(nanoTsBeforeSendingRequest); (lines 287-288)
        request_context
            .base_mut()
            .set_request_submission_to_response_handling_time(submission_to_handling_ms);
        if let Some(original) = original {
            original.set_submission_to_handling_ms(submission_to_handling_ms);
        }

        // 7. Handle response
        // **Java**: transportFuture.whenCompleteAsync((response, throwable) -> { ... (line 286)
        let transport_outcome = single_get_outcome(&response);
        let result = match response {
            // Key not found (HTTP 404): server has no value for this key
            // **Java**: else if (response == null) { routeRequestFutureFinal.complete(SC_NOT_FOUND); valueFuture.complete(null); } (lines 292-294)
            Err(VeniceError::KeyNotFound) => {
                metrics_guard.complete(transport_outcome);
                Ok(None)
            }
            // A routing timeout (**Java**: `transportFuture.completeExceptionally(new
            // VeniceClientHttpException("Request timed out", SC_GONE))`) and a 429 (**Java**:
            // `VeniceClientRateExceededException`) reach the caller as they are, so the retry
            // layer can tell them apart without string matching.
            Err(e @ (VeniceError::RoutingTimeout | VeniceError::RateExceeded)) => {
                metrics_guard.complete(transport_outcome);
                Err(e)
            }
            Err(e) => {
                metrics_guard.complete(transport_outcome);
                // **Java**: LOGGER.error("Received exception while sending request to route: {}", requestContext.route, e); (line 342)
                error!(
                    "Received exception while sending request to route {}: {}",
                    route, e
                );
                // **Java**: if (throwable != null) { valueFuture.completeExceptionally(throwable); } (lines 289-291)
                // Java hands the caller its `VeniceClientHttpException` with the status intact, so
                // a server status is propagated rather than flattened into a transport error. A
                // transport timeout stays a `Timeout`, as it does on a multi-key route.
                Err(match e {
                    e @ (VeniceError::HttpStatus { .. } | VeniceError::Timeout) => e,
                    e => VeniceError::TransportError(anyhow::anyhow!(
                        "Transport error for route {}: {}",
                        route,
                        e
                    )),
                })
            }
            Ok(response) => {
                // 8. Decompress the value, then read it. Java completes the route with SC_OK
                // first and, when either step throws, fails only the value future (lines
                // 297-330), so the route stays healthy while this attempt fails. A retry layer
                // above then makes an error retry instead of returning an unreadable value.
                // **Java**: ByteBuffer data = decompressRecord(...) (lines 301-305)
                let decompression_start = Instant::now();
                let read_result = match self.decompress_record(
                    response.compression_strategy,
                    &response.body,
                    current_version,
                ) {
                    Ok(decompressed_data) => {
                        // **Java**: requestContext.decompressionTime = LatencyUtils.getElapsedTimeFromNSToMS(nanoTsBeforeDecompression); (line 306)
                        let decompression_ms = decompression_start.elapsed().as_secs_f64() * 1000.0;
                        request_context
                            .base_mut()
                            .set_decompression_time(decompression_ms);
                        if let Some(original) = original {
                            original.set_decompression_ms(decompression_ms);
                        }
                        // **Java**: V value = tryToDeserialize(deserializer, data, response.getSchemaId(), key);
                        // under the captured execution context (ExecutionContextUtils.wrap), timed
                        // into requestContext.responseDeserializationTime.
                        let deserialization_start = Instant::now();
                        let read_result = call_context.run(|| {
                            read(EntityResponse {
                                avro_key: request_context.get_serialized_key().to_vec(),
                                venice_avro_schema_id: response.schema_id,
                                avro_value: decompressed_data,
                            })
                        });
                        // **Java**: `responseDeserializationTime` is set only once the value is
                        // read, so a value that does not read leaves it unset (lines 309-311).
                        if read_result.is_ok() {
                            let deserialization_ms =
                                deserialization_start.elapsed().as_secs_f64() * 1000.0;
                            request_context
                                .base_mut()
                                .set_response_deserialization_time(deserialization_ms);
                            if let Some(original) = original {
                                original.set_deserialization_ms(deserialization_ms);
                            }
                        }
                        read_result
                    }
                    Err(e) => Err(e),
                };

                match read_result {
                    Ok(value) => {
                        // **Java**: requestContext.successRequestKeyCount.incrementAndGet(); (line 325)
                        request_context.base().increment_success_key_count();
                        // Java: healthy request with keyCount>=1 → HTTP 200
                        metrics_guard.complete(transport_outcome);
                        // **Java**: valueFuture.complete(value); (line 326)
                        Ok(Some(value))
                    }
                    Err(e) => {
                        // **Java**: valueFuture.completeExceptionally(e); (line 330). The caller
                        // sees an unhealthy request with Java's app-level fallback status.
                        metrics_guard.complete(RequestOutcome {
                            is_healthy: false,
                            http_status: app_http_status_from_error(&e),
                            request_key_count: 1,
                            response_key_count: 0,
                        });
                        error!(
                            "Failed to read the value returned by route {}: {}",
                            route, e
                        );
                        Err(e)
                    }
                }
            }
        };

        // **Java**: StatsAvroGenericStoreClient.recordRequestMetrics records these four in its
        // healthy branch only, each only when positive. A failed request, a routing timeout
        // included, records none of them. A read with long-tail retry records them once, from its
        // original (see `ReadRecorder`).
        if abandon_signal.is_none() && result.is_ok() {
            self.client_metrics.record_request_timings(
                RequestType::SingleGet,
                &RequestTimings {
                    serialization_ms: serialization_time_ms,
                    submission_to_handling_ms: request_context
                        .base()
                        .get_request_submission_to_response_handling_time(),
                    decompression_ms: request_context.base().get_decompression_time(),
                    deserialization_ms: request_context.base().get_response_deserialization_time(),
                },
            );
        }

        result
    }

    /// Batch get: scatter-gather multi-key request returning all results at once.
    ///
    /// Keys are provided as typed `K` and serialized internally (like `get(&K)`).
    /// Keys not found in the store are absent from the returned map.
    /// Partial success is NOT allowed — if any route fails, the entire request
    /// fails (matching Java's `batchGet` which passes `isPartialSuccessAllowed=false`).
    ///
    /// **Java method**: `InternalAvroStoreClient.batchGet(Set<K> keys)`
    /// (`InternalAvroStoreClient.java` lines 43-45)
    pub async fn batch_get<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, EntityResponse>> {
        self.batch_get_read(keys, &self.call_context(ctx), raw_entity())
            .await
    }

    /// [`batch_get`](Self::batch_get), with each value read by `read` inside its route (see
    /// [`ValueRead`]). A value that does not read fails its route.
    pub(crate) async fn batch_get_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        call_context: &CallContext,
        read: ValueRead<EntityResponse, T>,
    ) -> VeniceResult<HashMap<K, T>> {
        // Java: new BatchGetRequestContext<>(keys.size(), false) (line 45)
        let ctx = BatchGetRequestContext::<K>::new(keys.len(), false);
        let (mut rx, task, _) = self
            .stream_batch_get_internal(
                keys,
                ctx,
                RequestType::MultiGetStreaming,
                call_context,
                None,
                read,
            )
            .await?;

        let mut results = HashMap::new();
        let mut loop_error: Option<VeniceError> = None;

        while let Some(item) = rx.recv().await {
            match item {
                Ok((key, maybe_response)) => {
                    if let Some(response) = maybe_response {
                        results.insert(key, response);
                    }
                }
                Err(e) => {
                    loop_error = Some(e);
                    break;
                }
            }
        }

        // Surface orchestrator panics that may have occurred after the channel closed.
        Self::surface_orchestrator_panic(task.await, "batch_get")?;

        if let Some(e) = loop_error {
            Err(e)
        } else {
            Ok(results)
        }
    }

    /// Streaming batch get: scatter-gather multi-key request that returns a
    /// channel receiver, yielding `(K, Option<EntityResponse>)` results as
    /// they arrive from each route.
    ///
    /// Records are sent through the channel as soon as each route's response
    /// is deserialized — the caller can start processing before all routes
    /// have completed. The channel closes when every route has finished.
    /// Partial success IS allowed (`isPartialSuccessAllowed=true`).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut handle = client.stream_batch_get_with_receiver(keys, &NoContext).await?;
    /// while let Some(result) = handle.rx.recv().await {
    ///     match result? {
    ///         (key, Some(response)) => {
    ///             // Process found record as soon as it arrives
    ///             println!("key {:?} => venice_avro_schema_id={}, avro_value_len={}", key, response.venice_avro_schema_id, response.avro_value.len());
    ///         }
    ///         (key, None) => {
    ///             // Key not found in the store
    ///             println!("key {:?} not found", key);
    ///         }
    ///     }
    /// }
    /// // Channel closed — all routes have completed.
    /// ```
    ///
    /// **Java method**: `InternalAvroStoreClient.streamingBatchGet(Set<K> keys, StreamingCallback)`
    /// (`InternalAvroStoreClient.java` lines 64-65)
    pub async fn stream_batch_get_with_receiver<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, EntityResponse>> {
        self.stream_batch_get_with_receiver_read(keys, &self.call_context(ctx), raw_entity())
            .await
    }

    /// [`stream_batch_get_with_receiver`](Self::stream_batch_get_with_receiver), with each value
    /// read by `read` inside its route (see [`ValueRead`]). A value that does not read fails its
    /// route.
    pub(crate) async fn stream_batch_get_with_receiver_read<
        K: VeniceKeyBound,
        T: Send + 'static,
    >(
        &self,
        keys: HashSet<K>,
        call_context: &CallContext,
        read: ValueRead<EntityResponse, T>,
    ) -> VeniceResult<StreamingHandle<K, T>> {
        // Java: new BatchGetRequestContext<>(keys.size(), true) (line 65)
        let ctx = BatchGetRequestContext::<K>::new(keys.len(), true);
        let (rx, task, _) = self
            .stream_batch_get_internal(
                keys,
                ctx,
                RequestType::MultiGetStreaming,
                call_context,
                None,
                read,
            )
            .await?;
        Ok(StreamingHandle::new(rx, task))
    }

    /// Streaming batch get that collects all results into a `VeniceResponseMap`.
    ///
    /// Contains found values, non-existing keys, and whether all keys received
    /// a response. Partial success IS allowed (`isPartialSuccessAllowed=true`).
    ///
    /// **Java method**: `InternalAvroStoreClient.streamingBatchGet(Set<K> keys)`
    /// (`InternalAvroStoreClient.java` lines 69-101)
    pub async fn stream_batch_get<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<VeniceResponseMap<K>> {
        let call_context = self.call_context(ctx);
        // Java: new BatchGetRequestContext<>(keys.size(), true) (line 70)
        let key_count = keys.len();
        let ctx = BatchGetRequestContext::<K>::new(key_count, true);
        let (mut rx, task, _) = self
            .stream_batch_get_internal(
                keys,
                ctx,
                RequestType::MultiGetStreaming,
                &call_context,
                None,
                raw_entity(),
            )
            .await?;

        // Java: VeniceConcurrentHashMap<K, V> valueMap (line 79)
        // Java: Queue<K> nonExistingKeys (line 78)
        let mut value_map = HashMap::new();
        let mut non_existing_keys = Vec::new();

        let mut loop_error: Option<VeniceError> = None;

        while let Some(item) = rx.recv().await {
            match item {
                // A route the servers reject for read quota leaves its keys out, as any failed
                // route does here: Java completes a request that allows partial success normally
                // (`DispatchingAvroGenericStoreClient.java` lines 629-650), with
                // `isFullResponse` false (`InternalAvroStoreClient.java` lines 99-100).
                Err(VeniceError::RateExceeded) => {}
                Err(e) => {
                    loop_error = Some(e);
                    break;
                }
                Ok((key, maybe_response)) => {
                    // Java: if (value == null) { nonExistingKeys.add(key); }
                    //       else { valueMap.put(key, value); }
                    // (InternalAvroStoreClient.java lines 87-90)
                    match maybe_response {
                        Some(response) => {
                            value_map.insert(key, response);
                        }
                        None => {
                            non_existing_keys.push(key);
                        }
                    }
                }
            }
        }

        // Surface orchestrator panics that may have occurred after the channel closed.
        Self::surface_orchestrator_panic(task.await, "stream_batch_get")?;

        let is_full_response = (value_map.len() + non_existing_keys.len()) == key_count;

        if let Some(e) = loop_error {
            Err(e)
        } else {
            Ok(VeniceResponseMap {
                value_map,
                non_existing_keys,
                is_full_response,
            })
        }
    }

    /// Internal scatter-gather compute request.
    ///
    /// Dispatches a pre-serialized `ComputeRequestV3` across all routes that own
    /// the given keys and collects the raw Avro result bytes per key.
    ///
    /// Uses the shared `multi_key_streaming_request` method (like Java's
    /// `multiKeyStreamingRequest`) with compute-specific URI, headers, serializer,
    /// and response handler.
    ///
    /// **Java method**: `DispatchingAvroGenericStoreClient.compute()`
    /// (`DispatchingAvroGenericStoreClient.java`)
    ///
    /// # Returns
    ///
    /// `HashMap<K, Vec<u8>>` — raw Avro-encoded compute result bytes per key found in the store.
    /// The caller must deserialize these bytes using the `resultSchemaStr` from
    /// the `ComputeRequestV3` they passed in as `compute_request_bytes`.
    ///
    /// `body_transcode_time_ns` is the time the caller spent transcoding the
    /// request body into `compute_request_bytes` (0 if none); it is added to the
    /// key transcoding time reported through
    /// [`MetadataExtension::on_request_transcoded`](crate::meta::MetadataExtension::on_request_transcoded).
    #[doc(hidden)]
    pub async fn compute<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, Vec<u8>>> {
        self.compute_read(
            keys,
            compute_request_bytes,
            value_schema_id,
            body_transcode_time_ns,
            &self.call_context(ctx),
            raw_bytes(),
        )
        .await
    }

    /// [`compute`](Self::compute), with each result read by `read` inside its route (see
    /// [`ValueRead`]). A result that does not read fails its route.
    pub(crate) async fn compute_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        call_context: &CallContext,
        read: ValueRead<Vec<u8>, T>,
    ) -> VeniceResult<HashMap<K, T>> {
        // An empty key set takes the same path, as in Java: `compute` verifies metadata and
        // `multiKeyStreamingRequest` completes with no route, which the stats layer records.
        let mut ctx = ComputeRequestContext::<K>::new(keys.len(), false);
        if body_transcode_time_ns > 0 {
            ctx.inner_mut()
                .base_mut()
                .add_transcode_time_ns(body_transcode_time_ns);
        }
        let (rx, task, _retry_ctx) = self
            .compute_internal(
                keys,
                ctx,
                compute_request_bytes,
                value_schema_id,
                call_context,
                None,
                read,
            )
            .await?;
        let drain_result = Self::drain_compute_receiver(rx).await;
        // Surface orchestrator panics that may have occurred after the channel closed.
        Self::surface_orchestrator_panic(task.await, "compute")?;
        drain_result
    }

    /// Streaming counterpart of [`compute`](Self::compute): each route's results arrive on the
    /// receiver as the route completes, a key the store does not have arrives with `None`, and
    /// partial success is allowed, so a failed route's keys are simply left out.
    ///
    /// **Java method**: `InternalAvroStoreClient.compute(...)` with a request that was
    /// originally streaming (`ComputeRequestContext(keys.size(), true)`).
    #[doc(hidden)]
    pub async fn stream_compute_with_receiver<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, Vec<u8>>> {
        self.stream_compute_with_receiver_read(
            keys,
            compute_request_bytes,
            value_schema_id,
            body_transcode_time_ns,
            &self.call_context(ctx),
            raw_bytes(),
        )
        .await
    }

    /// [`stream_compute_with_receiver`](Self::stream_compute_with_receiver), with each result
    /// read by `read` inside its route (see [`ValueRead`]). A result that does not read fails its
    /// route.
    pub(crate) async fn stream_compute_with_receiver_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        call_context: &CallContext,
        read: ValueRead<Vec<u8>, T>,
    ) -> VeniceResult<StreamingHandle<K, T>> {
        // An empty key set takes the same path, as in `compute_read`.
        let mut ctx = ComputeRequestContext::<K>::new(keys.len(), true);
        if body_transcode_time_ns > 0 {
            ctx.inner_mut()
                .base_mut()
                .add_transcode_time_ns(body_transcode_time_ns);
        }
        let (rx, task, _) = self
            .compute_internal(
                keys,
                ctx,
                compute_request_bytes,
                value_schema_id,
                call_context,
                None,
                read,
            )
            .await?;
        Ok(StreamingHandle::new(rx, task))
    }

    /// Internal compute that returns the retry context alongside results.
    ///
    /// Used by the retry layer to get a retry context with `routes_for_partition`
    /// for replica exclusion.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn compute_internal<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        request_context: ComputeRequestContext<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        call_context: &CallContext,
        abandon_signal: Option<&AbandonSignal>,
        read: ValueRead<Vec<u8>, T>,
    ) -> VeniceResult<(
        mpsc::Receiver<VeniceResult<(K, Option<T>)>>,
        tokio::task::JoinHandle<()>,
        Option<ComputeRequestContext<K>>,
    )> {
        // Verify metadata before schema lookups — schemas depend on metadata being ready.
        // Java: verifyMetadataInitialized(); (called before schema access)
        unrecorded_original_on_error(abandon_signal, self.verify_metadata_initialized())?;

        let key_count = keys.len();

        // Compute headers (Java: RequestHeadersProvider.getStreamingComputeHeaderMap)
        let mut request_headers = HashMap::new();
        request_headers.insert(
            HEADER_API_VERSION.to_string(),
            API_VERSION_COMPUTE.to_string(),
        );
        request_headers.insert(HEADER_KEY_COUNT.to_string(), key_count.to_string());
        request_headers.insert(
            HEADER_COMPUTE_VALUE_SCHEMA_ID.to_string(),
            value_schema_id.to_string(),
        );
        request_headers.insert(HEADER_STREAMING.to_string(), "1".to_string());

        // The compute protocol schemas are embedded copies of the Venice
        // protocol definitions, parsed once per process. Each closure below
        // holds its own `Arc` so it owns its captured state.
        let compute_schemas =
            unrecorded_original_on_error(abandon_signal, compute_protocol_schemas())?;
        let request_schemas = Arc::clone(&compute_schemas);
        let response_schemas = compute_schemas;

        // Request serializer: compute_request_bytes prefix + per-key records
        let request_serializer = move |route_keys: &[KeyInfo<K>]| -> VeniceResult<Vec<u8>> {
            serialize_compute_request(
                &request_schemas.router_key,
                &compute_request_bytes,
                route_keys,
            )
        };

        // Response handler: validates protocol, deserializes compute records
        let route_response_handler = move |route_keys: &[KeyInfo<K>],
                                           response: &TransportClientResponse,
                                           store_name: &str,
                                           _current_version: i32|
              -> RouteResponseResult<K, Option<T>> {
            // Java enforces CompressionStrategy::NO_OP for compute responses.
            if response.compression_strategy != CompressionStrategy::NoOp {
                return RouteResponseResult::RouteError(VeniceError::ClientException(format!(
                    "Unexpected compression {:?} in compute response for store {}",
                    response.compression_strategy, store_name
                )));
            }

            // Java: ComputeRecordStreamDecoder.getEnvelopeDeserializer()
            // validates response schema ID matches MULTI_GET_RESPONSE_V1
            // protocol version (1) before decoding the envelope.
            const EXPECTED_RESPONSE_PROTOCOL_VERSION: i32 = 1;
            if response.schema_id != EXPECTED_RESPONSE_PROTOCOL_VERSION {
                return RouteResponseResult::RouteError(VeniceError::ClientException(format!(
                    "Compute response schema ID {} is not expected, should be {} for store {}",
                    response.schema_id, EXPECTED_RESPONSE_PROTOCOL_VERSION, store_name
                )));
            }

            let records = match deserialize_compute_response(
                &response_schemas.response_record,
                &response.body,
            ) {
                Ok(r) => r,
                Err(e) => {
                    return RouteResponseResult::RouteError(VeniceError::DeserializationError(
                        format!(
                            "Failed to deserialize compute response for store {}: {}",
                            store_name, e
                        ),
                    ));
                }
            };

            let mut items = Vec::new();
            let mut footer_error: Option<(i32, String)> = None;
            let mut received_keys = std::collections::HashSet::new();
            let mut success_key_count = 0u32;

            for record in records {
                let key_index = record.key_index;

                if key_index == crate::schema::KEY_ID_FOR_STREAMING_FOOTER {
                    match crate::schema::deserialize_streaming_footer(
                        &response_schemas.streaming_footer,
                        &record.value,
                    ) {
                        Ok((status, detail)) => {
                            footer_error = Some((status, detail));
                        }
                        Err(e) => {
                            footer_error = Some((500, format!("Unparseable footer: {}", e)));
                        }
                    }
                    break;
                }

                let abs_idx = key_index.unsigned_abs() as usize;
                if abs_idx >= route_keys.len() {
                    return RouteResponseResult::RouteError(VeniceError::ClientException(format!(
                        "Invalid keyIndex {} in compute response for store {} (expected [0, {}))",
                        key_index,
                        store_name,
                        route_keys.len()
                    )));
                }

                if !received_keys.insert(abs_idx) {
                    continue;
                }

                // Empty-value / negative-keyIndex handling mirrors
                // `AbstractRecordStreamDecoder.onDataReceived` in
                // venice-thin-client: a negative keyIndex is the "key does
                // not exist" sentinel; keyIndex=0 with an empty value is
                // the same signal for index 0 (since 0 < 0 is false, the
                // server can't negate it); any other keyIndex arriving
                // with an empty value is a protocol violation that Java
                // raises as `VeniceClientException("Expected to receive
                // non-null value for key: ...")`. A key that does not exist
                // is answered with `None`, as Java's decoder hands the
                // callback a null, so the retry layer counts it as settled.
                let key = route_keys[abs_idx].get_key().clone();
                if key_index < 0 {
                    items.push((key, None));
                    continue;
                }

                if record.value.is_empty() {
                    if key_index != 0 {
                        return RouteResponseResult::RouteError(VeniceError::ClientException(
                            format!(
                                "Empty value for non-zero keyIndex {} in compute response for store {}",
                                key_index, store_name
                            ),
                        ));
                    }
                    items.push((key, None));
                    continue;
                }

                // Read the result here, inside the route, as Java's compute decoder deserializes
                // each record: a result that does not read fails the route, leaving its keys
                // for the retry layer.
                match read(record.value) {
                    Ok(value) => {
                        success_key_count += 1;
                        items.push((key, Some(value)));
                    }
                    Err(error) => {
                        return RouteResponseResult::RouteErrorAfterRecords {
                            items,
                            success_key_count,
                            error,
                        };
                    }
                }
            }

            if let Some((status, detail)) = footer_error {
                return RouteResponseResult::FooterError {
                    status,
                    detail,
                    items,
                };
            }
            // A route that completes without naming a key does not have it. The fast client
            // decodes compute responses as non-streaming ones, for which Java's
            // `AbstractRecordStreamDecoder.onCompletion` reports every key the response left out
            // as not found.
            for (index, key_info) in route_keys.iter().enumerate() {
                if !received_keys.contains(&index) {
                    items.push((key_info.get_key().clone(), None));
                }
            }
            RouteResponseResult::Ok {
                items,
                success_key_count,
            }
        };

        let (rx, task, retry_ctx) = self
            .multi_key_streaming_request(
                keys,
                request_context.into_inner(),
                RequestType::ComputeStreaming,
                TYPE_COMPUTE,
                request_headers,
                request_serializer,
                route_response_handler,
                call_context,
                abandon_signal,
            )
            .await?;

        Ok((rx, task, retry_ctx.map(ComputeRequestContext::from_inner)))
    }

    /// Convert a `JoinHandle<()>` await result into a `VeniceResult`, surfacing
    /// panics or aborts in the spawned orchestrator task as
    /// `VeniceError::ClientException`. Centralised so that batch_get,
    /// stream_batch_get, compute, and the retry-wrapper paths share one
    /// panic-detection code path — covered by a single unit test rather than
    /// each call site needing to exercise a panicking orchestrator.
    pub(crate) fn surface_orchestrator_panic(
        task_result: Result<(), tokio::task::JoinError>,
        operation: &str,
    ) -> VeniceResult<()> {
        if let Err(e) = task_result {
            return Err(VeniceError::ClientException(format!(
                "{operation} orchestrator task died: {e}"
            )));
        }
        Ok(())
    }

    /// Drain a compute receiver into a HashMap of the keys found, propagating the first error.
    pub(crate) async fn drain_compute_receiver<K: VeniceKeyBound, V>(
        rx: mpsc::Receiver<VeniceResult<(K, Option<V>)>>,
    ) -> VeniceResult<HashMap<K, V>> {
        match Self::drain_compute_receiver_partial(rx).await {
            (_, _, Some(e)) => Err(e),
            (results, _, None) => Ok(results),
        }
    }

    /// Drain a compute stream, keeping whatever it answered alongside the first error: the
    /// values found and the keys the store does not have.
    ///
    /// The retry layer needs both: a key the retry answered is settled, and Java's
    /// `getComputeDecoderForRoute.onRecordReceived` hands it straight to the caller's callback,
    /// so a route failing later in the fan-out cannot take it back. Callers that can only return
    /// a complete map use [`drain_compute_receiver`](Self::drain_compute_receiver) instead.
    pub(crate) async fn drain_compute_receiver_partial<K: VeniceKeyBound, V>(
        mut rx: mpsc::Receiver<VeniceResult<(K, Option<V>)>>,
    ) -> (HashMap<K, V>, HashSet<K>, Option<VeniceError>) {
        let mut results = HashMap::new();
        let mut non_existing = HashSet::new();
        let mut first_error: Option<VeniceError> = None;
        while let Some(item) = rx.recv().await {
            match item {
                Ok((key, Some(value))) => {
                    results.insert(key, value);
                }
                Ok((key, None)) => {
                    non_existing.insert(key);
                }
                Err(e) => {
                    first_error.get_or_insert(e);
                }
            }
        }
        (results, non_existing, first_error)
    }

    /// Internal implementation shared by `batch_get` and `stream_batch_get`.
    ///
    /// Sets keys on the context and delegates to `multi_key_streaming_request`
    /// with batch-get-specific headers, serializer, and response handler.
    ///
    /// # Java mapping
    ///
    /// | Rust                        | Java method / lines                                                  |
    /// |-----------------------------|----------------------------------------------------------------------|
    /// | `stream_batch_get_internal` | `streamingBatchGet()` (lines 367-412) → `multiKeyStreamingRequest()` |
    pub(crate) async fn stream_batch_get_internal<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        request_context: BatchGetRequestContext<K>,
        request_type: RequestType,
        call_context: &CallContext,
        abandon_signal: Option<&AbandonSignal>,
        read: ValueRead<EntityResponse, T>,
    ) -> VeniceResult<(
        mpsc::Receiver<VeniceResult<(K, Option<T>)>>,
        tokio::task::JoinHandle<()>,
        Option<BatchGetRequestContext<K>>,
    )> {
        // Verify metadata before schema lookups below.
        unrecorded_original_on_error(abandon_signal, self.verify_metadata_initialized())?;

        // An empty key set takes the same path: Java's `multiKeyStreamingRequest` completes it
        // with no route, and its stats layer records a healthy call with no keys.
        let key_count = keys.len();

        // Java: RequestHeadersProvider.getStreamingBatchGetHeaders(keys.size()) (line 402)
        let mut request_headers = HashMap::new();
        request_headers.insert(
            HEADER_API_VERSION.to_string(),
            API_VERSION_MULTI_GET.to_string(),
        );
        request_headers.insert(HEADER_KEY_COUNT.to_string(), key_count.to_string());

        let request_schema = unrecorded_original_on_error(
            abandon_signal,
            self.metadata.get_multi_get_request_schema().ok_or_else(|| {
                VeniceError::SchemaError(
                    "MultiGetRouterRequestKeyV1 schema not initialized".to_string(),
                )
            }),
        )?;
        let response_schema = unrecorded_original_on_error(
            abandon_signal,
            self.metadata
                .get_multi_get_response_schema()
                .ok_or_else(|| {
                    VeniceError::SchemaError(
                        "MultiGetResponseRecordV1 schema not initialized".to_string(),
                    )
                }),
        )?;

        // Request serializer: multi-get key records
        let request_serializer = move |route_keys: &[KeyInfo<K>]| -> VeniceResult<Vec<u8>> {
            serialize_multi_get_request(&request_schema, route_keys)
        };

        // Response handler: decompress each record and read it into `T`.
        // Capture metadata for decompression (needs compressor lookup by version).
        // current_version is captured from the request context BEFORE dispatch so
        // that in-flight version transitions don't cause wrong-dictionary decompression.
        let metadata_for_handler = Arc::clone(&self.metadata);
        let decompression_ns = request_context.inner().decompression_ns_accumulator();
        let deserialization_ns = request_context.inner().deserialization_ns_accumulator();
        let route_response_handler = move |route_keys: &[KeyInfo<K>],
                                           response: &TransportClientResponse,
                                           store_name: &str,
                                           current_version: i32|
              -> RouteResponseResult<K, Option<T>> {
            let deserialization_start = Instant::now();
            let records = match deserialize_multi_get_response(&response_schema, &response.body) {
                Ok(r) => r,
                Err(e) => {
                    error!("Failed to deserialize batch-get response: {}", e);
                    return RouteResponseResult::RouteError(VeniceError::DeserializationError(
                        format!("Failed to deserialize batch-get response: {}", e),
                    ));
                }
            };
            deserialization_ns.fetch_add(
                deserialization_start.elapsed().as_nanos() as i64,
                std::sync::atomic::Ordering::Relaxed,
            );
            let mut items = Vec::new();
            let mut keys_seen = std::collections::HashSet::new();
            let mut success_key_count = 0u32;

            for record in records {
                // Batch get uses keyIndex as a direct index into the route's key list; the
                // negative "key does not exist" sentinel exists only for compute. An index that
                // names no key fails the route with the records before it delivered.
                // **Java**: `keyInfos.get(r.keyIndex)` in `decodeBatchGetResponse` throws, and
                // `batchGetTransportRequestCompletionHandler` fails the route.
                let Some(idx) = usize::try_from(record.key_index)
                    .ok()
                    .filter(|&idx| idx < route_keys.len())
                else {
                    return RouteResponseResult::RouteErrorAfterRecords {
                        items,
                        success_key_count,
                        error: VeniceError::ClientException(format!(
                            "Invalid keyIndex {} in batch-get response for store {} \
                             (expected [0, {}))",
                            record.key_index,
                            store_name,
                            route_keys.len()
                        )),
                    };
                };
                // A key the response answers twice is delivered once, as the compute handler
                // does. The channel holds one item per key, so repeated keys could fill it while
                // a caller that stopped reading at an error waits for the request to end. Java
                // has no such bound and hands the callback every record.
                if !keys_seen.insert(idx) {
                    continue;
                }
                let ki = &route_keys[idx];

                let decompression_start = Instant::now();
                let decompressed_value = if response.compression_strategy
                    == CompressionStrategy::NoOp
                {
                    record.value
                } else {
                    match metadata_for_handler
                        .get_compressor(response.compression_strategy, current_version)
                        .and_then(|c| c.decompress(&record.value))
                    {
                        Ok(d) => d,
                        // A value that cannot be decompressed is not a miss. The
                        // route fails, as in Java's `decompressRecord`, so the key
                        // is not reported as missing and stays retriable.
                        Err(e) => {
                            return RouteResponseResult::RouteErrorAfterRecords {
                                items,
                                success_key_count,
                                error: VeniceError::ClientException(format!(
                                    "Unable to decompress the record, \
                                             compressionStrategy:{} store:{} version:{}: {}",
                                    response.compression_strategy, store_name, current_version, e
                                )),
                            };
                        }
                    }
                };
                decompression_ns.fetch_add(
                    decompression_start.elapsed().as_nanos() as i64,
                    std::sync::atomic::Ordering::Relaxed,
                );

                // Read the value here, inside the route, as Java's decodeBatchGetResponse
                // deserializes each record: a value that does not read fails the route like
                // a decompression failure, leaving its keys for the retry layer. The time
                // counts toward the response's deserialization time, as Java's
                // recordRecordDeserializationTime does.
                let read_start = Instant::now();
                let value = match read(EntityResponse {
                    avro_key: ki.get_serialized_key().to_vec(),
                    venice_avro_schema_id: record.schema_id,
                    // Vec<u8> -> Bytes is a no-cost move (Bytes::from(Vec)
                    // takes ownership of the existing allocation). The
                    // batch-get path produces decompressed_value via Avro
                    // decoding, which already allocated; wrapping into
                    // Bytes adds zero overhead.
                    avro_value: decompressed_value.into(),
                }) {
                    Ok(value) => value,
                    Err(error) => {
                        return RouteResponseResult::RouteErrorAfterRecords {
                            items,
                            success_key_count,
                            error,
                        };
                    }
                };
                deserialization_ns.fetch_add(
                    read_start.elapsed().as_nanos() as i64,
                    std::sync::atomic::Ordering::Relaxed,
                );

                success_key_count += 1;
                items.push((ki.get_key().clone(), Some(value)));
            }

            // Keys not in response -> not found
            for (i, ki) in route_keys.iter().enumerate() {
                if !keys_seen.contains(&i) {
                    items.push((ki.get_key().clone(), None));
                }
            }
            RouteResponseResult::Ok {
                items,
                success_key_count,
            }
        };

        let (rx, task, retry_inner) = self
            .multi_key_streaming_request(
                keys,
                request_context.into_inner(),
                request_type,
                TYPE_STORAGE,
                request_headers,
                request_serializer,
                route_response_handler,
                call_context,
                abandon_signal,
            )
            .await?;
        Ok((
            rx,
            task,
            retry_inner.map(BatchGetRequestContext::from_inner),
        ))
    }

    /// Shared scatter-gather method for multi-key requests (batch_get and compute).
    ///
    /// Implements the same flow as Java's `multiKeyStreamingRequest()`: verifies
    /// metadata, checks batch limit, routes keys, fans out POST requests to all
    /// routes, and collects results via a channel. The request-type-specific
    /// behavior is injected via closures:
    ///
    /// * `request_serializer` — serializes route keys into the POST body
    /// * `route_response_handler` — processes a route's transport response into
    ///   `(K, V)` items
    ///
    /// **Java method**: `DispatchingAvroGenericStoreClient.multiKeyStreamingRequest()`
    /// (`DispatchingAvroGenericStoreClient.java` lines 340-452)
    #[allow(clippy::too_many_arguments)]
    async fn multi_key_streaming_request<K, V, S, H>(
        &self,
        keys: HashSet<K>,
        mut request_context: MultiKeyRequestContext<K>,
        request_type: RequestType,
        uri_type: &str,
        request_headers: HashMap<String, String>,
        request_serializer: S,
        route_response_handler: H,
        call_context: &CallContext,
        abandon_signal: Option<&AbandonSignal>,
    ) -> VeniceResult<(
        mpsc::Receiver<VeniceResult<(K, V)>>,
        tokio::task::JoinHandle<()>,
        Option<MultiKeyRequestContext<K>>,
    )>
    where
        K: VeniceKeyBound,
        V: Send + 'static,
        S: Fn(&[KeyInfo<K>]) -> VeniceResult<Vec<u8>> + Send + 'static,
        H: Fn(&[KeyInfo<K>], &TransportClientResponse, &str, i32) -> RouteResponseResult<K, V>
            + Send
            + Sync
            + 'static,
    {
        // Start application-level metrics guard for the request.
        let mut metrics_guard =
            self.client_metrics
                .start_request(request_type, keys.len(), abandon_signal);

        // Track streaming progress (TTFR, P50, P90) for batch stream progress time metric.
        // Created before metadata verification and routing to match Java's
        // StreamingResponseTracker (created in StatsAvroGenericStoreClient.streamingBatchGet()
        // before delegating to the dispatching client). An attempt of a read with long-tail retry
        // tracks nothing: the read's own tracker follows the keys its caller receives.
        let streaming_tracker = abandon_signal.is_none().then(|| {
            Arc::new(
                self.client_metrics
                    .create_streaming_response_tracker(request_type, keys.len()),
            )
        });

        // Java: verifyMetadataInitialized(); (line 534)
        unrecorded_on_error(&mut metrics_guard, self.verify_metadata_initialized())?;

        // Java: if (keyCnt > metadata.getBatchGetLimit()) { ... } (lines 536-541). Java
        // completes the callback with the exception rather than throwing, so the stats layer
        // records it, as the guard's drop does here.
        let key_count = keys.len();
        let batch_limit = self.metadata.get_batch_get_limit();
        if i32::try_from(key_count).unwrap_or(i32::MAX) > batch_limit {
            return Err(VeniceError::ClientException(format!(
                "Key count {} exceeds batch-get limit {} for store {}",
                key_count,
                batch_limit,
                self.metadata.get_store_name()
            )));
        }

        // Java: requestContext.setKeys(keys); (line 542)
        request_context.set_keys(keys);

        // Java: metadata.routeRequest(multiKeyRequestContext, keySerializer); (line 550)
        let key_serializer = unrecorded_on_error(
            &mut metrics_guard,
            self.metadata.build_key_serializer().await,
        )?;
        unrecorded_on_error(
            &mut metrics_guard,
            self.metadata
                .route_batch_request(&mut request_context, &key_serializer)
                .await,
        )?;

        // **Java**: StatsAvroGenericStoreClient records the original request's fan-out
        // (`recordFanoutSize`) and, when a retry was sent, the retry's (`recordRetryFanoutSize`),
        // once each per request. Each attempt records its own here, whether or not the race later
        // discards it, so the counts are Java's.
        self.client_metrics.record_fanout_size(
            request_type,
            if request_context.base().is_retry_request() {
                FanoutType::Retry
            } else {
                FanoutType::Original
            },
            request_context.get_fanout_size(),
        );

        // Create retry context only if the caller signaled retry is configured
        // (by calling init_retry_context() before passing the context in).
        // This avoids the cost of copy_state_to_retry_context on non-retry paths.
        // **Java**: createRetryRequestContext is called inside retryTask (RetriableAvroGenericStoreClient.java line 411),
        // only when retry actually fires.
        let retry_context = if request_context.get_retry_context().is_some() {
            let mut ctx = MultiKeyRequestContext::new(
                key_count,
                request_context.is_partial_success_allowed(),
            );
            request_context.copy_state_to_retry_context(&mut ctx);
            Some(ctx)
        } else {
            None
        };

        // Java: int currentVersion = requestContext.currentVersion; (line 551)
        let current_version = request_context.base().get_current_version();

        // Java: Set<Integer> partitionsWithNoRoutes (line 552)
        let partitions_with_no_routes = request_context
            .base()
            .get_non_available_replica_partitions()
            .clone();
        let has_unavailable_partitions = !partitions_with_no_routes.is_empty();

        // Shared first-error capture for the completion check message.
        // Java: requestContext.setPartialResponseExceptionIfNull(...)
        // Java carries both of these on a single `partialResponseException`, so they are stored
        // together: the message the caller is given and the status `CallCount` reports must
        // describe the same failure, which selecting them separately would not guarantee.
        // `OnceLock` gives that first-writer-wins capture without a lock on the fan-out path.
        let shared_route_failure: Arc<OnceLock<RouteFailure>> = Arc::new(OnceLock::new());

        // Java: if (!partitionsWithNoRoutes.isEmpty()) { ... } (lines 589-605)
        if has_unavailable_partitions {
            let error_message = format!(
                "No available route for store: {}, version: {}, partitions: {:?}",
                self.metadata.get_store_name(),
                current_version,
                partitions_with_no_routes
            );
            error!("{}", error_message);
            request_context.set_partial_response_error_if_absent(error_message.clone());
            // **Java**: `new VeniceClientHttpException(errorMessage, SC_BAD_GATEWAY)` becomes the
            // `partialResponseException`, so a partial-mode request whose only failure is this one
            // reports 502. Java sets it right after dispatching the routes, before any route's
            // response can arrive, so it is the first failure here too.
            let _ = shared_route_failure.set(RouteFailure {
                message: error_message,
                app_status: SC_BAD_GATEWAY as u16,
            });
            // **Java**: `if (requestContext.noAvailableReplica) clientStats
            // .recordNoAvailableReplicaRequest()` in StatsAvroGenericStoreClient, which sits above
            // the retry layer and reads only the original request's context, whichever attempt
            // answered the read. A retry attempt records nothing, so one caller request counts
            // once.
            if !request_context.base().is_retry_request() {
                self.client_metrics
                    .record_request_rejection(request_type, RejectionReason::NoReplicasAvailable);
            }
        }

        // Java: composeURIForMultiKeyRequest(requestContext) (line 557)
        let multi_key_uri = format!(
            "{}{}{}{}",
            URI_SEPARATOR,
            uri_type,
            URI_SEPARATOR,
            self.get_resource_name(current_version)
        );

        let routes: Vec<String> = request_context.get_routes().cloned().collect();
        let (tx, rx) = mpsc::channel(key_count.max(1) + routes.len() + 1);

        let transport = Arc::clone(&self.transport_client);
        let metadata = Arc::clone(&self.metadata);
        let store_name = self.metadata.get_store_name().to_string();
        let health_monitor = self.metadata.get_instance_health_monitor();
        let client_metrics = self.client_metrics.clone();
        let cluster_name = request_context
            .base()
            .get_server_cluster_name()
            .unwrap_or("")
            .to_string();
        let call_context = call_context.clone();
        let route_response_handler = Arc::new(route_response_handler);
        let response_timestamp_recorder = request_context.response_received_timestamp_recorder();
        // Cloned so the orchestrator task, which outlives this frame, can tell whether the
        // racing layer discarded this attempt before it records anything.
        let abandon_signal_for_task = abandon_signal.cloned();

        let orchestrator_handle = tokio::spawn(async move {
            let abandon_marked = || {
                abandon_signal_for_task
                    .as_ref()
                    .is_some_and(|s| s.is_marked())
            };
            // Individual JoinHandles intentionally detach when the orchestrator is cancelled.
            // This lets in-flight routes preserve their routing-timeout health signals.
            let mut route_tasks = Vec::with_capacity(routes.len());
            // Set when the fan-out is aborted with a definite cause, so the generic
            // "route did not complete" error below does not mask it.
            let mut fatal_error_sent = false;
            // Whether a route was sent. Java's `recordPerRouteMetrics` does nothing until one was
            // (`requestSentTimestampNS > 0`), so a request with no route records no instance
            // error counts.
            let mut route_sent = false;
            let partial_success_allowed = request_context.is_partial_success_allowed();
            // One `RateExceeded` item per request, however many of its routes are rejected.
            let rate_exceeded_sent = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let route_results: Arc<tokio::sync::Mutex<Vec<bool>>> =
                Arc::new(tokio::sync::Mutex::new(vec![false; routes.len()]));
            let success_key_counter = Arc::new(std::sync::atomic::AtomicU32::new(0));

            for (route_index, route) in routes.iter().enumerate() {
                let route_keys: Vec<KeyInfo<K>> = request_context.take_keys_for_route(route);

                // Java: long nanoTsBeforeSerialization = System.nanoTime(); (line 562)
                let serialization_start = Instant::now();

                // Java: byte[] serializedRequest = requestSerializer.apply(keysForRoutes); (line 564)
                let body = match request_serializer(&route_keys) {
                    Ok(b) => b,
                    Err(e) => {
                        error!("Failed to serialize request for route {}: {}", route, e);
                        let _ = shared_route_failure.set(RouteFailure {
                            message: format!("Serialization error: {}", e),
                            app_status: SC_INTERNAL_SERVER_ERROR as u16,
                        });
                        // Java does not guard `requestSerializer.apply`, so a serialization
                        // failure aborts the whole fan-out. Surface it as the stream's error and
                        // stop dispatching rather than resolving this route's keys, which would
                        // report them as confirmed-not-found and drop them from the retry.
                        let _ = tx.send(Err(e)).await;
                        fatal_error_sent = true;
                        break;
                    }
                };

                // Java: requestContext.recordRequestSerializationTime(route, ...) (line 565)
                request_context.record_request_serialization_time(
                    route,
                    serialization_start.elapsed().as_nanos() as i64,
                );

                // Java: requestContext.recordRequestSentTimeStamp(route); (line 566)
                request_context.record_request_sent_timestamp();
                route_sent = true;

                // Java: routeRequestFuture = metadata.trackHealthBasedOnRequestToInstance(...) (lines 569-570)
                let mut request_tracker = metadata.track_health_based_on_request_to_instance(route);

                // Java: requestContext.routeRequestMap.put(route, routeRequestFuture.getOriginalFuture()); (line 571)
                request_context
                    .base_mut()
                    .get_route_request_map_mut()
                    .insert(route.clone(), Box::pin(std::future::ready(0)));

                let url = format!("{}{}", route, multi_key_uri);
                let transport = Arc::clone(&transport);
                let headers = request_headers.clone();
                let route_results = Arc::clone(&route_results);
                let success_key_counter = Arc::clone(&success_key_counter);
                let call_context = call_context.clone();
                let client_metrics = client_metrics.clone();
                let health_monitor = Arc::clone(&health_monitor);
                let cluster_name = cluster_name.clone();
                let route_for_metrics = route.clone();
                let route_response_handler = Arc::clone(&route_response_handler);
                let route_abandon_signal = abandon_signal_for_task.clone();
                let shared_route_failure = Arc::clone(&shared_route_failure);
                let rate_exceeded_sent = Arc::clone(&rate_exceeded_sent);
                let response_timestamp_recorder = response_timestamp_recorder.clone();
                let streaming_tracker = streaming_tracker.clone();
                let store_name = store_name.clone();

                let tx = tx.clone();
                let route_task = tokio::spawn(async move {
                    let route_start = Instant::now();

                    // Transport call; convert transport error to RouteResponseResult
                    // so all failure paths share the same handling below. Raced against
                    // the routing timeout so a stuck route fails at
                    // `routing_request_default_timeout_ms` rather than the much larger
                    // transport-level `request_timeout`, while its POST keeps running, as
                    // Java's does (see `race_routing_timeout`).
                    let exchange = {
                        let url = url.clone();
                        let call_context = call_context.clone();
                        async move {
                            transport
                                .post_with_context(&url, &call_context, headers, body)
                                .await
                        }
                    };
                    let transport_result =
                        race_routing_timeout(exchange, &mut request_tracker).await;

                    // Java records this in transportFuture.whenComplete before
                    // dispatching to the route response handler.
                    response_timestamp_recorder.record_now();

                    // Record time spent inside the transport layer per route POST.
                    // Captured immediately after await returns so subsequent
                    // route_response_handler work does not contaminate the
                    // measurement. Emitted for every outcome — Ok and all Err
                    // variants — so timeout/error tail latencies are visible,
                    // except for an attempt the racing layer already discarded.
                    if !route_abandon_signal.as_ref().is_some_and(|s| s.is_marked()) {
                        client_metrics.record_transport_time(
                            request_type,
                            route_start.elapsed().as_secs_f64() * 1000.0,
                            &transport_result,
                        );
                    }

                    // Deserialize + decompress of the route response is
                    // CPU-bound. Run it on a blocking thread so it cannot
                    // starve the h2 connection-driver task that shares the
                    // async worker pool.
                    let result = match transport_result {
                        Ok(response) => {
                            let handler = Arc::clone(&route_response_handler);
                            let keys_for_handler = route_keys;
                            let store_name_for_handler = store_name.clone();
                            // **Java**: ExecutionContextUtils.runAsync(executionContext, task,
                            // deserializationExecutor)
                            let decode_context = call_context.clone();
                            match tokio::task::spawn_blocking(move || {
                                decode_context.run(|| {
                                    handler(
                                        &keys_for_handler,
                                        &response,
                                        &store_name_for_handler,
                                        current_version,
                                    )
                                })
                            })
                            .await
                            {
                                Ok(r) => r,
                                Err(join_err) => route_error_from_handler_panic(join_err),
                            }
                        }
                        Err(VeniceError::RateExceeded) => {
                            RouteResponseResult::RouteError(VeniceError::RateExceeded)
                        }
                        Err(VeniceError::RoutingTimeout) => {
                            RouteResponseResult::RouteError(VeniceError::RoutingTimeout)
                        }
                        Err(VeniceError::Timeout) => {
                            RouteResponseResult::RouteError(VeniceError::Timeout)
                        }
                        Err(e @ VeniceError::HttpStatus { .. }) => {
                            RouteResponseResult::RouteError(e)
                        }
                        Err(e) => RouteResponseResult::RouteError(VeniceError::TransportError(
                            anyhow::anyhow!("Transport error for route {}: {}", url, e),
                        )),
                    };

                    // Records decoded before a record failed are delivered like a
                    // successful route's; the route itself then fails below.
                    let mut result = result;
                    if let RouteResponseResult::RouteErrorAfterRecords {
                        items,
                        success_key_count,
                        ..
                    } = &mut result
                    {
                        for (key, value) in std::mem::take(items) {
                            let _ = tx.send(Ok((key, value))).await;
                            if let Some(tracker) = &streaming_tracker {
                                tracker.record_received();
                            }
                        }
                        success_key_counter
                            .fetch_add(*success_key_count, std::sync::atomic::Ordering::Relaxed);
                    }

                    match result {
                        RouteResponseResult::Ok {
                            items,
                            success_key_count,
                        } => {
                            for (key, value) in items {
                                let _ = tx.send(Ok((key, value))).await;
                                if let Some(tracker) = &streaming_tracker {
                                    tracker.record_received();
                                }
                            }
                            success_key_counter
                                .fetch_add(success_key_count, std::sync::atomic::Ordering::Relaxed);
                            request_tracker.complete(SC_OK);
                            route_results.lock().await[route_index] = true;
                            client_metrics.record_route_request(|| RouteRequestOutcome {
                                cluster_name,
                                route_name: route_metric_name(&route_for_metrics),
                                request_type,
                                http_status: SC_OK as u16,
                                is_healthy: true,
                                latency_ms: route_start.elapsed().as_secs_f64() * 1000.0,
                                pending_request_count: health_monitor
                                    .get_pending_request_counter(&route_for_metrics),
                                rejection_ratio: health_monitor
                                    .get_rejection_ratio(&route_for_metrics),
                            });
                        }
                        RouteResponseResult::RouteError(e)
                        | RouteResponseResult::RouteErrorAfterRecords { error: e, .. } => {
                            let is_rate_exceeded = matches!(e, VeniceError::RateExceeded);
                            let err_msg = format!("{}", e);
                            error!("Route {} error: {}", url, err_msg);
                            let _ = shared_route_failure.set(RouteFailure {
                                message: err_msg,
                                app_status: app_http_status_from_error(&e),
                            });
                            if is_rate_exceeded {
                                // Send RateExceeded through the channel so the retry
                                // layer can tell a quota rejection from other failures:
                                // an original that finishes with one is not retried. The
                                // keys stay unresolved so the caller can distinguish a
                                // quota rejection from a genuine key-not-found.
                                // **Java**: savedException.compareAndSet(null, exceptionToSave.get())
                                // in getStreamingCallback.onCompletion
                                // (RetriableAvroGenericStoreClient.java lines 563-570)
                                if !rate_exceeded_sent
                                    .swap(true, std::sync::atomic::Ordering::Relaxed)
                                {
                                    let _ = tx.send(Err(VeniceError::RateExceeded)).await;
                                }
                            } else {
                                // Emit nothing for this route's keys, matching Java's
                                // `batchGetTransportRequestCompletionHandler`, which returns
                                // on any transport exception without invoking a per-key
                                // callback. Leaving them unresolved keeps them retriable:
                                // `RetriableAvroGenericStoreClient` derives
                                // `pending_keys = all_keys - answered - non_existing`, so
                                // resolving them here would permanently exclude them from
                                // retry. Route failure is still reported via `route_results`.
                            }
                            // The server's own status must reach the health monitor and the
                            // per-instance load controller: a routing timeout has to arrive as
                            // SC_GONE for the delayed pending-counter reset, and a 529 has to
                            // arrive as 529 for shedding to engage.
                            let route_http_status = route_http_status_from_error(&e) as i32;
                            request_tracker.complete(route_http_status);
                            route_results.lock().await[route_index] = false;
                            // Java's `recordPerRouteMetrics` records a failed route the same way
                            // as a successful one, with the throwable's status and
                            // `VeniceResponseStatusCategory.FAIL`.
                            client_metrics.record_route_request(|| RouteRequestOutcome {
                                cluster_name: cluster_name.clone(),
                                route_name: route_metric_name(&route_for_metrics),
                                request_type,
                                http_status: route_http_status as u16,
                                is_healthy: false,
                                latency_ms: route_start.elapsed().as_secs_f64() * 1000.0,
                                pending_request_count: health_monitor
                                    .get_pending_request_counter(&route_for_metrics),
                                rejection_ratio: health_monitor
                                    .get_rejection_ratio(&route_for_metrics),
                            });
                        }
                        RouteResponseResult::FooterError {
                            status,
                            detail,
                            items,
                        } => {
                            // Send any items produced before the footer
                            for (key, value) in items {
                                let _ = tx.send(Ok((key, value))).await;
                                if let Some(tracker) = &streaming_tracker {
                                    tracker.record_received();
                                }
                            }
                            let footer_msg = format!(
                                "Venice backend error for store {} (HTTP {}): {}",
                                store_name, status, detail
                            );
                            error!(
                                "Streaming footer error from {} for store {}: status={}, detail={}",
                                url, store_name, status, detail
                            );
                            let _ = shared_route_failure.set(RouteFailure {
                                message: footer_msg,
                                app_status: status as u16,
                            });
                            request_tracker.complete(status);
                            route_results.lock().await[route_index] = false;
                            client_metrics.record_route_request(|| RouteRequestOutcome {
                                cluster_name: cluster_name.clone(),
                                route_name: route_metric_name(&route_for_metrics),
                                request_type,
                                http_status: status as u16,
                                is_healthy: false,
                                latency_ms: route_start.elapsed().as_secs_f64() * 1000.0,
                                pending_request_count: health_monitor
                                    .get_pending_request_counter(&route_for_metrics),
                                rejection_ratio: health_monitor
                                    .get_rejection_ratio(&route_for_metrics),
                            });
                            // A request that allows partial success fails this route like any other,
                            // leaving the keys after the footer without an item.
                            // **Java**: the footer completes the route's callback with its status
                            // (`AbstractRecordStreamDecoder.java` line 190), which fails the route
                            // (`DispatchingAvroGenericStoreClient.java` line 837), and such a request
                            // then completes normally (lines 629-650).
                            if !partial_success_allowed {
                                let _ = tx
                                    .send(Err(VeniceError::ClientException(format!(
                                        "Venice backend error for store {} (HTTP {}): {}",
                                        store_name, status, detail
                                    ))))
                                    .await;
                            }
                        }
                    }
                });
                route_tasks.push(route_task);
            }

            // A read's original hands its routes to the read's recorder, which reads them when the
            // read completes, whether or not the original is done by then.
            if let Some(original) = abandon_signal_for_task
                .as_ref()
                .and_then(AbandonSignal::original)
            {
                original.set_progress(Box::new(MultiKeyOriginalProgress {
                    timings: request_context.timing_source(),
                    first_route_failure: Arc::clone(&shared_route_failure),
                }));
            }

            // Wait for all routes to complete.
            for route_task in route_tasks {
                if let Err(e) = route_task.await {
                    error!("Route task panicked: {}", e);
                    let _ = tx
                        .send(Err(VeniceError::ClientException(format!(
                            "Route task panicked for store {}: {}",
                            store_name, e
                        ))))
                        .await;
                }
            }

            // Java: requestContext.complete(); (line 609)
            request_context.complete();

            // Determine overall success/failure
            let results = route_results.lock().await;
            let any_route_failed =
                has_unavailable_partitions || results.iter().any(|success| !success);

            // Record application-level metrics
            let success_key_count =
                success_key_counter.load(std::sync::atomic::Ordering::Relaxed) as u64;
            if any_route_failed {
                // **Java**: a strict-mode request fails with
                // `new VeniceClientException("At least one route did not complete", cause)`,
                // which is not a `VeniceClientHttpException`, so `BasicClientStats` reports 500
                // whatever the route's status. A partial-mode request completes, and the stats
                // layer reports its first failure, `partialResponseException`: a routing
                // timeout's 410, a server's 429, a partition without a replica's 502. A failure
                // that carries no status of its own takes Java's app-level 500, not the 503 the
                // route metrics use.
                let app_status = if request_context.is_partial_success_allowed() {
                    shared_route_failure
                        .get()
                        .map(|f| f.app_status)
                        .unwrap_or(SC_INTERNAL_SERVER_ERROR as u16)
                } else {
                    SC_INTERNAL_SERVER_ERROR as u16
                };
                metrics_guard.complete(RequestOutcome {
                    is_healthy: false,
                    http_status: app_status,
                    request_key_count: key_count as u64,
                    response_key_count: success_key_count,
                });
            } else {
                // **Java**: `BasicClientStats.getHealthyRequestHttpStatus(successfulKeyCount)`,
                // 200 when at least one key had a value and 404 when none did.
                let http_status = if success_key_count > 0 {
                    SC_OK
                } else {
                    SC_NOT_FOUND
                };
                metrics_guard.complete(RequestOutcome {
                    is_healthy: true,
                    http_status: http_status as u16,
                    request_key_count: key_count as u64,
                    response_key_count: success_key_count,
                });
            }

            // An attempt that carries no signal is the read itself. One that carries a signal
            // without original stats is a read's retry, which leaves what the stats layer records
            // from the original's context to its original.
            let is_retry_attempt = abandon_signal_for_task
                .as_ref()
                .is_some_and(|signal| signal.original().is_none());

            // **Java**: clusterStats.recordBlockedInstanceCount /
            // recordUnhealthyInstanceCount / recordOverloadedInstanceCount, once per
            // caller-visible request from StatsAvroGenericStoreClient.recordPerRouteMetrics,
            // which sits above the retry layer and reads the original's request context, and
            // records them only once a route was sent. A read's original records them whichever
            // attempt answered the read.
            if route_sent && !is_retry_attempt {
                metadata.get_cluster_metrics().record_instance_error_counts(
                    health_monitor.get_blocked_instance_count(),
                    health_monitor.get_unhealthy_instance_count(),
                    health_monitor.get_overloaded_instance_count(),
                );
            }

            // See `AbandonSignal`: a discarded attempt reports no transcoding time.
            if !abandon_marked() {
                // **Rust-only**: Report the request's transcoding time to the metadata
                // extension. A positive value means route_batch_request timed a key transcoder
                // (the `time_transcode` guard) or a compute caller reported body transcoding.
                let transcode_ns = request_context.base().get_transcode_time_ns();
                if transcode_ns > 0
                    && let Some(extension) = metadata.extension()
                {
                    extension
                        .on_request_transcoded(request_type, transcode_ns as f64 / 1_000_000.0);
                }
            }

            // **Java**: StatsAvroGenericStoreClient.recordRequestMetrics records these four in its
            // healthy branch only, each only when positive. A read with long-tail retry records
            // them once, from its original (see `ReadRecorder`).
            if abandon_signal_for_task.is_none() && !any_route_failed {
                client_metrics.record_request_timings(
                    request_type,
                    &RequestTimings {
                        serialization_ms: request_context.base().get_request_serialization_time(),
                        submission_to_handling_ms: request_context
                            .base()
                            .get_request_submission_to_response_handling_time(),
                        decompression_ms: request_context.base().get_decompression_time(),
                        deserialization_ms: request_context
                            .base()
                            .get_response_deserialization_time(),
                    },
                );
            }

            // Java: if (failedOverall && !requestContext.isPartialSuccessAllowed) { ... } (lines 438-451)
            if any_route_failed
                && !request_context.is_partial_success_allowed()
                && !fatal_error_sent
            {
                // Prefer specific route error, then request context error, then generic.
                let error_msg = shared_route_failure
                    .get()
                    .map(|f| f.message.clone())
                    .or_else(|| request_context.get_partial_response_error())
                    .unwrap_or_else(|| "At least one route did not complete".to_string());
                let _ = tx
                    .send(Err(VeniceError::ClientException(format!(
                        "At least one route did not complete for store {}: {}",
                        store_name, error_msg
                    ))))
                    .await;
            }
        });

        Ok((rx, orchestrator_handle, retry_context))
    }

    /// Compose URI for single GET request
    ///
    /// **Java method**: `private String composeURIForSingleGet(GetRequestContext<K> requestContext)`
    /// (DispatchingAvroGenericStoreClient.java lines 174-190)
    ///
    /// Format: `/storage/{store_name}_v{version}/{partition_id}/{base64_key}?f=b64`
    fn compose_uri_for_single_get<K>(
        &self,
        request_context: &mut GetRequestContext<K>,
    ) -> VeniceResult<String> {
        // Check if URI is already cached
        // **Java**: if (uri != null) { return uri; } (lines 176-178)
        if let Some(cached_uri) = request_context.get_request_uri() {
            return Ok(cached_uri.to_string());
        }

        // Get version and construct resource name
        // **Java**: int currentVersion = requestContext.getCurrentVersion(); (line 180)
        let current_version = request_context.base().get_current_version();

        // **Java**: String resourceName = getResourceName(currentVersion); (line 181)
        let resource_name = self.get_resource_name(current_version);

        // Get key bytes
        // **Java**: byte[] keyBytes = requestContext.serializedKey; (line 182)
        let key_bytes = request_context.get_serialized_key();

        // Get partition ID
        // **Java**: int partitionId = requestContext.getPartitionId(); (line 183)
        let partition_id = request_context.get_partition_id();

        // Base64 encode key
        // **Java**: String b64EncodedKeyBytes = EncodingUtils.base64EncodeToString(keyBytes); (line 184)
        let b64_encoded_key_bytes = BASE64.encode(key_bytes);

        // Compose URI
        // **Java**: uri = URI_SEPARATOR + AbstractAvroStoreClient.TYPE_STORAGE + URI_SEPARATOR + resourceName + URI_SEPARATOR
        //          + partitionId + URI_SEPARATOR + b64EncodedKeyBytes + AbstractAvroStoreClient.B64_FORMAT; (lines 186-187)
        let uri = format!(
            "{}{}{}{}{}{}{}{}",
            URI_SEPARATOR,
            TYPE_STORAGE,
            URI_SEPARATOR,
            resource_name,
            URI_SEPARATOR,
            partition_id,
            URI_SEPARATOR,
            b64_encoded_key_bytes
        ) + B64_FORMAT;

        // Cache URI on the context for potential reuse
        // **Java**: requestContext.requestUri = uri; (line 188)
        request_context.set_request_uri(uri.clone());

        Ok(uri)
    }

    /// Get resource name from version
    ///
    /// **Java method**: `private String getResourceName(int currentVersion)`
    /// (DispatchingAvroGenericStoreClient.java lines 210-212)
    ///
    /// Format: `{store_name}_v{version}`
    fn get_resource_name(&self, current_version: i32) -> String {
        // **Java**: return metadata.getStoreName() + "_v" + currentVersion; (line 211)
        format!("{}_v{}", self.metadata.get_store_name(), current_version)
    }

    /// Decompress a record using the specified compression strategy
    ///
    /// **Java method**: `private ByteBuffer decompressRecord(CompressionStrategy compressionStrategy, ByteBuffer data, int version, VeniceCompressor compressor)`
    /// (DispatchingAvroGenericStoreClient.java lines 940-964)
    /// Decompress a record using the compressor resolved from metadata.
    ///
    /// For `NO_OP` the bytes are returned unchanged.  For all other strategies the
    /// appropriate compressor is fetched from `RequestBasedMetadata` (which holds the
    /// `CompressorFactory` and the per-version ZSTD dictionary map) and used to
    /// decompress the payload.
    ///
    /// **Java equivalent**: `DispatchingAvroGenericStoreClient.decompressRecord()`
    /// (DispatchingAvroGenericStoreClient.java lines 940-964)
    fn decompress_record(
        &self,
        compression_strategy: CompressionStrategy,
        data: &Bytes,
        version: i32,
    ) -> VeniceResult<Bytes> {
        // Fast path: no decompression needed.
        // **Java**: handled implicitly — NoopCompressor.decompress() is a pass-through.
        //
        // Returns a refcount-bumped clone of the input `Bytes` — no heap copy.
        // Eliminates the second 10 KiB-class allocation per Medium request that
        // (combined with the `read_venice_response` body copy) drove the
        // BenchMediumStore deep-tail cgroup memory pressure.
        if compression_strategy == CompressionStrategy::NoOp {
            return Ok(data.clone());
        }

        // Resolve the compressor from metadata (includes ZSTD dictionary lookup).
        // **Java**: metadata.getCompressor(compressionStrategy, requestContext.currentVersion) (line 305)
        let compressor = self
            .metadata
            .get_compressor(compression_strategy, version)
            .map_err(|_| {
                VeniceError::ClientException(format!(
                    "Expected to find compressor in metadata but found null, \
                     compressionStrategy:{}, store:{}, version:{}",
                    compression_strategy,
                    self.metadata.get_store_name(),
                    version,
                ))
            })?;

        // Decompress and propagate any codec error with store/version context.
        // The compressor returns `Vec<u8>`; wrap into `Bytes` (zero-copy move
        // of the buffer ownership).
        // **Java**: compressor.decompress(data) wrapped in try/catch (lines 945-963)
        compressor.decompress(data).map(Bytes::from).map_err(|e| {
            VeniceError::ClientException(format!(
                "Unable to decompress the record, compressionStrategy:{} store:{} version:{}: {}",
                compression_strategy,
                self.metadata.get_store_name(),
                version,
                e,
            ))
        })
    }

    /// Verify metadata is initialized
    ///
    /// **Java method**: `void verifyMetadataInitialized()`
    /// (DispatchingAvroGenericStoreClient.java lines 987-998)
    pub(crate) fn verify_metadata_initialized(&self) -> VeniceResult<()> {
        // **Java**: if (!metadata.isReady()) { throw new VeniceClientException(...) } (lines 988-993)
        if !self.metadata.is_ready() {
            return Err(VeniceError::MetadataError(format!(
                "{} metadata is not ready yet, retry in sometime",
                self.metadata.get_store_name()
            )));
        }
        Ok(())
    }

    /// Get the store name
    ///
    /// **Java method**: `public String getStoreName()`
    /// (DispatchingAvroGenericStoreClient.java lines 1045-1047)
    pub fn get_store_name(&self) -> &str {
        self.metadata.get_store_name()
    }

    /// Start the client (initializes metadata)
    ///
    /// **Java method**: `public void start()`
    /// (DispatchingAvroGenericStoreClient.java lines 1001-1015)
    pub async fn start(&self) -> VeniceResult<()> {
        // **Java**: metadata.start(); (line 1003)
        self.metadata.start().await
    }

    /// Close the client
    ///
    /// **Java method**: `public void close()`
    /// (DispatchingAvroGenericStoreClient.java lines 1035-1042)
    pub async fn close(&self) -> VeniceResult<()> {
        // **Java**: metadata.close(); (line 1038)
        self.metadata.close().await;
        Ok(())
    }
}

#[cfg(test)]
#[path = "avro_generic_store_client_tests.rs"]
mod tests;
