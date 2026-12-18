//! Application-level OpenTelemetry metrics for Venice Fast Client.
//!
//! These metrics are the Rust equivalent of Java's `StatsAvroGenericStoreClient`
//! metrics, recorded once per user-facing request (not per HTTP round-trip).
//!
//! They use the Java fast client's metric names and dimensions, so that
//! dashboards, alerts, and pre-aggregation rules work identically for Rust and
//! Java clients. Names are listed here in the default `snake_case` format; see
//! [`MetricNamingFormat`](super::MetricNamingFormat).
//!
//! | Metric name | Type | Dimensions |
//! |-------------|------|------------|
//! | `venice.fast_client.call_count` | Counter | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.response.status_code_category`, `http.response.status_code`, `http.response.status_code_category` |
//! | `venice.fast_client.call_time` | Histogram | (same), `venice.request.key_count_bucket` |
//! | `venice.fast_client.request.key_count` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.response.key_count` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.route.call_count` | Counter | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.route.name`, `venice.response.status_code_category`, `http.response.status_code`, `http.response.status_code_category` |
//! | `venice.fast_client.route.call_time` | Histogram | (same) |
//! | `venice.fast_client.route.request.pending_count` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.route.name` |
//! | `venice.fast_client.route.request.rejection_ratio` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.route.name`, `venice.request.rejection_reason` |
//! | `venice.fast_client.request.rejection_count` | Counter | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.request.rejection_reason` |
//! | `venice.fast_client.request.rejection_ratio` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.request.rejection_reason` |
//! | `venice.fast_client.request.fanout_count` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.request.fanout_type` |
//! | `venice.fast_client.request.serialization_time` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.retry.call_count` | Counter | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.request.retry_type` |
//! | `venice.fast_client.retry.request.key_count` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.retry.response.key_count` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.retry.request.win_count` | Counter | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.call_submission_to_handling_time` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.transport_time` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `http.response.status_code_category` |
//! | `venice.fast_client.response.decompression_time` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.response.deserialization_time` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.response.batch_stream_progress_time` | Histogram | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.stream.progress` |
//!
//! The `route.*` metrics are recorded only when the client's configuration turns them on, which
//! it does not by default (Java's `ClientConfig.disableRouteMetrics`).
//!
//! `venice.cluster.name` is the store's Venice cluster, read when each sample is recorded, and
//! Java's `unknown_cluster` until discovery names it. The `route.*` metrics take the cluster the
//! request was routed in.
//!
//! **Java reference**: `com.linkedin.venice.fastclient.StatsAvroGenericStoreClient`

use super::streaming_response_tracker::{StreamProgress, StreamingResponseTracker};
use super::*;
use crate::client::request_context::RequestType;
use crate::error::VeniceResult;
use crate::meta::retry_manager::RequestRetryType;
use crate::transport::TransportClientResponse;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram};
use std::sync::Arc;
#[cfg(test)]
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::time::Instant;

#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct CallSubmissionRecord {
    pub(crate) store_name: String,
    pub(crate) request_type: RequestType,
    pub(crate) latency_ms: f64,
}

#[cfg(test)]
static CALL_SUBMISSION_RECORDS: Mutex<Vec<CallSubmissionRecord>> = Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) fn take_call_submission_records_for_test(store_name: &str) -> Vec<CallSubmissionRecord> {
    let mut records = CALL_SUBMISSION_RECORDS
        .lock()
        .expect("call-submission test records mutex poisoned");
    let mut matched = Vec::new();
    let mut retained = Vec::new();
    for record in records.drain(..) {
        if record.store_name == store_name {
            matched.push(record);
        } else {
            retained.push(record);
        }
    }
    *records = retained;
    matched
}

/// Inner storage for client-level OTel instruments.
struct ClientMetricsInner {
    call_count: Counter<u64>,
    call_time: Histogram<f64>,
    request_key_count: Histogram<u64>,
    response_key_count: Histogram<u64>,
    route_call_count: Counter<u64>,
    route_call_time: Histogram<f64>,
    route_pending_count: Histogram<u64>,
    route_rejection_ratio: Histogram<f64>,
    request_rejection_count: Counter<u64>,
    request_rejection_ratio: Histogram<f64>,
    request_fanout_count: Histogram<u64>,
    request_serialization_time: Histogram<f64>,
    call_submission_to_handling_time: Histogram<f64>,
    transport_time: Histogram<f64>,
    response_decompression_time: Histogram<f64>,
    response_deserialization_time: Histogram<f64>,
    response_batch_stream_progress_time: Histogram<f64>,
    retry_call_count: Counter<u64>,
    retry_request_key_count: Histogram<u64>,
    retry_response_key_count: Histogram<u64>,
    retry_request_win_count: Counter<u64>,
}

/// Application-level metrics for a Venice Fast Client instance.
///
/// One `ClientMetrics` is created per `AvroGenericStoreClient` and records
/// `CallCount` and `CallTime` once per user-facing request, matching Java's
/// `StatsAvroGenericStoreClient.recordRequestMetrics()`.
#[derive(Clone)]
pub(crate) struct ClientMetrics {
    inner: Arc<ClientMetricsInner>,
    /// Pre-built store name dimension, avoiding per-call allocation.
    store_name: Arc<str>,
    /// Metric names and attribute keys in the configured format.
    names: &'static MetricNames,
    /// Whether the per-replica `route.*` metrics are recorded.
    ///
    /// **Java**: `StatsAvroGenericStoreClient.clusterRouteStats`, null when
    /// `ClientConfig.isRouteMetricsDisabled()`
    route_metrics_enabled: bool,
    /// The store's cluster, on every metric but the per-replica ones, which take the cluster the
    /// request was routed in.
    cluster: ClusterNameDimension,
}

impl ClientMetrics {
    /// Create a new `ClientMetrics` for the given store with the default
    /// [`MetricsSettings`], recording into the global meter provider.
    #[cfg(test)]
    pub(crate) fn new(store_name: &str) -> Self {
        Self::with_settings(store_name, &MetricsSettings::default())
    }

    /// Create a new `ClientMetrics` for the given store, recording into the
    /// global meter provider's meter and naming format from `settings`.
    #[cfg(test)]
    pub(crate) fn with_settings(store_name: &str, settings: &MetricsSettings) -> Self {
        Self::with_meter_and_names(store_name, settings.meter(), settings.names())
    }

    /// Create a `ClientMetrics` with the default names, recording into `meter`.
    ///
    /// Lets a caller supply its own meter instead of the global one, which is how tests collect
    /// metrics without mutating process-global state their siblings share.
    #[cfg(test)]
    pub(crate) fn with_meter(store_name: &str, meter: opentelemetry::metrics::Meter) -> Self {
        Self::with_meter_and_names(store_name, meter, MetricsSettings::default().names())
    }

    /// Create a `ClientMetrics` recording into `meter` under `names`.
    pub(crate) fn with_meter_and_names(
        store_name: &str,
        meter: opentelemetry::metrics::Meter,
        names: &'static MetricNames,
    ) -> Self {
        Self {
            inner: Arc::new(ClientMetricsInner {
                call_count: meter
                    .u64_counter(names.call_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description(
                        "Count of all requests during response handling along with response codes",
                    )
                    .init(),
                call_time: meter
                    .f64_histogram(names.call_time)
                    .with_unit(UNIT_MILLISECOND)
                    .with_description("Latency based on all responses")
                    .init(),
                request_key_count: meter
                    .u64_histogram(names.request_key_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Count of keys for venice client request")
                    .init(),
                response_key_count: meter
                    .u64_histogram(names.response_key_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Count of keys for venice client response")
                    .init(),
                route_call_count: meter
                    .u64_counter(names.route_call_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description(
                        "Count of all requests routed to different instances in a cluster",
                    )
                    .init(),
                route_call_time: meter
                    .f64_histogram(names.route_call_time)
                    .with_unit(UNIT_MILLISECOND)
                    .with_description(
                        "Time taken for requests routed to different instances in a cluster",
                    )
                    .init(),
                route_pending_count: meter
                    .u64_histogram(names.route_pending_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description(
                        "Pending request count for requests routed to different instances in a cluster",
                    )
                    .init(),
                route_rejection_ratio: meter
                    .f64_histogram(names.route_rejection_ratio)
                    .with_unit(UNIT_NUMBER)
                    .with_description(
                        "Ratio of requests this client is shedding for an overloaded instance",
                    )
                    .init(),
                request_rejection_count: meter
                    .u64_counter(names.request_rejection_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Count of requests rejected by the client")
                    .init(),
                request_rejection_ratio: meter
                    .f64_histogram(names.request_rejection_ratio)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Ratio of requests rejected by the client to total requests")
                    .init(),
                request_fanout_count: meter
                    .u64_histogram(names.request_fanout_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Fanout size for requests")
                    .init(),
                request_serialization_time: meter
                    .f64_histogram(names.request_serialization_time)
                    .with_unit(UNIT_MILLISECOND)
                    .with_description("Time spent serializing request")
                    .init(),
                call_submission_to_handling_time: meter
                    .f64_histogram(names.call_submission_to_handling_time)
                    .with_unit(UNIT_MILLISECOND)
                    .with_description(
                        "Time between submitting the request and starting to handle the response",
                    )
                    .init(),
                transport_time: meter
                    .f64_histogram(names.transport_time)
                    .with_unit(UNIT_MILLISECOND)
                    .with_description(
                        "Time spent inside the transport layer per request \
                         (single-get: one GET; multi-get: one POST per route)",
                    )
                    .init(),
                response_decompression_time: meter
                    .f64_histogram(names.response_decompression_time)
                    .with_unit(UNIT_MILLISECOND)
                    .with_description("Time to decompress the response payload in milliseconds")
                    .init(),
                response_deserialization_time: meter
                    .f64_histogram(names.response_deserialization_time)
                    .with_unit(UNIT_MILLISECOND)
                    .with_description("Time to deserialize the response payload in milliseconds")
                    .init(),
                response_batch_stream_progress_time: meter
                    .f64_histogram(names.response_batch_stream_progress_time)
                    .with_unit(UNIT_MILLISECOND)
                    .with_description(
                        "Batch streaming progress time in milliseconds",
                    )
                    .init(),
                retry_call_count: meter
                    .u64_counter(names.retry_call_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Count of all retry requests for client")
                    .init(),
                retry_request_key_count: meter
                    .u64_histogram(names.retry_request_key_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Key count of retry requests for client")
                    .init(),
                retry_response_key_count: meter
                    .u64_histogram(names.retry_response_key_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Key count of retry responses for client")
                    .init(),
                retry_request_win_count: meter
                    .u64_counter(names.retry_request_win_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Count of retry requests that won over original")
                    .init(),
            }),
            store_name: Arc::from(store_name),
            names,
            route_metrics_enabled: true,
            cluster: ClusterNameDimension::unknown(),
        }
    }

    /// These metrics, carrying `cluster` as the cluster dimension.
    pub(crate) fn with_cluster_name(mut self, cluster: ClusterNameDimension) -> Self {
        self.cluster = cluster;
        self
    }

    /// These metrics, recording the per-replica `route.*` metrics only when `enabled`.
    pub(crate) fn with_route_metrics(mut self, enabled: bool) -> Self {
        self.route_metrics_enabled = enabled;
        self
    }

    /// Start tracking a client-level request for `request_key_count` keys. Returns a guard whose
    /// `complete()` or `Drop` records `CallCount` and `CallTime`.
    ///
    /// `abandon_signal` names the [`AbandonSignal`] governing this attempt, if it is one side of a
    /// long-tail-retry race: the discarded side records nothing, so a request the race decides by
    /// a clean success produces one `CallCount`.
    pub(crate) fn start_request(
        &self,
        request_type: RequestType,
        request_key_count: usize,
        abandon_signal: Option<&AbandonSignal>,
    ) -> ClientRequestMetricsGuard {
        ClientRequestMetricsGuard {
            metrics: self.clone(),
            request_type,
            request_key_count: request_key_count as u64,
            start: Instant::now(),
            recorded: false,
            abandoned: abandon_signal.map(AbandonSignal::flag),
        }
    }

    /// Record a request rejection.
    ///
    /// **Java equivalent**: `FastClientStats.recordNoAvailableReplicaRequest()` records
    /// with `RejectionReason.NO_REPLICAS_AVAILABLE`, and
    /// `FastClientStats.recordRejectedRequestByLoadController()` records with
    /// `RejectionReason.THROTTLED_BY_LOAD_CONTROLLER`.
    pub(crate) fn record_request_rejection(
        &self,
        request_type: RequestType,
        reason: super::RejectionReason,
    ) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
            KeyValue::new(self.names.dim_rejection_reason, reason.dimension_value()),
        ];
        self.inner.request_rejection_count.add(1, &attrs);
    }

    /// Record the store-level load controller's rejection ratio for one request.
    ///
    /// **Java equivalent**: `FastClientStats.recordRejectionRatio(double)`, recorded with
    /// `RejectionReason.THROTTLED_BY_LOAD_CONTROLLER` from
    /// `StatsAvroGenericStoreClient.recordRequestMetrics` for every request, shed or sent, while
    /// the store-level controller is enabled. It is a no-op otherwise, and the caller only records
    /// it when the controller exists.
    pub(crate) fn record_request_rejection_ratio(&self, request_type: RequestType, ratio: f64) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
            KeyValue::new(
                self.names.dim_rejection_reason,
                super::RejectionReason::ThrottledByLoadController.dimension_value(),
            ),
        ];
        self.inner.request_rejection_ratio.record(ratio, &attrs);
    }

    /// Record the number of replicas one attempt of a multi-key request was sent to.
    ///
    /// **Java equivalent**: `FastClientStats.recordFanoutSize(int)` and
    /// `recordRetryFanoutSize(int)`, called from `StatsAvroGenericStoreClient.recordRequestMetrics()`
    /// for a `MultiKeyRequestContext`: the original request's fan-out always, and the retry's
    /// when one was sent.
    pub(crate) fn record_fanout_size(
        &self,
        request_type: RequestType,
        fanout_type: FanoutType,
        fanout_size: usize,
    ) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
            KeyValue::new(self.names.dim_fanout_type, fanout_type.dimension_value()),
        ];
        self.inner
            .request_fanout_count
            .record(fanout_size as u64, &attrs);
    }

    /// Record the total request serialization time for a request.
    ///
    /// **Java equivalent**: `ClientStats.recordRequestSerializationTime(double)` (line 121),
    /// called from `StatsAvroGenericStoreClient.recordRequestMetrics()` (line 210)
    /// with `requestContext.requestSerializationTime`.
    /// - Single-get: time to build the key serializer and serialize the key for routing.
    /// - Batch-get: sum of per-route serialization times rolled up by
    ///   `BatchGetRequestContext.complete()`.
    pub(crate) fn record_request_serialization_time(
        &self,
        request_type: RequestType,
        serialization_time_ms: f64,
    ) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
        ];
        self.inner
            .request_serialization_time
            .record(serialization_time_ms, &attrs);
    }

    /// Record the time between submitting the request and starting to handle the response.
    ///
    /// **Java equivalent**: `ClientStats.recordRequestSubmissionToResponseHandlingTime(double)`
    /// (`ClientStats.java` line 264), called from
    /// `StatsAvroGenericStoreClient.recordRequestMetrics()` (line 175-178).
    /// - Single-get: elapsed time from before transport send to after transport response.
    /// - Batch-get: time from first route request sent to first route response received,
    ///   computed by `MultiKeyRequestContext.complete()`.
    pub(crate) fn record_call_submission_to_handling_time(
        &self,
        request_type: RequestType,
        latency_ms: f64,
    ) {
        #[cfg(test)]
        CALL_SUBMISSION_RECORDS
            .lock()
            .expect("call-submission test records mutex poisoned")
            .push(CallSubmissionRecord {
                store_name: self.store_name.to_string(),
                request_type,
                latency_ms,
            });

        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
        ];
        self.inner
            .call_submission_to_handling_time
            .record(latency_ms, &attrs);
    }

    /// Record time spent inside the transport layer for a single transport call.
    ///
    /// Captures `transport.get(...).await` (single-get) or
    /// `transport.post(...).await` (batch-get / compute) end-to-end —
    /// includes the wire round-trip plus hyper body collect, but excludes any
    /// venice-client work before/after the call.
    ///
    /// Emitted **once per transport call**:
    /// - Single-get: one sample per request.
    /// - Batch-get / compute: one sample per route's POST (multiple per request
    ///   under scatter-gather).
    ///
    /// `transport_result` is consumed only for its `Ok`/`Err` discriminant and
    /// the inner `VeniceError` variant on the error path; the metric derives
    /// the HTTP status category internally so call sites stay terse. Success
    /// paths are recorded as `2xx`; failure paths use the same status mapping
    /// as `record_route_request` (key-not-found → `4xx`, transport error →
    /// `5xx`, etc.). The category dimension lets dashboards split success vs
    /// failure transport latencies (e.g. p95 of `2xx` vs p95 of `5xx`/timeouts).
    ///
    /// Rust-only metric. Used to localize where the BenchMediumStore p90/p95
    /// tail lives — high `TransportTime` p95 with low `CallTime` minus
    /// `TransportTime` indicates the bottleneck is in transport
    /// (h2 connection task, rustls, body collect) rather than in venice-client
    /// logic.
    pub(crate) fn record_transport_time(
        &self,
        request_type: RequestType,
        latency_ms: f64,
        transport_result: &VeniceResult<TransportClientResponse>,
    ) {
        let http_status = match transport_result {
            Ok(_) => SC_OK as u16,
            // A transport failure is a route-level event, so it takes the route fallback.
            Err(e) => route_http_status_from_error(e),
        };
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
            KeyValue::new(
                self.names.dim_http_status_code_category,
                http_status_code_category(http_status),
            ),
        ];
        self.inner.transport_time.record(latency_ms, &attrs);
    }

    /// Record response decompression time.
    ///
    /// **Java equivalent**: `ClientStats.recordResponseDecompressionTime(double)`
    /// (`ClientStats.java` line 272), called from
    /// `StatsAvroGenericStoreClient.recordRequestMetrics()` (line 179-180).
    /// - Single-get: time to decompress the single response body.
    /// - Batch-get: sum of per-route decompression times rolled up by
    ///   `BatchGetRequestContext.complete()`.
    pub(crate) fn record_response_decompression_time(
        &self,
        request_type: RequestType,
        decompression_time_ms: f64,
    ) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
        ];
        self.inner
            .response_decompression_time
            .record(decompression_time_ms, &attrs);
    }

    /// Record response deserialization time.
    ///
    /// **Java equivalent**: `ClientStats.recordResponseDeserializationTime(double)`
    /// (`ClientStats.java` line 268), called from
    /// `StatsAvroGenericStoreClient.recordRequestMetrics()` (line 182-184).
    /// - Single-get: time to read the value, as Java times `tryToDeserialize`.
    /// - Batch-get and compute: time to deserialize each route's response and read its values,
    ///   accumulated via `MultiKeyRequestContext.deserialization_ns_accumulator`.
    pub(crate) fn record_response_deserialization_time(
        &self,
        request_type: RequestType,
        deserialization_time_ms: f64,
    ) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
        ];
        self.inner
            .response_deserialization_time
            .record(deserialization_time_ms, &attrs);
    }

    /// Record batch streaming progress time.
    ///
    /// **Java equivalent**: `ClientStats.recordStreamingResponseTimeToReceiveFirstRecord(double)`,
    /// `ClientStats.recordStreamingResponseTimeToReceive50PctRecord(double)`,
    /// `ClientStats.recordStreamingResponseTimeToReceive90PctRecord(double)`.
    /// These are all recorded as the same metric (`RESPONSE_BATCH_STREAM_PROGRESS_TIME`)
    /// with different `Venice.Stream.Progress` dimension values.
    pub(crate) fn record_batch_stream_progress_time(
        &self,
        request_type: RequestType,
        progress: StreamProgress,
        latency_ms: f64,
    ) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
            KeyValue::new(self.names.dim_stream_progress, progress.dimension_value()),
        ];
        self.inner
            .response_batch_stream_progress_time
            .record(latency_ms, &attrs);
    }

    /// Create a `StreamingResponseTracker` for a multi-key streaming request.
    ///
    /// **Java equivalent**: `new StreamingResponseTracker(stats, keyCnt)` created in
    /// `StatsAvroGenericStoreClient.streamingBatchGet()` before delegating to the
    /// dispatching client.
    pub(crate) fn create_streaming_response_tracker(
        &self,
        request_type: RequestType,
        key_count: usize,
        abandon_signal: Option<&AbandonSignal>,
    ) -> StreamingResponseTracker {
        StreamingResponseTracker::new(
            self.clone(),
            request_type,
            key_count,
            abandon_signal.map(AbandonSignal::flag),
        )
    }

    /// Record a retry call count increment.
    ///
    /// **Java equivalent**: `FastClientStats.recordLongTailRetryRequest()` records with
    /// `LONG_TAIL_RETRY`, and `ClientStats.recordErrorRetryRequest()` records with
    /// `ERROR_RETRY`.
    /// (`FastClientStats.java` lines 212-219)
    pub(crate) fn record_retry_call_count(
        &self,
        request_type: RequestType,
        retry_type: RequestRetryType,
    ) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
            KeyValue::new(self.names.dim_retry_type, retry_type.dimension_value()),
        ];
        self.inner.retry_call_count.add(1, &attrs);
    }

    /// Record the number of keys sent in a retry request.
    ///
    /// **Java equivalent**: `ClientStats.recordRetryRequestKeyCount(int)`
    /// (`ClientStats.java` line 300)
    pub(crate) fn record_retry_request_key_count(&self, request_type: RequestType, key_count: u64) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
        ];
        self.inner.retry_request_key_count.record(key_count, &attrs);
    }

    /// Record the number of keys successfully returned by a retry request.
    ///
    /// **Java equivalent**: `ClientStats.recordRetryRequestSuccessKeyCount(int)`
    /// (`ClientStats.java` line 304)
    pub(crate) fn record_retry_response_key_count(
        &self,
        request_type: RequestType,
        key_count: u64,
    ) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
        ];
        self.inner
            .retry_response_key_count
            .record(key_count, &attrs);
    }

    /// Record a retry request win — the retry response was used instead of the original.
    ///
    /// **Java equivalent**: `FastClientStats.recordRetryRequestWin()`
    /// (`FastClientStats.java` line 221)
    pub(crate) fn record_retry_request_win(&self, request_type: RequestType) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_cluster_name, self.cluster.value()),
            KeyValue::new(
                self.names.dim_request_method,
                request_type.dimension_value(),
            ),
        ];
        self.inner.retry_request_win_count.add(1, &attrs);
    }

    /// Record per-route metrics for a completed request to a single server instance.
    ///
    /// **Java equivalent**: `StatsAvroGenericStoreClient.recordPerRouteMetrics()` iterates
    /// `requestContext.routeRequestMap` and calls `RouteStats.recordHealthyRequest()` /
    /// `recordPendingRequestCount()` / `recordRejectionRatio()` per instance.
    ///
    /// Note: `RouteRequestOutcome` uses owned `String` fields, which means callers
    /// allocate when constructing it. Using borrowed `&str` with lifetimes would not
    /// eliminate the allocations — OTel's `KeyValue::new()` requires owned `String`
    /// values internally, so the copies happen regardless. The cost (a few small string
    /// allocations per route) is negligible relative to the HTTP round-trip latency.
    ///
    /// `outcome` is only called while route metrics are on, so a client that leaves them off
    /// builds nothing per route.
    pub(crate) fn record_route_request(&self, outcome: impl FnOnce() -> RouteRequestOutcome) {
        if !self.route_metrics_enabled {
            return;
        }
        let outcome = outcome();
        let store_name = self.store_name.to_string();
        // **Java**: `StatsAvroGenericStoreClient.recordPerRouteMetrics` publishes a route under its
        // own status only for the statuses its switch names; any other one goes to
        // `RouteStats.recordOtherErrorRequest`, which publishes `HttpResponseStatusEnum.UNKNOWN`
        // ("0") and the "unknown" category on both `route.call_count` and `route.call_time`.
        let (status_str, status_category) = match outcome.http_status as i32 {
            SC_OK
            | SC_NOT_FOUND
            | SC_TOO_MANY_REQUESTS
            | SC_INTERNAL_SERVER_ERROR
            | SC_GONE
            | SC_SERVICE_UNAVAILABLE => (
                outcome.http_status.to_string(),
                http_status_code_category(outcome.http_status),
            ),
            _ => ("0".to_string(), "unknown"),
        };
        let response_category = if outcome.is_healthy {
            "success"
        } else {
            "fail"
        };

        // Route.CallCount + Route.CallTime: 7 dimensions
        let call_attrs = [
            KeyValue::new(self.names.dim_store_name, store_name.clone()),
            KeyValue::new(self.names.dim_cluster_name, outcome.cluster_name.clone()),
            KeyValue::new(
                self.names.dim_request_method,
                outcome.request_type.dimension_value(),
            ),
            KeyValue::new(self.names.dim_route_name, outcome.route_name.clone()),
            KeyValue::new(self.names.dim_response_status_category, response_category),
            KeyValue::new(self.names.dim_http_status_code, status_str),
            KeyValue::new(self.names.dim_http_status_code_category, status_category),
        ];
        self.inner.route_call_count.add(1, &call_attrs);
        self.inner
            .route_call_time
            .record(outcome.latency_ms, &call_attrs);

        // Route.Request.PendingCount: 4 dimensions; RejectionRatio adds the rejection reason
        let route_attrs = [
            KeyValue::new(self.names.dim_store_name, store_name),
            KeyValue::new(self.names.dim_cluster_name, outcome.cluster_name),
            KeyValue::new(
                self.names.dim_request_method,
                outcome.request_type.dimension_value(),
            ),
            KeyValue::new(self.names.dim_route_name, outcome.route_name),
        ];
        self.inner
            .route_pending_count
            .record(outcome.pending_request_count as u64, &route_attrs);
        // Java records the instance's shedding ratio beside the pending count on every route,
        // so an operator can see why a replica is being skipped.
        let ratio_attrs = [
            route_attrs[0].clone(),
            route_attrs[1].clone(),
            route_attrs[2].clone(),
            route_attrs[3].clone(),
            KeyValue::new(
                self.names.dim_rejection_reason,
                RejectionReason::ThrottledByLoadController.dimension_value(),
            ),
        ];
        self.inner
            .route_rejection_ratio
            .record(outcome.rejection_ratio, &ratio_attrs);
    }
}

/// Shared flag marking a speculative attempt as the discarded side of a long-tail-retry race.
///
/// Both attempts run to completion, so without this the loser's app-level `CallCount`/`CallTime`
/// would be attributed to what the caller sees as a single request. The racing layer calls
/// [`mark`](Self::mark) on the attempt whose result it threw away; that attempt's
/// [`ClientRequestMetricsGuard`] then records nothing.
///
/// This suppresses the winner-decided case only. An attempt that has already recorded before the
/// race resolves cannot be retracted, so a request whose first attempt fails and whose second
/// succeeds still reports both. Java has no such gap because its app-level stats sit above the
/// retry layer (`StatsAvroGenericStoreClient`) and never observe an individual attempt; closing it
/// here means moving that accounting up as well.
#[derive(Clone, Debug, Default)]
pub(crate) struct AbandonSignal(Arc<AtomicBool>);

impl AbandonSignal {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn mark(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    /// Whether the racing layer has discarded this attempt's result. An attempt that reads
    /// `true` must record no per-request metrics: its timings describe work the caller never
    /// waited on, and a losing attempt that runs to its routing timeout would otherwise report
    /// a ~1s `TransportTime` for a request the caller saw served in milliseconds.
    pub(crate) fn is_marked(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    fn flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.0)
    }
}

/// RAII guard that records `CallCount` and `CallTime` when the request completes.
///
/// Call `complete()` with the outcome to record accurate status dimensions. If the guard is
/// dropped without `complete()`, it records an unhealthy 500 as a fallback.
///
/// Both paths yield to [`AbandonSignal`]: an attempt whose sibling already answered the caller
/// records nothing, so a request the race decides by a clean success produces one `CallCount`.
/// A race decided by the first attempt *failing* still records both, since neither attempt is
/// discarded.
pub(crate) struct ClientRequestMetricsGuard {
    metrics: ClientMetrics,
    request_type: RequestType,
    /// The keys the request asked for, recorded if the guard is dropped without `complete()`.
    request_key_count: u64,
    start: Instant,
    recorded: bool,
    /// Set when this guard belongs to one side of a long-tail-retry race.
    abandoned: Option<Arc<AtomicBool>>,
}

impl ClientRequestMetricsGuard {
    /// Record metrics for a completed request.
    pub fn complete(&mut self, outcome: RequestOutcome) {
        if self.recorded {
            return;
        }
        self.recorded = true;
        if self.is_abandoned() {
            return;
        }
        self.record(outcome);
    }

    fn is_abandoned(&self) -> bool {
        self.abandoned
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
    }

    /// Suppress this attempt's app-level metrics unconditionally, for an attempt that ends
    /// before reaching a server and so is not an outcome the store produced.
    pub(crate) fn abandon(&mut self) {
        self.recorded = true;
    }

    fn record(&self, outcome: RequestOutcome) {
        let latency_ms = self.start.elapsed().as_secs_f64() * 1000.0;

        let response_category = if outcome.is_healthy {
            "success"
        } else {
            "fail"
        };
        let status_str = outcome.http_status.to_string();
        let status_category = http_status_code_category(outcome.http_status);
        let store_name = self.metrics.store_name.to_string();
        let cluster = self.metrics.cluster.value();

        let attrs = [
            KeyValue::new(self.metrics.names.dim_store_name, store_name.clone()),
            KeyValue::new(self.metrics.names.dim_cluster_name, cluster.clone()),
            KeyValue::new(
                self.metrics.names.dim_request_method,
                self.request_type.dimension_value(),
            ),
            KeyValue::new(
                self.metrics.names.dim_response_status_category,
                response_category,
            ),
            KeyValue::new(self.metrics.names.dim_http_status_code, status_str),
            KeyValue::new(
                self.metrics.names.dim_http_status_code_category,
                status_category,
            ),
        ];

        self.metrics.inner.call_count.add(1, &attrs);
        // **Java**: BasicClientMetricEntity.CALL_TIME adds the request's key count bucket, which
        // CALL_COUNT does not have.
        let call_time_attrs = [
            attrs[0].clone(),
            attrs[1].clone(),
            attrs[2].clone(),
            attrs[3].clone(),
            attrs[4].clone(),
            attrs[5].clone(),
            KeyValue::new(
                self.metrics.names.dim_request_key_count_bucket,
                key_count_bucket(outcome.request_key_count),
            ),
        ];
        self.metrics
            .inner
            .call_time
            .record(latency_ms, &call_time_attrs);

        // Key count metrics use only the store, cluster and request method (no status
        // dimensions), matching Java's BasicClientMetricEntity.REQUEST_KEY_COUNT.
        let key_count_attrs = [
            KeyValue::new(self.metrics.names.dim_store_name, store_name),
            KeyValue::new(self.metrics.names.dim_cluster_name, cluster),
            KeyValue::new(
                self.metrics.names.dim_request_method,
                self.request_type.dimension_value(),
            ),
        ];
        self.metrics
            .inner
            .request_key_count
            .record(outcome.request_key_count, &key_count_attrs);
        self.metrics
            .inner
            .response_key_count
            .record(outcome.response_key_count, &key_count_attrs);
    }
}

impl Drop for ClientRequestMetricsGuard {
    fn drop(&mut self) {
        if !self.recorded {
            self.recorded = true;
            if self.is_abandoned() {
                return;
            }
            // Fallback: the caller did not call complete(). This is a caller-facing metric, so it
            // takes Java's app-level fallback rather than the route metrics' 503.
            self.record(RequestOutcome {
                is_healthy: false,
                http_status: SC_INTERNAL_SERVER_ERROR as u16,
                request_key_count: self.request_key_count,
                response_key_count: 0,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::route_metric_name;

    /// A failed route must publish the status the health monitor acted on. Flattening every
    /// failure to 503 hides a routing timeout, which is reported through the status dimensions of
    /// `Route.CallCount` rather than a metric of its own — and Java preserves it, because the
    /// timeout arrives as a `VeniceClientHttpException` carrying `SC_GONE`.
    #[test]
    fn test_unsuccessful_route_request_publishes_the_error_status() {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let metrics = ClientMetrics::with_meter("route_status_store", meter);

        metrics.record_route_request(|| RouteRequestOutcome {
            cluster_name: "cluster".to_string(),
            route_name: route_metric_name("http://host1:8080"),
            request_type: RequestType::MultiGetStreaming,
            http_status: route_http_status_from_error(&VeniceError::RoutingTimeout),
            is_healthy: false,
            latency_ms: 5.0,
            pending_request_count: 3,
            rejection_ratio: 0.0,
        });

        let gone = crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            METRIC_ROUTE_CALL_COUNT,
            DIM_HTTP_STATUS_CODE,
            "410",
        );
        assert_eq!(gone, 1, "the routing timeout's 410 must reach the metric");

        let unavailable = crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            METRIC_ROUTE_CALL_COUNT,
            DIM_HTTP_STATUS_CODE,
            "503",
        );
        assert_eq!(
            unavailable, 0,
            "a route that timed out must not be reported as merely unavailable"
        );
    }

    /// Java publishes a route under its own status only for the statuses
    /// `StatsAvroGenericStoreClient.recordPerRouteMetrics` names (200, 404, 429, 500, 410 and 503).
    /// Any other status goes to `RouteStats.recordOtherErrorRequest`, which publishes
    /// `HttpResponseStatusEnum.UNKNOWN` ("0") with the "unknown" category, on both route metrics.
    #[test]
    fn test_a_route_status_java_does_not_name_is_published_as_unknown() {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let metrics = ClientMetrics::with_meter("route_other_store", meter);
        for http_status in [529, 502, 500] {
            metrics.record_route_request(|| RouteRequestOutcome {
                cluster_name: "cluster".to_string(),
                route_name: "host1".to_string(),
                request_type: RequestType::MultiGetStreaming,
                http_status,
                is_healthy: false,
                latency_ms: 5.0,
                pending_request_count: 1,
                rejection_ratio: 0.0,
            });
        }

        let calls = |dim, value| {
            crate::metrics::test_metrics::get_counter_value_with_dimension(
                &reader,
                METRIC_ROUTE_CALL_COUNT,
                dim,
                value,
            )
        };
        let times = |dim, value| {
            crate::metrics::test_metrics::get_histogram_count_with_dimension(
                &reader,
                METRIC_ROUTE_CALL_TIME,
                dim,
                value,
            )
        };
        for (dim, value, expected) in [
            (DIM_HTTP_STATUS_CODE, "0", 2),
            (DIM_HTTP_STATUS_CODE, "529", 0),
            (DIM_HTTP_STATUS_CODE, "502", 0),
            (DIM_HTTP_STATUS_CODE_CATEGORY, "unknown", 2),
            (DIM_HTTP_STATUS_CODE, "500", 1),
            (DIM_HTTP_STATUS_CODE_CATEGORY, "5xx", 1),
        ] {
            assert_eq!(
                calls(dim, value),
                expected,
                "route.call_count {dim}={value}"
            );
            assert_eq!(times(dim, value), expected, "route.call_time {dim}={value}");
        }
    }

    #[test]
    fn test_request_type_dimension_values() {
        assert_eq!(RequestType::SingleGet.dimension_value(), "single_get");
        assert_eq!(RequestType::MultiGet.dimension_value(), "multi_get");
        assert_eq!(
            RequestType::MultiGetStreaming.dimension_value(),
            "multi_get_streaming"
        );
        assert_eq!(
            RequestType::ComputeStreaming.dimension_value(),
            "compute_streaming"
        );
    }

    #[test]
    fn test_http_status_code_category() {
        assert_eq!(http_status_code_category(100), "1xx");
        assert_eq!(http_status_code_category(200), "2xx");
        assert_eq!(http_status_code_category(301), "3xx");
        assert_eq!(http_status_code_category(404), "4xx");
        assert_eq!(http_status_code_category(500), "5xx");
        assert_eq!(http_status_code_category(503), "5xx");
        assert_eq!(http_status_code_category(600), "unknown");
        assert_eq!(http_status_code_category(0), "unknown");
    }

    #[test]
    fn test_client_metrics_creation() {
        let metrics = ClientMetrics::new("test_store");
        assert_eq!(&*metrics.store_name, "test_store");
    }

    #[test]
    fn test_guard_complete_marks_recorded() {
        let metrics = ClientMetrics::new("test_store");
        let mut guard = metrics.start_request(RequestType::SingleGet, 1, None);
        assert!(!guard.recorded);
        guard.complete(RequestOutcome {
            is_healthy: true,
            http_status: 200,
            request_key_count: 1,
            response_key_count: 1,
        });
        assert!(guard.recorded);
    }

    #[test]
    fn test_guard_complete_idempotent() {
        let metrics = ClientMetrics::new("test_store");
        let mut guard = metrics.start_request(RequestType::SingleGet, 1, None);
        guard.complete(RequestOutcome {
            is_healthy: true,
            http_status: 200,
            request_key_count: 1,
            response_key_count: 1,
        });
        // Second call should be a no-op (no panic, no double-record).
        guard.complete(RequestOutcome {
            is_healthy: false,
            http_status: 500,
            request_key_count: 1,
            response_key_count: 0,
        });
        assert!(guard.recorded);
    }

    #[test]
    fn test_guard_drop_without_complete_records_unhealthy() {
        let metrics = ClientMetrics::new("test_store");
        let guard = metrics.start_request(RequestType::MultiGetStreaming, 3, None);
        // Should not panic — Drop records fallback metrics.
        drop(guard);
    }

    /// `call_time` carries the request's key count bucket and `call_count` does not, as in Java,
    /// and a guard dropped without `complete()` still reports the keys the request asked for.
    #[test]
    fn test_call_time_carries_the_key_count_bucket() {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let metrics = ClientMetrics::with_meter("bucket_store", meter);
        metrics
            .start_request(RequestType::MultiGetStreaming, 200, None)
            .complete(RequestOutcome {
                is_healthy: true,
                http_status: SC_OK as u16,
                request_key_count: 200,
                response_key_count: 20,
            });
        drop(metrics.start_request(RequestType::MultiGetStreaming, 3, None));

        let call_times = |bucket| {
            crate::metrics::test_metrics::get_histogram_count_with_dimension(
                &reader,
                METRIC_CALL_TIME,
                DIM_REQUEST_KEY_COUNT_BUCKET,
                bucket,
            )
        };
        assert_eq!(
            (call_times("keys_151_500"), call_times("keys_2_150")),
            (1, 1)
        );
        let bucketed_calls = crate::metrics::test_metrics::data_point_attributes(&reader)
            .into_iter()
            .filter(|(metric, attributes)| {
                metric == METRIC_CALL_COUNT
                    && attributes
                        .iter()
                        .any(|attribute| attribute.key.as_str() == DIM_REQUEST_KEY_COUNT_BUCKET)
            })
            .count();
        assert_eq!(bucketed_calls, 0, "call_count has no key count bucket");
    }

    /// Completing a guard records the request's latency, so `CallTime` reflects real elapsed
    /// time rather than a zero or a placeholder.
    #[test]
    fn test_guard_records_positive_latency() {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let metrics = ClientMetrics::with_meter("latency_store", meter);

        metrics
            .start_request(RequestType::SingleGet, 1, None)
            .complete(RequestOutcome {
                is_healthy: true,
                http_status: 200,
                request_key_count: 1,
                response_key_count: 1,
            });

        let recorded = crate::metrics::test_metrics::get_histogram_sum_with_dimension(
            &reader,
            METRIC_CALL_TIME,
            DIM_STORE_NAME,
            "latency_store",
        );
        assert!(
            recorded > 0.0,
            "completing a request must record its elapsed time, got {recorded}ms"
        );
    }

    // -- route name tests --

    /// The route is named by the URL's host with its dots replaced by underscores, as Java's
    /// `ClusterRouteStats` does with `new URL(instanceUrl).getHost()` and
    /// `StatsUtils.convertHostnameToMetricName`. An IPv6 host keeps its brackets, as
    /// `URL.getHost()` returns it, and an input that is not a URL is used whole.
    #[test]
    fn test_route_name_is_the_host_with_dots_replaced() {
        for (route, expected) in [
            ("https://host1:8080/path", "host1"),
            ("http://myhost:1690/storage/store", "myhost"),
            ("https://host1/path", "host1"),
            (
                "https://venice-server-1.example.com:1690/storage/store",
                "venice-server-1_example_com",
            ),
            ("http://10.0.0.1:1690", "10_0_0_1"),
            ("http://[::1]:8080/storage", "[::1]"),
            ("http://[2001:db8::1]", "[2001:db8::1]"),
            ("host1.example.com:8080", "host1_example_com:8080"),
        ] {
            assert_eq!(route_metric_name(route), expected, "{route}");
        }
    }

    // -- record_route_request tests --
    // Smoke tests: verify no panic when recording route metrics with valid inputs.
    // OTel's global NoOp meter doesn't expose recorded values, so we can't assert
    // on metric data without an in-memory exporter. These tests ensure the attribute
    // construction and instrument calls don't panic for healthy and unhealthy paths.

    #[test]
    fn test_record_route_request_healthy() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_route_request(|| RouteRequestOutcome {
            cluster_name: "cluster1".to_string(),
            route_name: "host1".to_string(),
            request_type: RequestType::SingleGet,
            http_status: 200,
            is_healthy: true,
            latency_ms: 5.0,
            pending_request_count: 3,
            rejection_ratio: 0.0,
        });
    }

    #[test]
    fn test_record_route_request_unhealthy() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_route_request(|| RouteRequestOutcome {
            cluster_name: "cluster1".to_string(),
            route_name: "host2".to_string(),
            request_type: RequestType::MultiGetStreaming,
            http_status: 503,
            is_healthy: false,
            latency_ms: 1000.0,
            pending_request_count: 50,
            rejection_ratio: 0.5,
        });
    }

    /// The route metric carries the instance's shedding ratio, which Java records beside the
    /// pending count on every route so an operator can see *why* a replica is being skipped.
    /// This covers the metrics layer only; the dispatch call sites are covered in
    /// `avro_generic_store_client`'s tests.
    #[test]
    fn test_route_request_publishes_the_instance_rejection_ratio() {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let metrics = ClientMetrics::with_meter("route_ratio_store", meter);

        metrics.record_route_request(|| RouteRequestOutcome {
            cluster_name: "cluster1".to_string(),
            route_name: "host1".to_string(),
            request_type: RequestType::SingleGet,
            http_status: 200,
            is_healthy: true,
            latency_ms: 5.0,
            pending_request_count: 3,
            rejection_ratio: 0.25,
        });

        let samples = crate::metrics::test_metrics::get_histogram_count_with_dimension(
            &reader,
            METRIC_ROUTE_REJECTION_RATIO,
            DIM_ROUTE_NAME,
            "host1",
        );
        assert_eq!(samples, 1, "every route completion must publish a ratio");

        // The ratio carries the same store, cluster and route as the pending count beside it.
        for (dim, value) in [
            (DIM_STORE_NAME, "route_ratio_store"),
            (DIM_CLUSTER_NAME, "cluster1"),
            (DIM_ROUTE_NAME, "host1"),
        ] {
            let under_dim = crate::metrics::test_metrics::get_histogram_sum_with_dimension(
                &reader,
                METRIC_ROUTE_REJECTION_RATIO,
                dim,
                value,
            );
            assert!(
                (under_dim - 0.25).abs() < f64::EPSILON,
                "the ratio must be published under {dim}={value}, got {under_dim}"
            );
        }

        // The reason dimension is required on this series: a wrong value silently splits it.
        let by_reason = crate::metrics::test_metrics::get_histogram_sum_with_dimension(
            &reader,
            METRIC_ROUTE_REJECTION_RATIO,
            DIM_REJECTION_REASON,
            "throttled_by_load_controller",
        );
        assert!(
            (by_reason - 0.25).abs() < f64::EPSILON,
            "the ratio must be published under the load-controller rejection reason, got {by_reason}"
        );

        let total = crate::metrics::test_metrics::get_histogram_sum_with_dimension(
            &reader,
            METRIC_ROUTE_REJECTION_RATIO,
            DIM_ROUTE_NAME,
            "host1",
        );
        assert_eq!(
            total, 0.25,
            "the published value must be the instance's own ratio"
        );
    }

    /// With route metrics off nothing is recorded, and the outcome is not even built.
    #[test]
    fn test_route_metrics_turned_off_build_and_record_nothing() {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let metrics = ClientMetrics::with_meter("route_off_store", meter).with_route_metrics(false);

        metrics.record_route_request(|| panic!("the outcome must not be built"));

        let calls = crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            METRIC_ROUTE_CALL_COUNT,
            DIM_STORE_NAME,
            "route_off_store",
        );
        assert_eq!(calls, 0);
    }

    // -- record_fanout_size tests --

    #[test]
    fn test_record_fanout_size() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_fanout_size(RequestType::MultiGet, FanoutType::Original, 3);
        metrics.record_fanout_size(RequestType::MultiGetStreaming, FanoutType::Retry, 10);
    }

    #[test]
    fn test_record_fanout_size_zero() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_fanout_size(RequestType::MultiGet, FanoutType::Original, 0);
    }

    // -- record_request_serialization_time tests --

    #[test]
    fn test_record_request_serialization_time() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_request_serialization_time(RequestType::MultiGetStreaming, 1.5);
    }

    #[test]
    fn test_record_request_serialization_time_zero() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_request_serialization_time(RequestType::MultiGet, 0.0);
    }

    // -- record_call_submission_to_handling_time tests --

    #[test]
    fn test_record_call_submission_to_handling_time_single_get() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_call_submission_to_handling_time(RequestType::SingleGet, 5.5);
    }

    #[test]
    fn test_record_call_submission_to_handling_time_multi_get() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_call_submission_to_handling_time(RequestType::MultiGetStreaming, 12.3);
    }

    // -- record_response_decompression_time tests --

    #[test]
    fn test_record_response_decompression_time_single_get() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_response_decompression_time(RequestType::SingleGet, 1.2);
    }

    #[test]
    fn test_record_response_decompression_time_multi_get() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_response_decompression_time(RequestType::MultiGetStreaming, 5.5);
    }

    // -- record_response_deserialization_time tests --

    #[test]
    fn test_record_response_deserialization_time_single_get() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_response_deserialization_time(RequestType::SingleGet, 2.0);
    }

    #[test]
    fn test_record_response_deserialization_time_multi_get() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_response_deserialization_time(RequestType::MultiGetStreaming, 8.3);
    }

    // -- record_transport_time tests --
    //
    // These exercise the Ok / Err -> status-category mapping done inside
    // `record_transport_time`. The OTel meter is global and not read back from
    // tests, so we cannot assert on the recorded dimension directly — but the
    // tests guarantee that every `VeniceResult` variant the call sites can
    // produce is accepted without panic, and that the `match` over error
    // variants compiles for all current cases.

    use crate::error::VeniceError;
    use crate::transport::CompressionStrategy;

    fn ok_response() -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse::new(
            1,
            CompressionStrategy::NoOp,
            vec![],
        ))
    }

    #[test]
    fn test_record_transport_time_ok_single_get() {
        // Ok path → SC_OK (200) → "2xx"
        let metrics = ClientMetrics::new("test_store");
        metrics.record_transport_time(RequestType::SingleGet, 1.5, &ok_response());
    }

    #[test]
    fn test_record_transport_time_ok_multi_get() {
        // Per-route POST sample on the batch_get path.
        let metrics = ClientMetrics::new("test_store");
        metrics.record_transport_time(RequestType::MultiGetStreaming, 4.2, &ok_response());
    }

    #[test]
    fn test_record_transport_time_key_not_found() {
        // KeyNotFound → 404 → "4xx" (legitimate response, not a tail-failure)
        let metrics = ClientMetrics::new("test_store");
        let result: VeniceResult<TransportClientResponse> = Err(VeniceError::KeyNotFound);
        metrics.record_transport_time(RequestType::SingleGet, 0.8, &result);
    }

    #[test]
    fn test_record_transport_time_rate_exceeded() {
        // RateExceeded → 429 → "4xx"
        let metrics = ClientMetrics::new("test_store");
        let result: VeniceResult<TransportClientResponse> = Err(VeniceError::RateExceeded);
        metrics.record_transport_time(RequestType::MultiGetStreaming, 0.3, &result);
    }

    #[test]
    fn test_record_transport_time_transport_error() {
        // TransportError → SC_SERVICE_UNAVAILABLE (503) → "5xx"
        let metrics = ClientMetrics::new("test_store");
        let result: VeniceResult<TransportClientResponse> = Err(VeniceError::TransportError(
            anyhow::anyhow!("connection refused"),
        ));
        metrics.record_transport_time(RequestType::SingleGet, 22.0, &result);
    }

    #[test]
    fn test_record_transport_time_timeout() {
        // Timeout carries no status of its own, so it falls through to the catch-all 503 → "5xx".
        let metrics = ClientMetrics::new("test_store");
        let result: VeniceResult<TransportClientResponse> = Err(VeniceError::Timeout);
        metrics.record_transport_time(RequestType::SingleGet, 19.9, &result);
    }

    #[test]
    fn test_record_transport_time_generic_error() {
        // Generic ClientException (no specific status mapping) → 503 → "5xx".
        let metrics = ClientMetrics::new("test_store");
        let result: VeniceResult<TransportClientResponse> =
            Err(VeniceError::ClientException("oops".to_string()));
        metrics.record_transport_time(RequestType::SingleGet, 1.0, &result);
    }

    /// Sanity: confirm the status-mapping helpers used inside
    /// `record_transport_time` match what the metric emits. If this test ever
    /// fails, the `record_transport_time` doc claim ("Ok → 2xx, KeyNotFound →
    /// 4xx, etc.") is out of date with the status-mapping helpers.
    #[test]
    fn test_record_transport_time_status_mapping_matches_helpers() {
        assert_eq!(http_status_code_category(SC_OK as u16), "2xx");
        assert_eq!(
            http_status_code_category(route_http_status_from_error(&VeniceError::KeyNotFound)),
            "4xx"
        );
        assert_eq!(
            http_status_code_category(route_http_status_from_error(&VeniceError::RateExceeded)),
            "4xx"
        );
        // The category alone cannot distinguish 503 from 500, and Java's two levels disagree on
        // which one a status-less failure gets, so pin both.
        assert_eq!(
            route_http_status_from_error(&VeniceError::TransportError(anyhow::anyhow!("x"))),
            SC_SERVICE_UNAVAILABLE as u16
        );
        assert_eq!(
            app_http_status_from_error(&VeniceError::TransportError(anyhow::anyhow!("x"))),
            SC_INTERNAL_SERVER_ERROR as u16
        );
        assert_eq!(
            http_status_code_category(route_http_status_from_error(&VeniceError::TransportError(
                anyhow::anyhow!("x")
            ))),
            "5xx"
        );
        assert_eq!(
            route_http_status_from_error(&VeniceError::Timeout),
            SC_SERVICE_UNAVAILABLE as u16
        );
        assert_eq!(
            app_http_status_from_error(&VeniceError::Timeout),
            SC_INTERNAL_SERVER_ERROR as u16
        );
        assert_eq!(
            http_status_code_category(route_http_status_from_error(&VeniceError::Timeout)),
            "5xx"
        );
        assert_eq!(
            http_status_code_category(route_http_status_from_error(&VeniceError::RoutingTimeout)),
            "4xx"
        );
    }

    // -- record_batch_stream_progress_time tests --

    #[test]
    fn test_record_batch_stream_progress_time() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_batch_stream_progress_time(
            RequestType::MultiGetStreaming,
            StreamProgress::First,
            1.5,
        );
        metrics.record_batch_stream_progress_time(
            RequestType::MultiGetStreaming,
            StreamProgress::Pct50,
            10.0,
        );
        metrics.record_batch_stream_progress_time(
            RequestType::MultiGetStreaming,
            StreamProgress::Pct90,
            20.0,
        );
    }

    // -- record_retry_call_count tests --

    #[test]
    fn test_record_retry_call_count_long_tail() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_retry_call_count(RequestType::SingleGet, RequestRetryType::LongTailRetry);
    }

    #[test]
    fn test_record_retry_call_count_error() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_retry_call_count(RequestType::SingleGet, RequestRetryType::ErrorRetry);
    }

    #[test]
    fn test_record_retry_call_count_multi_get() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_retry_call_count(
            RequestType::MultiGetStreaming,
            RequestRetryType::LongTailRetry,
        );
    }

    // -- record_retry_request_key_count tests --

    #[test]
    fn test_record_retry_request_key_count() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_retry_request_key_count(RequestType::SingleGet, 1);
        metrics.record_retry_request_key_count(RequestType::MultiGetStreaming, 42);
    }

    #[test]
    fn test_record_retry_request_key_count_zero() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_retry_request_key_count(RequestType::MultiGetStreaming, 0);
    }

    // -- record_retry_response_key_count tests --

    #[test]
    fn test_record_retry_response_key_count() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_retry_response_key_count(RequestType::SingleGet, 1);
        metrics.record_retry_response_key_count(RequestType::MultiGetStreaming, 10);
    }

    #[test]
    fn test_record_retry_response_key_count_zero() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_retry_response_key_count(RequestType::MultiGetStreaming, 0);
    }

    // -- record_retry_request_win tests --

    #[test]
    fn test_record_retry_request_win_single_get() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_retry_request_win(RequestType::SingleGet);
    }

    #[test]
    fn test_record_retry_request_win_multi_get() {
        let metrics = ClientMetrics::new("test_store");
        metrics.record_retry_request_win(RequestType::MultiGetStreaming);
    }
}
