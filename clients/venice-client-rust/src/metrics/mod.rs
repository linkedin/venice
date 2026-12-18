//! OpenTelemetry metrics for Venice operations.
//!
//! ## Naming
//!
//! Metric names and attribute keys are defined in `snake_case`, as in the Java
//! client: the fast client's metric names are `venice.fast_client.` followed
//! by the metric, and attribute keys are like `venice.store.name`. They are
//! written in the format selected with
//! [`ClientConfigBuilder::metric_naming_format`](crate::config::ClientConfigBuilder::metric_naming_format)
//! (default [`MetricNamingFormat::Snake`]); see [`MetricNamingFormat`] for the
//! other formats. Attribute values are not transformed.
//!
//! The client uses the global meter provider by default, or the one set with
//! [`ClientConfigBuilder::meter_provider`](crate::config::ClientConfigBuilder::meter_provider).
//! It records into a meter named
//! [`DEFAULT_METER_NAME`] (`venice.fast_client`, the name Java gives its fast
//! client's meter) in the naming format, as Java renders it, or the one set
//! with
//! [`ClientConfigBuilder::meter_name`](crate::config::ClientConfigBuilder::meter_name).
//! Times are in `MILLISECOND` and everything else in `NUMBER`, Java's unit
//! strings.
//!
//! ## Metrics
//!
//! Names are shown in the default `snake_case` format.
//!
//! | Metric | Type | Unit | Dimensions |
//! |--------|------|------|------------|
//! | `venice.fast_client.call_count` | Counter | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.response.status_code_category`, `http.response.status_code`, `http.response.status_code_category` |
//! | `venice.fast_client.call_time` | Histogram | `MILLISECOND` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.response.status_code_category`, `http.response.status_code`, `http.response.status_code_category`, `venice.request.key_count_bucket` |
//! | `venice.fast_client.request.key_count` | Histogram | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.response.key_count` | Histogram | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.request.serialization_time` | Histogram | `MILLISECOND` | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.call_submission_to_handling_time` | Histogram | `MILLISECOND` | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.transport_time` | Histogram | `MILLISECOND` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `http.response.status_code_category` |
//! | `venice.fast_client.response.decompression_time` | Histogram | `MILLISECOND` | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.response.deserialization_time` | Histogram | `MILLISECOND` | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.response.batch_stream_progress_time` | Histogram | `MILLISECOND` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.stream.progress` |
//! | `venice.fast_client.request.fanout_count` | Histogram | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.request.fanout_type` |
//! | `venice.fast_client.request.rejection_count` | Counter | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.request.rejection_reason` |
//! | `venice.fast_client.request.rejection_ratio` | Histogram | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.request.rejection_reason` |
//! | `venice.fast_client.route.call_count` | Counter | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.route.name`, `venice.response.status_code_category`, `http.response.status_code`, `http.response.status_code_category` |
//! | `venice.fast_client.route.call_time` | Histogram | `MILLISECOND` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.route.name`, `venice.response.status_code_category`, `http.response.status_code`, `http.response.status_code_category` |
//! | `venice.fast_client.route.request.pending_count` | Histogram | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.route.name` |
//! | `venice.fast_client.route.request.rejection_ratio` | Histogram | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.route.name`, `venice.request.rejection_reason` |
//! | `venice.fast_client.retry.call_count` | Counter | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method`, `venice.request.retry_type` |
//! | `venice.fast_client.retry.request.key_count` | Histogram | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.retry.response.key_count` | Histogram | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.retry.request.win_count` | Counter | `NUMBER` | `venice.store.name`, `venice.cluster.name`, `venice.request.method` |
//! | `venice.fast_client.retry.rate_limit.target_tokens` | Gauge | `NUMBER` | `venice.store.name`, `venice.request.method`, `venice.request.retry_type` |
//! | `venice.fast_client.retry.rate_limit.remaining_tokens` | Gauge | `NUMBER` | `venice.store.name`, `venice.request.method`, `venice.request.retry_type` |
//! | `venice.fast_client.retry.rate_limit.rejection_count` | Counter | `NUMBER` | `venice.store.name`, `venice.request.method`, `venice.request.retry_type` |
//! | `venice.fast_client.store.version.current` | Gauge | `NUMBER` | `venice.store.name` |
//! | `venice.fast_client.store.version.update_failure_count` | Counter | `NUMBER` | `venice.store.name` |
//! | `venice.fast_client.metadata.staleness_duration` | Gauge | `MILLISECOND` | `venice.store.name`, `venice.cluster.name` |
//! | `venice.fast_client.instance.error_count` | Histogram | `NUMBER` | `venice.store.name`, `venice.instance.error_type` |
//! | `venice.fast_client.helix_group.count` | Histogram | `NUMBER` | `venice.store.name` |
//! | `venice.fast_client.helix_group.call_count` | Counter | `NUMBER` | `venice.store.name`, `venice.helix_group.id` |
//! | `venice.fast_client.helix_group.call_time` | Histogram | `MILLISECOND` | `venice.store.name`, `venice.helix_group.id` |
//!
//! The client records `call_count`, `call_time`, the key counts, the stream progress times and the
//! serialization, submission-to-handling, decompression and deserialization times once per read,
//! above its retry layer, as Java's `StatsAvroGenericStoreClient` does: timed from the read's
//! start, with all of its keys, the values its caller received, and the times its original
//! attempt had measured when the read completed. A single get that its retry answers counts the
//! value it returned, where Java counts its original's and so records it as a 404 with no response
//! key. `transport_time`, the time an attempt spends in the HTTP transport, has no Java
//! counterpart.
//!
//! The per-replica `route.*` metrics are off by default, as in Java;
//! [`ClientConfigBuilder::disable_route_metrics`](crate::config::ClientConfigBuilder::disable_route_metrics)
//! with `false` turns them on.
//!
//! `venice.cluster.name` is the store's Venice cluster, read when each sample is recorded, and
//! Java's `unknown_cluster` until discovery names it. The `route.*` metrics take the cluster the
//! request was routed in.
//!
//! Time spent in a [`KeyTranscoder`](crate::client::KeyTranscoder) is not
//! recorded here; it is reported to the store's
//! [`MetadataExtension`](crate::meta::MetadataExtension) instead.
//!
//! ## Histogram aggregation
//!
//! The client sets no aggregation on its histograms, so on a meter provider without views
//! they get the SDK's default explicit buckets (0, 5, 10, 25, ... milliseconds), which put
//! every read faster than 5 ms in one bucket. Java aggregates its latency and key-count
//! histograms as base-2 exponential histograms (at most 370 buckets, scale 5) when it builds
//! its own meter provider, which it does by default, and gives its other histograms no
//! buckets, only their minimum, maximum, count and sum. Views on the application's meter
//! provider do the same here:
//!
//! ```
//! use opentelemetry_sdk::metrics::{Aggregation, Instrument, SdkMeterProvider, Stream, new_view};
//! use venice_client::metrics::*;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! // Java's `MetricType.HISTOGRAM` metrics, and the client's own transport time.
//! let exponential = [
//!     METRIC_CALL_TIME,
//!     METRIC_REQUEST_KEY_COUNT,
//!     METRIC_RESPONSE_KEY_COUNT,
//!     METRIC_ROUTE_CALL_TIME,
//!     METRIC_REQUEST_SERIALIZATION_TIME,
//!     METRIC_CALL_SUBMISSION_TO_HANDLING_TIME,
//!     METRIC_TRANSPORT_TIME,
//!     METRIC_RESPONSE_DECOMPRESSION_TIME,
//!     METRIC_RESPONSE_DESERIALIZATION_TIME,
//!     METRIC_RESPONSE_BATCH_STREAM_PROGRESS_TIME,
//! ];
//! // Java's `MetricType.MIN_MAX_COUNT_SUM_AGGREGATIONS` metrics.
//! let min_max_count_sum = [
//!     METRIC_REQUEST_FANOUT_COUNT,
//!     METRIC_REQUEST_REJECTION_RATIO,
//!     METRIC_ROUTE_PENDING_COUNT,
//!     METRIC_ROUTE_REJECTION_RATIO,
//!     METRIC_INSTANCE_ERROR_COUNT,
//!     METRIC_RETRY_REQUEST_KEY_COUNT,
//!     METRIC_RETRY_RESPONSE_KEY_COUNT,
//!     METRIC_HELIX_GROUP_COUNT,
//!     METRIC_HELIX_GROUP_CALL_TIME,
//! ];
//! let mut builder = SdkMeterProvider::builder();
//! for name in exponential {
//!     let aggregation = Aggregation::Base2ExponentialHistogram {
//!         max_size: 370,
//!         max_scale: 5,
//!         record_min_max: true,
//!     };
//!     builder = builder.with_view(new_view(
//!         Instrument::new().name(name),
//!         Stream::new().aggregation(aggregation),
//!     )?);
//! }
//! for name in min_max_count_sum {
//!     let aggregation = Aggregation::ExplicitBucketHistogram {
//!         boundaries: Vec::new(),
//!         record_min_max: true,
//!     };
//!     builder = builder.with_view(new_view(
//!         Instrument::new().name(name),
//!         Stream::new().aggregation(aggregation),
//!     )?);
//! }
//! // Add the application's reader or exporter, then install the provider.
//! opentelemetry::global::set_meter_provider(builder.build());
//! # Ok(())
//! # }
//! ```
//!
//! With another [`MetricNamingFormat`], match each name as
//! [`MetricNamingFormat::transform`] renders it.

mod client_metrics;
mod cluster_metrics;
pub(crate) mod helix_group_stats;
mod naming;
mod streaming_response_tracker;
#[cfg(test)]
pub(crate) mod test_metrics;
#[cfg(any(test, feature = "test-util"))]
#[doc(hidden)]
pub mod test_util;

pub(crate) use client_metrics::AbandonSignal;
pub(crate) use client_metrics::ClientMetrics;
pub(crate) use client_metrics::ClientRequestMetricsGuard;
pub(crate) use client_metrics::OriginalProgress;
pub(crate) use client_metrics::ReadRecorder;
pub(crate) use client_metrics::RequestTimings;
#[cfg(test)]
pub(crate) use client_metrics::take_call_submission_records_for_test;
pub(crate) use cluster_metrics::ClusterMetrics;
pub use naming::{DEFAULT_METER_NAME, MetricNamingFormat};
pub(crate) use naming::{MeterFactory, MetricNames, MetricsSettings};
pub(crate) use streaming_response_tracker::StreamingResponseTracker;

use crate::client::request_context::RequestType;
use crate::error::VeniceError;
use arc_swap::ArcSwap;
use std::sync::Arc;

/// Unit of the time instruments.
///
/// **Java**: `VeniceOpenTelemetryMetricsRepository` sets `metricEntity.getUnit().name()`, the
/// `MetricUnit` constant's name, rather than a UCUM unit such as `ms`. The client uses Java's, so an
/// exporter that derives names or conversions from the unit treats Rust and Java metrics alike.
pub(crate) const UNIT_MILLISECOND: &str = "MILLISECOND";

/// Unit of every instrument that is not a time: counts, key counts, pending counts and ratios
/// (Java declares its ratios `MetricUnit.NUMBER` too). See [`UNIT_MILLISECOND`].
pub(crate) const UNIT_NUMBER: &str = "NUMBER";

// Metric names and attribute keys, in `snake_case`. Instruments and attributes
// are created with these names rendered in the configured `MetricNamingFormat`
// (see `MetricNames`).
//
// The names are the Java fast client's: Java's full metric name is
// `"venice." + ClientType.FAST_CLIENT.getMetricsPrefix() ("fast_client") + "." + metric`,
// for example `BasicClientMetricEntity.CALL_COUNT` is `venice.fast_client.call_count`,
// and attribute keys are `VeniceMetricsDimensions` (`venice.store.name`, ...).
// A metric without a Java counterpart says so where it is recorded.
//
// The constants are public (hidden) so that code embedding this client can
// check how they render.
#[doc(hidden)]
pub const METRIC_CALL_COUNT: &str = "venice.fast_client.call_count";
#[doc(hidden)]
pub const METRIC_CALL_TIME: &str = "venice.fast_client.call_time";
#[doc(hidden)]
pub const METRIC_REQUEST_KEY_COUNT: &str = "venice.fast_client.request.key_count";
#[doc(hidden)]
pub const METRIC_RESPONSE_KEY_COUNT: &str = "venice.fast_client.response.key_count";
#[doc(hidden)]
pub const METRIC_ROUTE_CALL_COUNT: &str = "venice.fast_client.route.call_count";
#[doc(hidden)]
pub const METRIC_ROUTE_CALL_TIME: &str = "venice.fast_client.route.call_time";
#[doc(hidden)]
pub const METRIC_ROUTE_PENDING_COUNT: &str = "venice.fast_client.route.request.pending_count";
/// Java: `RouteStats.recordRejectionRatio`, the per-instance counterpart to the store-level
/// `request.rejection_ratio`. Java records both.
#[doc(hidden)]
pub const METRIC_ROUTE_REJECTION_RATIO: &str = "venice.fast_client.route.request.rejection_ratio";
#[doc(hidden)]
pub const METRIC_REQUEST_REJECTION_COUNT: &str = "venice.fast_client.request.rejection_count";
/// Java: `FastClientStats.recordRejectionRatio`, the store-level load controller's ratio, recorded
/// once per request while that controller is enabled.
#[doc(hidden)]
pub const METRIC_REQUEST_REJECTION_RATIO: &str = "venice.fast_client.request.rejection_ratio";
#[doc(hidden)]
pub const METRIC_VERSION_UPDATE_FAILURE_COUNT: &str =
    "venice.fast_client.store.version.update_failure_count";
#[doc(hidden)]
pub const METRIC_VERSION_CURRENT: &str = "venice.fast_client.store.version.current";
#[doc(hidden)]
pub const METRIC_METADATA_STALENESS: &str = "venice.fast_client.metadata.staleness_duration";
#[doc(hidden)]
pub const METRIC_REQUEST_FANOUT_COUNT: &str = "venice.fast_client.request.fanout_count";
#[doc(hidden)]
pub const METRIC_INSTANCE_ERROR_COUNT: &str = "venice.fast_client.instance.error_count";
#[doc(hidden)]
pub const METRIC_REQUEST_SERIALIZATION_TIME: &str = "venice.fast_client.request.serialization_time";
#[doc(hidden)]
pub const METRIC_RETRY_CALL_COUNT: &str = "venice.fast_client.retry.call_count";
#[doc(hidden)]
pub const METRIC_RETRY_REQUEST_KEY_COUNT: &str = "venice.fast_client.retry.request.key_count";
#[doc(hidden)]
pub const METRIC_RETRY_RESPONSE_KEY_COUNT: &str = "venice.fast_client.retry.response.key_count";
#[doc(hidden)]
pub const METRIC_RETRY_REQUEST_WIN_COUNT: &str = "venice.fast_client.retry.request.win_count";
#[doc(hidden)]
pub const METRIC_CALL_SUBMISSION_TO_HANDLING_TIME: &str =
    "venice.fast_client.call_submission_to_handling_time";
#[doc(hidden)]
pub const METRIC_TRANSPORT_TIME: &str = "venice.fast_client.transport_time";
#[doc(hidden)]
pub const METRIC_RESPONSE_DECOMPRESSION_TIME: &str =
    "venice.fast_client.response.decompression_time";
#[doc(hidden)]
pub const METRIC_RESPONSE_DESERIALIZATION_TIME: &str =
    "venice.fast_client.response.deserialization_time";
#[doc(hidden)]
pub const METRIC_RESPONSE_BATCH_STREAM_PROGRESS_TIME: &str =
    "venice.fast_client.response.batch_stream_progress_time";

// Helix group metric names (Java: `RoutingMetricEntity`)
#[doc(hidden)]
pub const METRIC_HELIX_GROUP_COUNT: &str = "venice.fast_client.helix_group.count";
#[doc(hidden)]
pub const METRIC_HELIX_GROUP_CALL_COUNT: &str = "venice.fast_client.helix_group.call_count";
#[doc(hidden)]
pub const METRIC_HELIX_GROUP_CALL_TIME: &str = "venice.fast_client.helix_group.call_time";

// Retry budget metric names (Java: `RetryManagerMetricEntity`)
#[doc(hidden)]
pub const METRIC_RETRY_RATE_LIMIT_TARGET_TOKENS: &str =
    "venice.fast_client.retry.rate_limit.target_tokens";
#[doc(hidden)]
pub const METRIC_RETRY_RATE_LIMIT_REMAINING_TOKENS: &str =
    "venice.fast_client.retry.rate_limit.remaining_tokens";
#[doc(hidden)]
pub const METRIC_RETRY_RATE_LIMIT_REJECTION_COUNT: &str =
    "venice.fast_client.retry.rate_limit.rejection_count";

// Attribute keys (Java: `VeniceMetricsDimensions`)
#[doc(hidden)]
pub const DIM_STORE_NAME: &str = "venice.store.name";
#[doc(hidden)]
pub const DIM_REQUEST_METHOD: &str = "venice.request.method";
#[doc(hidden)]
pub const DIM_RESPONSE_STATUS_CATEGORY: &str = "venice.response.status_code_category";
#[doc(hidden)]
pub const DIM_HTTP_STATUS_CODE: &str = "http.response.status_code";
#[doc(hidden)]
pub const DIM_HTTP_STATUS_CODE_CATEGORY: &str = "http.response.status_code_category";
#[doc(hidden)]
pub const DIM_CLUSTER_NAME: &str = "venice.cluster.name";
#[doc(hidden)]
pub const DIM_ROUTE_NAME: &str = "venice.route.name";
#[doc(hidden)]
pub const DIM_REJECTION_REASON: &str = "venice.request.rejection_reason";
#[doc(hidden)]
pub const DIM_INSTANCE_ERROR_TYPE: &str = "venice.instance.error_type";
#[doc(hidden)]
pub const DIM_FANOUT_TYPE: &str = "venice.request.fanout_type";
#[doc(hidden)]
pub const DIM_RETRY_TYPE: &str = "venice.request.retry_type";
#[doc(hidden)]
pub const DIM_STREAM_PROGRESS: &str = "venice.stream.progress";
#[doc(hidden)]
pub const DIM_HELIX_GROUP_ID: &str = "venice.helix_group.id";
#[doc(hidden)]
pub const DIM_REQUEST_KEY_COUNT_BUCKET: &str = "venice.request.key_count_bucket";

/// The request's key count as the coarse bucket `call_time` carries.
///
/// **Java**: `VeniceRequestKeyCountBucket.fromKeyCount(int)`, as its lowercase dimension value.
pub(crate) fn key_count_bucket(key_count: u64) -> &'static str {
    match key_count {
        0 => "keys_le_0",
        1 => "keys_eq_1",
        2..=150 => "keys_2_150",
        151..=500 => "keys_151_500",
        501..=1000 => "keys_501_1000",
        1001..=2000 => "keys_1001_2000",
        2001..=5000 => "keys_2001_5000",
        _ => "keys_gt_5000",
    }
}

/// The cluster dimension's value until the client has discovered the store's cluster.
///
/// **Java**: `OpenTelemetryMetricsSetup.UNKNOWN_CLUSTER_NAME`
pub(crate) const UNKNOWN_CLUSTER_NAME: &str = "unknown_cluster";

/// The store's Venice cluster as the cluster dimension, shared with the metadata that discovers it.
///
/// Read when each sample is recorded, so the samples after a store moves carry its new cluster.
/// **Java**: `BasicClientStats.onClusterNameUpdated`, which `RequestBasedMetadata.discoverD2Service`
/// calls with the discovered cluster.
#[derive(Clone, Debug)]
pub(crate) struct ClusterNameDimension(Arc<ArcSwap<String>>);

impl ClusterNameDimension {
    /// A dimension reading `cluster`, which the metadata swaps on each discovery.
    pub(crate) fn new(cluster: Arc<ArcSwap<String>>) -> Self {
        Self(cluster)
    }

    /// A dimension no discovery updates, reporting [`UNKNOWN_CLUSTER_NAME`].
    pub(crate) fn unknown() -> Self {
        Self(Arc::new(ArcSwap::from_pointee(String::new())))
    }

    /// The cluster to record, or [`UNKNOWN_CLUSTER_NAME`] before discovery.
    pub(crate) fn value(&self) -> String {
        let cluster = self.0.load();
        if cluster.is_empty() {
            UNKNOWN_CLUSTER_NAME.to_string()
        } else {
            (**cluster).clone()
        }
    }
}

/// HTTP status codes used for health tracking and metrics dimensions.
pub(crate) const SC_OK: i32 = 200;
pub(crate) const SC_NOT_FOUND: i32 = 404;
pub(crate) const SC_GONE: i32 = 410;
pub(crate) const SC_TOO_MANY_REQUESTS: i32 = 429;
pub(crate) const SC_INTERNAL_SERVER_ERROR: i32 = 500;
pub(crate) const SC_BAD_GATEWAY: i32 = 502;
pub(crate) const SC_SERVICE_UNAVAILABLE: i32 = 503;

/// Outcome of a client-level request, used to populate status dimensions.
pub(crate) struct RequestOutcome {
    /// Whether the request succeeded (maps to `venice.response.status_code_category`).
    ///
    /// In Java, a request is "healthy" when it completes without exception. Key-not-found
    /// (HTTP 404) is still healthy — the store answered, but the key doesn't exist.
    pub is_healthy: bool,
    /// The representative HTTP status code for the overall request.
    ///
    /// - Healthy request where at least one key had a value: 200
    /// - Healthy request where no key had a value (single-get miss, multi-key request whose keys
    ///   all do not exist): 404, as Java's `BasicClientStats.getHealthyRequestHttpStatus`
    /// - Unhealthy (transport/server error): actual error code (500, 503, etc.)
    pub http_status: u16,
    /// Number of keys in the request (1 for single-get, N for batch-get).
    /// Recorded as `Request.KeyCount`.
    pub request_key_count: u64,
    /// Number of successfully returned keys. Recorded as `Response.KeyCount`.
    /// For single-get: 1 if value found, 0 if key not found or error.
    /// For batch-get: number of keys that returned a value.
    pub response_key_count: u64,
}

/// Outcome of a per-route request, used to record route-level metrics.
///
/// **Java equivalent**: data collected per instance in
/// `StatsAvroGenericStoreClient.recordPerRouteMetrics()`.
pub(crate) struct RouteRequestOutcome {
    /// Cluster name (from `requestContext.serverClusterName`).
    pub cluster_name: String,
    /// Hostname of the server instance (extracted from the route URL).
    pub route_name: String,
    /// Request type (single_get, multi_get_streaming, etc.).
    pub request_type: RequestType,
    /// HTTP status code for this route's response.
    pub http_status: u16,
    /// Whether the route request was healthy (200/404 = true, errors = false).
    pub is_healthy: bool,
    /// Latency in milliseconds from this route's request being sent to its response. Java's
    /// `recordPerRouteMetrics` instead measures from the request's first send to when the route's
    /// callback runs after the whole request completes.
    pub latency_ms: f64,
    /// Number of pending requests to this instance at completion time.
    pub pending_request_count: u32,
    /// The share of requests this client is currently shedding for this instance, from the
    /// per-instance load controller. Zero when shedding is disabled or the instance is healthy.
    pub rejection_ratio: f64,
}

/// Reason a request was rejected by the client.
///
/// Which attempt of a multi-key request a fan-out size belongs to.
///
/// **Java equivalent**: `com.linkedin.venice.stats.dimensions.RequestFanoutType`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FanoutType {
    /// The request as the caller sent it.
    Original,
    /// The long-tail retry of the keys the original had not answered.
    Retry,
}

impl FanoutType {
    /// **Java**: `RequestFanoutType.getDimensionValue()`, the lowercase constant name.
    pub fn dimension_value(&self) -> &'static str {
        match self {
            FanoutType::Original => "original",
            FanoutType::Retry => "retry",
        }
    }
}

/// **Java equivalent**: `com.linkedin.venice.stats.dimensions.RejectionReason`
#[derive(Debug, Clone, Copy)]
pub(crate) enum RejectionReason {
    /// The load controller is throttling requests to this instance.
    ThrottledByLoadController,
    /// No replicas are available to handle the request.
    NoReplicasAvailable,
}

impl RejectionReason {
    /// **Java**: `RejectionReason.getDimensionValue()`, the lowercase constant name.
    pub fn dimension_value(&self) -> &'static str {
        match self {
            RejectionReason::ThrottledByLoadController => "throttled_by_load_controller",
            RejectionReason::NoReplicasAvailable => "no_replicas_available",
        }
    }
}

/// The `venice.route.name` value for the replica at `route_url`: the URL's host, with its dots
/// replaced by underscores.
///
/// **Java**: `ClusterRouteStats.getRouteStats` takes `new URL(instanceUrl).getHost()`, or the whole
/// URL when it does not parse, and `RouteStats` names the route with
/// `StatsUtils.convertHostnameToMetricName`, which replaces `.` with `_`. An IPv6 host keeps its
/// brackets, as `URL.getHost()` returns it.
pub(crate) fn route_metric_name(route_url: &str) -> String {
    url_host(route_url).replace('.', "_")
}

/// The host of `route_url`, or all of it when it is not a `scheme://host...` URL.
fn url_host(route_url: &str) -> &str {
    let Some((_, rest)) = route_url.split_once("://") else {
        return route_url;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    let host_and_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let host = if host_and_port.starts_with('[') {
        // An IPv6 literal contains colons, so it ends at its closing bracket, not the first colon.
        host_and_port
            .find(']')
            .map_or(host_and_port, |end| &host_and_port[..=end])
    } else {
        host_and_port.split(':').next().unwrap_or(host_and_port)
    };
    if host.is_empty() { route_url } else { host }
}

/// The `http.response.status_code` value Java's request metrics publish for `code`: the code
/// itself when Java's `HttpResponseStatusEnum` names it, and that enum's `UNKNOWN`, `"0"`,
/// otherwise, such as for a server's 529. The status category is still taken from the code.
///
/// **Java**: `BasicClientStats.emitRequestMetricsNonDavinciClient` publishes
/// `transformIntToHttpResponseStatusEnum(httpStatus)` (BasicClientStats.java line 411), which
/// falls back to `UNKNOWN` (HttpResponseStatusEnum.java lines 60-63 and 78-80) for any code
/// outside Netty's `HttpResponseStatus` constants listed at lines 14-50.
pub(crate) fn http_status_code_dimension(code: u16) -> String {
    match code {
        100..=102
        | 200..=207
        | 300..=305
        | 307
        | 308
        | 400..=417
        | 421..=426
        | 428
        | 429
        | 431
        | 500..=507
        | 510
        | 511 => code.to_string(),
        _ => "0".to_string(),
    }
}

/// Map an HTTP status code to its category bucket (`"1xx"` – `"5xx"`).
///
/// Matches Java's `HttpResponseStatusCodeCategory`: codes outside 100–599 map
/// to `"unknown"`. Used by both transport and application-level metrics.
pub(crate) fn http_status_code_category(code: u16) -> &'static str {
    match code {
        100..=199 => "1xx",
        200..=299 => "2xx",
        300..=399 => "3xx",
        400..=499 => "4xx",
        500..=599 => "5xx",
        _ => "unknown",
    }
}

/// Derive the HTTP status a route-level or health-level metric should carry.
///
/// Java falls back to `SC_SERVICE_UNAVAILABLE` for a throwable that carries no status of its own,
/// in both `StatsAvroGenericStoreClient.recordPerRouteMetrics` and `InstanceHealthMonitor`.
pub(crate) fn route_http_status_from_error(err: &VeniceError) -> u16 {
    explicit_status(err).unwrap_or(SC_SERVICE_UNAVAILABLE as u16)
}

/// Derive the HTTP status a caller-facing metric should carry.
///
/// Java's `BasicClientStats.getUnhealthyRequestHttpStatus` falls back to
/// `SC_INTERNAL_SERVER_ERROR` rather than 503, so app-level `CallCount` and `CallTime` report a
/// status-less failure differently from the route metrics for the same request.
pub(crate) fn app_http_status_from_error(err: &VeniceError) -> u16 {
    explicit_status(err).unwrap_or(SC_INTERNAL_SERVER_ERROR as u16)
}

/// The status an error carries in its own right, if any. Java reads this from
/// `VeniceClientHttpException`; the fallback for everything else differs by metric level.
fn explicit_status(err: &VeniceError) -> Option<u16> {
    match err {
        VeniceError::KeyNotFound => Some(SC_NOT_FOUND as u16),
        VeniceError::RateExceeded => Some(SC_TOO_MANY_REQUESTS as u16),
        // Only our own routing timeout (InstanceHealthMonitor's routing_request_default_timeout_ms)
        // maps to SC_GONE, matching Java. A generic transport-level `Timeout` (e.g. the transport's
        // own `request_timeout`) is a different event and takes the caller's fallback.
        VeniceError::RoutingTimeout => Some(SC_GONE as u16),
        VeniceError::HttpStatus { status, .. } => Some(*status),
        _ => None,
    }
}

#[cfg(test)]
mod status_mapping_tests {
    use super::*;

    /// A request failed by the routing timeout is the signal operators use to count them, and it
    /// is reported through the status dimensions of `Route.CallCount` rather than a metric of its
    /// own. Java records the same triple for this case via `recordLeakedRequest`.
    #[test]
    fn test_routing_timeout_reports_gone() {
        let status = route_http_status_from_error(&VeniceError::RoutingTimeout);
        assert_eq!(status, SC_GONE as u16);
        assert_eq!(http_status_code_category(status), "4xx");
        // An error that carries its own status gets it at both levels.
        assert_eq!(
            app_http_status_from_error(&VeniceError::RoutingTimeout),
            SC_GONE as u16
        );
    }

    /// The transport's own request timeout is a different event from the routing timeout and must
    /// stay distinguishable from it. It carries no status of its own, and Java's two accounting
    /// levels disagree on the fallback: `StatsAvroGenericStoreClient.recordPerRouteMetrics` and
    /// `InstanceHealthMonitor` use 503, while `BasicClientStats.getUnhealthyRequestHttpStatus`,
    /// which backs the caller-facing `CallCount` and `CallTime`, uses 500.
    #[test]
    fn test_transport_timeout_fallback_differs_by_accounting_level() {
        let route = route_http_status_from_error(&VeniceError::Timeout);
        assert_eq!(route, SC_SERVICE_UNAVAILABLE as u16);
        assert_ne!(route, SC_GONE as u16);

        let app = app_http_status_from_error(&VeniceError::Timeout);
        assert_eq!(app, SC_INTERNAL_SERVER_ERROR as u16);
        assert_ne!(app, SC_GONE as u16);
    }

    /// The buckets and their boundaries are Java's.
    #[test]
    fn key_count_buckets_are_javas() {
        let buckets: Vec<_> = [
            0, 1, 2, 150, 151, 500, 501, 1000, 1001, 2000, 2001, 5000, 5001,
        ]
        .into_iter()
        .map(key_count_bucket)
        .collect();
        assert_eq!(
            buckets,
            [
                "keys_le_0",
                "keys_eq_1",
                "keys_2_150",
                "keys_2_150",
                "keys_151_500",
                "keys_151_500",
                "keys_501_1000",
                "keys_501_1000",
                "keys_1001_2000",
                "keys_1001_2000",
                "keys_2001_5000",
                "keys_2001_5000",
                "keys_gt_5000",
            ]
        );
    }

    /// Every metric Java tags with the store's cluster carries it, and the ones Java leaves it off
    /// do not. The per-replica metrics carry the cluster the request was routed in.
    #[test]
    fn metrics_carry_the_cluster_where_java_does() {
        use super::test_util::TEST_CLUSTER_NAME;
        let (reader, provider) = super::test_metrics::setup_test_metrics();
        let _instruments = super::test_util::record_every_instrument(
            &crate::config::ClientConfig::for_test(),
            &provider,
        );
        // **Java**: ClusterMetricEntity, RoutingMetricEntity and RetryManagerMetricEntity
        // declare no cluster dimension.
        let without_cluster = [
            METRIC_VERSION_UPDATE_FAILURE_COUNT,
            METRIC_VERSION_CURRENT,
            METRIC_INSTANCE_ERROR_COUNT,
            METRIC_HELIX_GROUP_COUNT,
            METRIC_HELIX_GROUP_CALL_COUNT,
            METRIC_HELIX_GROUP_CALL_TIME,
            METRIC_RETRY_RATE_LIMIT_TARGET_TOKENS,
            METRIC_RETRY_RATE_LIMIT_REMAINING_TOKENS,
            METRIC_RETRY_RATE_LIMIT_REJECTION_COUNT,
        ];
        let per_replica = [
            METRIC_ROUTE_CALL_COUNT,
            METRIC_ROUTE_CALL_TIME,
            METRIC_ROUTE_PENDING_COUNT,
            METRIC_ROUTE_REJECTION_RATIO,
        ];
        let mut checked = std::collections::HashSet::new();
        for (metric, attributes) in super::test_metrics::data_point_attributes(&reader) {
            let cluster = attributes
                .iter()
                .find(|attribute| attribute.key.as_str() == DIM_CLUSTER_NAME)
                .map(|attribute| attribute.value.to_string());
            let expected = if without_cluster.contains(&metric.as_str()) {
                None
            } else if per_replica.contains(&metric.as_str()) {
                Some("cluster")
            } else {
                Some(TEST_CLUSTER_NAME)
            };
            assert_eq!(cluster.as_deref(), expected, "{metric}");
            checked.insert(metric);
        }
        for metric in [
            METRIC_CALL_TIME,
            METRIC_METADATA_STALENESS,
            METRIC_RETRY_REQUEST_WIN_COUNT,
            METRIC_REQUEST_FANOUT_COUNT,
            METRIC_REQUEST_REJECTION_COUNT,
        ] {
            assert!(checked.contains(metric), "{metric} was not recorded");
        }
    }

    /// Every instrument carries the unit Java's `VeniceOpenTelemetryMetricsRepository` gives it,
    /// `metricEntity.getUnit().name()`, and records into the meter Java names after the fast
    /// client's metric prefix, `transformMetricName("venice." + "fast_client", format)`.
    #[test]
    fn instruments_carry_javas_units_and_meter_name() {
        let (reader, provider) = super::test_metrics::setup_test_metrics();
        let _instruments = super::test_util::record_every_instrument(
            &crate::config::ClientConfig::for_test(),
            &provider,
        );
        // **Java**: the `MetricUnit` of each `MetricEntity` in `BasicClientStats`,
        // `ClientMetricEntity`, `FastClientMetricEntity`, `ClusterMetricEntity`,
        // `RoutingMetricEntity` and `RetryManagerMetricEntity`: MILLISECOND for the times,
        // NUMBER for everything else, the ratios included. The Rust-only transport time is a time.
        let milliseconds = [
            METRIC_CALL_TIME,
            METRIC_ROUTE_CALL_TIME,
            METRIC_REQUEST_SERIALIZATION_TIME,
            METRIC_CALL_SUBMISSION_TO_HANDLING_TIME,
            METRIC_TRANSPORT_TIME,
            METRIC_RESPONSE_DECOMPRESSION_TIME,
            METRIC_RESPONSE_DESERIALIZATION_TIME,
            METRIC_RESPONSE_BATCH_STREAM_PROGRESS_TIME,
            METRIC_METADATA_STALENESS,
            METRIC_HELIX_GROUP_CALL_TIME,
        ];
        let metrics = super::test_metrics::metric_scopes_and_units(&reader);
        let mut checked = std::collections::HashSet::new();
        for (scope, metric, unit) in metrics {
            assert_eq!(scope, "venice.fast_client", "{metric}");
            let expected = if milliseconds.contains(&metric.as_str()) {
                "MILLISECOND"
            } else {
                "NUMBER"
            };
            assert_eq!(unit, expected, "{metric}");
            checked.insert(metric);
        }
        assert_eq!(checked.len(), 31, "metrics checked: {checked:?}");
    }

    /// Enum-valued dimensions carry Java's values: `VeniceDimensionInterface.getDimensionValue()`
    /// is the lowercase constant name, except where Java overrides it (the stream progress and the
    /// HTTP status code and its category).
    #[test]
    fn enum_dimension_values_are_javas_lowercase_names() {
        use crate::meta::retry_manager::RequestRetryType;
        assert_eq!(
            [
                RejectionReason::ThrottledByLoadController.dimension_value(),
                RejectionReason::NoReplicasAvailable.dimension_value(),
                RequestRetryType::LongTailRetry.dimension_value(),
                RequestRetryType::ErrorRetry.dimension_value(),
                FanoutType::Original.dimension_value(),
                FanoutType::Retry.dimension_value(),
            ],
            [
                "throttled_by_load_controller",
                "no_replicas_available",
                "long_tail_retry",
                "error_retry",
                "original",
                "retry",
            ]
        );

        // Every enum-valued attribute the client publishes is lowercase, the ones written as
        // literals at the recording site included.
        let (reader, provider) = super::test_metrics::setup_test_metrics();
        let _instruments = super::test_util::record_every_instrument(
            &crate::config::ClientConfig::for_test(),
            &provider,
        );
        let enum_dimensions = [
            DIM_REQUEST_METHOD,
            DIM_RESPONSE_STATUS_CATEGORY,
            DIM_REJECTION_REASON,
            DIM_INSTANCE_ERROR_TYPE,
            DIM_FANOUT_TYPE,
            DIM_RETRY_TYPE,
            DIM_REQUEST_KEY_COUNT_BUCKET,
        ];
        let mut seen = std::collections::HashSet::new();
        for (metric, attributes) in super::test_metrics::data_point_attributes(&reader) {
            for attribute in attributes {
                let key = attribute.key.as_str();
                if enum_dimensions.contains(&key) {
                    let value = attribute.value.to_string();
                    assert_eq!(value, value.to_lowercase(), "{metric}: {key}");
                    seen.insert(key.to_string());
                }
            }
        }
        assert_eq!(
            seen.len(),
            enum_dimensions.len(),
            "dimensions seen: {seen:?}"
        );
    }
}
