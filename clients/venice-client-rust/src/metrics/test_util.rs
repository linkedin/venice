//! Test support for the client's metrics.
//!
//! [`record_every_instrument`] records one sample on every instrument the
//! client defines, so a test can check how the client's metrics appear on the
//! wire for a given configuration.

use std::any::Any;
use std::sync::{Arc, Mutex};

use opentelemetry::metrics::MeterProvider;

use super::streaming_response_tracker::StreamProgress;
use super::*;
use crate::compression::CompressionStrategy;
use crate::config::ClientConfig;
use crate::meta::retry_manager::{RequestRetryType, RetryManagerStats};
use crate::transport::TransportClientResponse;

/// Store name the recorded samples carry.
pub const TEST_STORE_NAME: &str = "metrics_test_store";

/// Cluster name the recorded samples carry.
pub const TEST_CLUSTER_NAME: &str = "metrics_test_cluster";

/// Record one sample on every instrument the client defines, through the meter
/// and naming format that `config` selects, taken from `provider`.
///
/// Returns the objects that own the instruments. Keep the value alive until the
/// metrics are collected: observable gauges report only while their
/// instruments exist.
pub fn record_every_instrument(
    config: &ClientConfig,
    provider: &impl MeterProvider,
) -> Box<dyn Any> {
    let settings = config.metrics_settings();
    let names = settings.names();
    let meter = settings.meter_from(provider);

    let client = ClientMetrics::with_meter_and_names(TEST_STORE_NAME, meter.clone(), names)
        .with_cluster_name(ClusterNameDimension::new(Arc::new(
            arc_swap::ArcSwap::from_pointee(TEST_CLUSTER_NAME.to_string()),
        )));
    client
        .start_request(RequestType::SingleGet, 1, None)
        .complete(RequestOutcome {
            is_healthy: true,
            http_status: SC_OK as u16,
            request_key_count: 1,
            response_key_count: 1,
        });
    client.record_request_rejection(RequestType::SingleGet, RejectionReason::NoReplicasAvailable);
    client.record_request_rejection_ratio(RequestType::SingleGet, 0.5);
    client.record_fanout_size(RequestType::MultiGetStreaming, FanoutType::Original, 2);
    client.record_fanout_size(RequestType::MultiGetStreaming, FanoutType::Retry, 1);
    client.record_request_serialization_time(RequestType::SingleGet, 0.1);
    client.record_call_submission_to_handling_time(RequestType::SingleGet, 0.1);
    client.record_transport_time(
        RequestType::SingleGet,
        0.1,
        &Ok(TransportClientResponse::new(
            1,
            CompressionStrategy::NoOp,
            Vec::new(),
        )),
    );
    client.record_response_decompression_time(RequestType::SingleGet, 0.1);
    client.record_response_deserialization_time(RequestType::SingleGet, 0.1);
    client.record_batch_stream_progress_time(
        RequestType::MultiGetStreaming,
        StreamProgress::First,
        0.1,
    );
    client.record_retry_call_count(RequestType::SingleGet, RequestRetryType::LongTailRetry);
    client.record_retry_request_key_count(RequestType::MultiGet, 1);
    client.record_retry_response_key_count(RequestType::MultiGet, 1);
    client.record_retry_request_win(RequestType::SingleGet);
    client.record_route_request(|| RouteRequestOutcome {
        cluster_name: "cluster".to_string(),
        route_name: "host".to_string(),
        request_type: RequestType::SingleGet,
        http_status: SC_OK as u16,
        is_healthy: true,
        latency_ms: 0.1,
        pending_request_count: 1,
        rejection_ratio: 0.0,
    });

    let cluster = ClusterMetrics::with_meter_and_names(
        TEST_STORE_NAME,
        ClusterNameDimension::new(Arc::new(arc_swap::ArcSwap::from_pointee(
            TEST_CLUSTER_NAME.to_string(),
        ))),
        meter.clone(),
        names,
    );
    cluster.record_version_update_failure();
    cluster.record_current_version(1);
    cluster.update_cache_timestamp(tokio::time::Instant::now());
    cluster.record_instance_error_counts(1, 1, 1);

    let helix = helix_group_stats::HelixGroupStats::with_meter_and_names(
        TEST_STORE_NAME.to_string(),
        meter.clone(),
        names,
    );
    helix.record_group_num(1);
    helix.record_group_request(0);
    helix.record_group_response_waiting_time(0, 0.1);

    let retry = RetryManagerStats::with_meter_and_names(
        TEST_STORE_NAME,
        RequestType::SingleGet,
        RequestRetryType::LongTailRetry,
        Arc::new(Mutex::new(None)),
        meter,
        names,
    );
    retry.record_rejected_retry(1);

    Box::new((client, cluster, helix, retry))
}
