//! OpenTelemetry metrics for the retry manager.
//!
//! Tracks three OTel metrics (Tehuti metrics are intentionally skipped), named here in the
//! default `snake_case` format (see [`MetricNamingFormat`](crate::metrics::MetricNamingFormat)):
//! - `venice.fast_client.retry.rate_limit.target_tokens` (ObservableGauge): refill rate per second
//! - `venice.fast_client.retry.rate_limit.remaining_tokens` (ObservableGauge): current token count
//! - `venice.fast_client.retry.rate_limit.rejection_count` (Counter): rejected retries
//!
//! **Java equivalent**: `com.linkedin.venice.stats.RetryManagerStats` (OTel portion only), whose
//! metrics are `RetryManagerMetricEntity` (`retry.rate_limit.target_tokens`, ...).

use super::{RequestRetryType, SharedTokenBucket};
use crate::client::request_context::RequestType;
use crate::metrics::{MetricNames, MetricsSettings, UNIT_NUMBER};
use opentelemetry::KeyValue;
use opentelemetry::metrics::Counter;

/// OTel metrics for the retry manager.
///
/// One `RetryManagerStats` is created per `RetryManager` when the retry budget is enabled.
/// It registers two observable gauges (with callbacks that read the current token bucket
/// via a shared handle) and a counter for rejected retries.
///
/// **Java equivalent**: `com.linkedin.venice.stats.RetryManagerStats` (OTel portion only;
/// Tehuti metrics are intentionally skipped)
pub(crate) struct RetryManagerStats {
    /// Counter for rejected retry operations.
    rejection_count: Counter<u64>,
    /// Pre-built OTel attributes for this manager.
    base_attrs: [KeyValue; 3],
    /// Handles for the ObservableGauge callbacks. Must be kept alive to prevent
    /// the OTel SDK from deregistering the callbacks.
    _target_tokens_gauge: opentelemetry::metrics::ObservableGauge<i64>,
    _remaining_tokens_gauge: opentelemetry::metrics::ObservableGauge<i64>,
}

impl RetryManagerStats {
    /// Create a new `RetryManagerStats`.
    ///
    /// The observable gauge callbacks capture a clone of the shared `token_bucket` handle,
    /// allowing them to read the current token bucket without holding a reference to the
    /// `RetryManager` itself (avoiding circular `Arc` references).
    ///
    /// **Java equivalent**: `RetryManagerStats(MetricsRepository, String, String, RequestType, RetryManager)`
    pub(super) fn new(
        store_name: &str,
        request_type: RequestType,
        retry_type: RequestRetryType,
        token_bucket: SharedTokenBucket,
        metrics_settings: &MetricsSettings,
    ) -> Self {
        Self::with_meter_and_names(
            store_name,
            request_type,
            retry_type,
            token_bucket,
            metrics_settings.meter(),
            metrics_settings.names(),
        )
    }

    /// Like [`new`](Self::new), recording into `meter` under `names`.
    pub(crate) fn with_meter_and_names(
        store_name: &str,
        request_type: RequestType,
        retry_type: RequestRetryType,
        token_bucket: SharedTokenBucket,
        meter: opentelemetry::metrics::Meter,
        names: &'static MetricNames,
    ) -> Self {
        let base_attrs = [
            KeyValue::new(names.dim_store_name, store_name.to_string()),
            KeyValue::new(names.dim_request_method, request_type.dimension_value()),
            KeyValue::new(names.dim_retry_type, retry_type.dimension_value()),
        ];

        let rejection_count = meter
            .u64_counter(names.retry_rate_limit_rejection_count)
            .with_unit(UNIT_NUMBER)
            .with_description("Number of rejected retry operations")
            .init();

        // Observable gauge: target tokens (amortized refill per second).
        // Reports -1 when the token bucket is not yet initialized (matching Java's
        // `RetryManagerStats` behavior when `retryManager.getRetryTokenBucket()` returns null).
        let bucket_for_target = SharedTokenBucket::clone(&token_bucket);
        let attrs_for_target = base_attrs.clone();
        let target_tokens_gauge = meter
            .i64_observable_gauge(names.retry_rate_limit_target_tokens)
            .with_unit(UNIT_NUMBER)
            .with_description("Rate limit for retry operations (tokens per second)")
            .with_callback(move |observer| {
                let bucket = bucket_for_target
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let value = match bucket {
                    Some(b) => b.amortized_refill_per_second() as i64,
                    None => -1,
                };
                observer.observe(value, &attrs_for_target);
            })
            .init();

        // Observable gauge: remaining tokens (stale count).
        let bucket_for_remaining = SharedTokenBucket::clone(&token_bucket);
        let attrs_for_remaining = base_attrs.clone();
        let remaining_tokens_gauge = meter
            .i64_observable_gauge(names.retry_rate_limit_remaining_tokens)
            .with_unit(UNIT_NUMBER)
            .with_description("Number of remaining retry operations in the current time window")
            .with_callback(move |observer| {
                let bucket = bucket_for_remaining
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let value = match bucket {
                    Some(b) => b.stale_token_count(),
                    None => -1,
                };
                observer.observe(value, &attrs_for_remaining);
            })
            .init();

        Self {
            rejection_count,
            base_attrs,
            _target_tokens_gauge: target_tokens_gauge,
            _remaining_tokens_gauge: remaining_tokens_gauge,
        }
    }

    /// Record rejected retry operations.
    ///
    /// **Java equivalent**: `RetryManagerStats.recordRejectedRetry(int)`
    pub(crate) fn record_rejected_retry(&self, count: u64) {
        self.rejection_count.add(count, &self.base_attrs);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stats_creation() {
        let token_bucket = SharedTokenBucket::new(std::sync::Mutex::new(None));
        let stats = RetryManagerStats::new(
            "test_store",
            RequestType::SingleGet,
            RequestRetryType::LongTailRetry,
            token_bucket,
            &MetricsSettings::default(),
        );
        // Should not panic
        stats.record_rejected_retry(1);
        stats.record_rejected_retry(5);
    }

    #[test]
    fn test_stats_with_error_retry_type() {
        let token_bucket = SharedTokenBucket::new(std::sync::Mutex::new(None));
        let stats = RetryManagerStats::new(
            "test_store",
            RequestType::MultiGet,
            RequestRetryType::ErrorRetry,
            token_bucket,
            &MetricsSettings::default(),
        );
        stats.record_rejected_retry(10);
    }

    #[tokio::test(start_paused = true)]
    async fn test_stats_connected_via_shared_bucket() {
        use super::super::RetryManager;

        let mgr = RetryManager::new(
            "test_store",
            RequestType::SingleGet,
            RequestRetryType::LongTailRetry,
            50,
            0.1,
            &MetricsSettings::default(),
        )
        .unwrap();
        // Record requests then sleep past the enforcement window. With paused
        // time this is instant but gives the background task scheduler turns
        // to progress through its wake → upgrade → update cycle.
        mgr.record_requests(1000);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        // The token bucket should exist now.
        assert!(mgr.retry_token_bucket().is_some());
    }
}
