//! Helix group statistics tracking for Venice Fast Client.
//!
//! Tracks per-Helix-group metrics via OpenTelemetry for monitoring load
//! distribution, performance, and routing effectiveness.
//!
//! **Java equivalent**: `com.linkedin.venice.stats.routing.HelixGroupStats`
//!
//! ## Metrics
//!
//! Names are listed in the default `snake_case` format; see
//! [`MetricNamingFormat`](super::MetricNamingFormat).
//!
//! | Metric | OTel type | Dimensions |
//! |--------|-----------|------------|
//! | `venice.fast_client.helix_group.count` | Histogram | `venice.store.name` |
//! | `venice.fast_client.helix_group.call_count` | Counter | `venice.store.name`, `venice.helix_group.id` |
//! | `venice.fast_client.helix_group.call_time` | Histogram | `venice.store.name`, `venice.helix_group.id` |
//!
//! Note: `helix_group.request.pending_requests` is router-only (used by
//! `HelixGroupLeastLoadedStrategy` in Venice Router, not the fast client).

use super::*;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram};
use std::sync::Arc;

struct HelixGroupStatsInner {
    helix_group_count: Histogram<f64>,
    helix_group_call_count: Counter<u64>,
    helix_group_call_time: Histogram<f64>,
}

/// Helix group statistics tracker.
///
/// Records per-group OTel metrics matching Java's `HelixGroupStats`.
/// One instance is created per `HelixGroupRoutingStrategy` (per store).
///
/// **Java equivalent**: `com.linkedin.venice.stats.routing.HelixGroupStats`
#[derive(Clone)]
pub struct HelixGroupStats {
    inner: Arc<HelixGroupStatsInner>,
    store_name: Arc<str>,
    /// Metric names and attribute keys in the configured format.
    names: &'static MetricNames,
}

impl std::fmt::Debug for HelixGroupStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HelixGroupStats")
            .field("store_name", &self.store_name)
            .finish()
    }
}

impl HelixGroupStats {
    /// Create a new Helix group statistics tracker that records into the
    /// global meter provider with the default metric naming (see
    /// [`MetricNamingFormat`](crate::metrics::MetricNamingFormat) and
    /// [`DEFAULT_METER_NAME`](crate::metrics::DEFAULT_METER_NAME)).
    ///
    /// # Arguments
    ///
    /// * `store_name` - Store name used as the `venice.store.name` dimension.
    pub fn new(store_name: String) -> Self {
        Self::with_settings(store_name, &MetricsSettings::default())
    }

    /// Create a tracker recording into the global meter provider's meter and
    /// naming format from `settings`.
    pub(crate) fn with_settings(store_name: String, settings: &MetricsSettings) -> Self {
        Self::with_meter_and_names(store_name, settings.meter(), settings.names())
    }

    /// Create a tracker recording into `meter` under `names`.
    pub(crate) fn with_meter_and_names(
        store_name: String,
        meter: opentelemetry::metrics::Meter,
        names: &'static MetricNames,
    ) -> Self {
        Self {
            inner: Arc::new(HelixGroupStatsInner {
                helix_group_count: meter
                    .f64_histogram(names.helix_group_count)
                    .with_description("Number of Helix groups for the store")
                    .init(),
                helix_group_call_count: meter
                    .u64_counter(names.helix_group_call_count)
                    .with_description("Request count per Helix group")
                    .init(),
                helix_group_call_time: meter
                    .f64_histogram(names.helix_group_call_time)
                    .with_unit("ms")
                    .with_description("Response waiting time per Helix group in milliseconds")
                    .init(),
            }),
            store_name: Arc::from(store_name.as_str()),
            names,
        }
    }

    /// Record the total number of Helix groups.
    ///
    /// **Java equivalent**: `HelixGroupStats.recordGroupNum(int)`
    pub fn record_group_num(&self, group_num: usize) {
        let attrs = [KeyValue::new(
            self.names.dim_store_name,
            self.store_name.to_string(),
        )];
        self.inner
            .helix_group_count
            .record(group_num as f64, &attrs);
    }

    /// Record a request sent to a specific group.
    ///
    /// **Java equivalent**: `HelixGroupStats.recordGroupRequest(int)`
    pub fn record_group_request(&self, group_id: i32) {
        // Group ID is String-typed to match Java's OpenTelemetryMetricsSetup.build()
        // which uses Integer.toString(helixGroupId) for the dimension value.
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_helix_group_id, group_id.to_string()),
        ];
        self.inner.helix_group_call_count.add(1, &attrs);
    }

    /// Record response waiting time for a specific group.
    ///
    /// **Java equivalent**: `HelixGroupStats.recordGroupResponseWaitingTime(int, double)`
    pub fn record_group_response_waiting_time(&self, group_id: i32, time_ms: f64) {
        let attrs = [
            KeyValue::new(self.names.dim_store_name, self.store_name.to_string()),
            KeyValue::new(self.names.dim_helix_group_id, group_id.to_string()),
        ];
        self.inner.helix_group_call_time.record(time_ms, &attrs);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_helix_group_stats_creation() {
        let stats = HelixGroupStats::new("test_store".to_string());
        assert_eq!(&*stats.store_name, "test_store");
    }

    #[test]
    fn test_record_group_num() {
        let stats = HelixGroupStats::new("test_store".to_string());
        stats.record_group_num(3);
    }

    #[test]
    fn test_record_group_request() {
        let stats = HelixGroupStats::new("test_store".to_string());
        stats.record_group_request(0);
        stats.record_group_request(1);
    }

    #[test]
    fn test_record_group_response_waiting_time() {
        let stats = HelixGroupStats::new("test_store".to_string());
        stats.record_group_response_waiting_time(0, 15.5);
        stats.record_group_response_waiting_time(0, 20.3);
    }

    #[test]
    fn test_multiple_groups() {
        let stats = HelixGroupStats::new("test_store".to_string());
        for group_id in 0..5 {
            stats.record_group_request(group_id);
            stats.record_group_response_waiting_time(group_id, (group_id as f64) * 10.5);
        }
    }
}
