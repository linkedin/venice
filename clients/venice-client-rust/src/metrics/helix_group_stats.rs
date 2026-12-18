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
//!
//! Besides the OTel metrics, the response waiting time is kept as a windowed average per group,
//! which the least-loaded group strategy reads back to choose a group.

use super::*;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

/// Length of one bucket of the per-group latency window, and the number of buckets.
///
/// Java reads the average from a Tehuti `Avg` registered in the fast client's
/// `MetricsRepository`, whose default `MetricConfig` has two samples of 30 s, so a sample is
/// forgotten within 60 s of the sample that holds it opening. Like the load controller's
/// counters (see `TEHUTI_DEFAULT_SAMPLES` in `load_controller`), these buckets sit on a fixed
/// grid instead of opening at their first record.
const LATENCY_BUCKET_MS: u64 = 30_000;
const LATENCY_BUCKETS: u64 = 2;

#[derive(Clone, Copy, Debug, Default)]
struct LatencyBucket {
    epoch: u64,
    sum: f64,
    count: u64,
}

/// One group's response waiting times over the last one to two buckets.
#[derive(Debug, Default)]
struct GroupLatencyWindow {
    buckets: [LatencyBucket; LATENCY_BUCKETS as usize],
}

impl GroupLatencyWindow {
    fn record(&mut self, now_ms: u64, time_ms: f64) {
        let epoch = now_ms / LATENCY_BUCKET_MS;
        let bucket = &mut self.buckets[(epoch % LATENCY_BUCKETS) as usize];
        if bucket.epoch != epoch {
            if epoch < bucket.epoch {
                // Recorded after a later sample rolled this slot forward; keep the newer data.
                return;
            }
            *bucket = LatencyBucket {
                epoch,
                ..LatencyBucket::default()
            };
        }
        bucket.sum += time_ms;
        bucket.count += 1;
    }

    fn average(&self, now_ms: u64) -> Option<f64> {
        let current = now_ms / LATENCY_BUCKET_MS;
        let oldest = current.saturating_sub(LATENCY_BUCKETS - 1);
        let (sum, count) = self
            .buckets
            .iter()
            .filter(|b| b.epoch >= oldest && b.epoch <= current)
            .fold((0.0, 0), |(sum, count), b| (sum + b.sum, count + b.count));
        (count > 0).then(|| sum / count as f64)
    }
}

struct HelixGroupStatsInner {
    helix_group_count: Histogram<f64>,
    helix_group_call_count: Counter<u64>,
    helix_group_call_time: Histogram<f64>,
    /// Windowed response waiting time per group, for the least-loaded group strategy.
    latency_windows: Mutex<HashMap<i32, GroupLatencyWindow>>,
    /// Clock reading when the stats were created; bucket epochs are relative to it.
    origin: Instant,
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
                    .with_unit(UNIT_NUMBER)
                    .with_description("Number of Helix groups for the store")
                    .init(),
                helix_group_call_count: meter
                    .u64_counter(names.helix_group_call_count)
                    .with_unit(UNIT_NUMBER)
                    .with_description("Request count per Helix group")
                    .init(),
                helix_group_call_time: meter
                    .f64_histogram(names.helix_group_call_time)
                    .with_unit(UNIT_MILLISECOND)
                    .with_description("Response waiting time per Helix group in milliseconds")
                    .init(),
                latency_windows: Mutex::new(HashMap::new()),
                origin: Instant::now(),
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
        let now_ms = self.now_ms();
        self.inner
            .latency_windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(group_id)
            .or_default()
            .record(now_ms, time_ms);
    }

    /// Average response waiting time of `group_id` over the last 30-60 s, or `None` when the group
    /// has no sample in that window.
    ///
    /// **Java equivalent**: `HelixGroupStats.getGroupResponseWaitingTimeAvg(int)`, which returns
    /// `-1` where this returns `None`.
    pub(crate) fn group_response_waiting_time_avg(&self, group_id: i32) -> Option<f64> {
        let now_ms = self.now_ms();
        self.inner
            .latency_windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&group_id)
            .and_then(|window| window.average(now_ms))
    }

    fn now_ms(&self) -> u64 {
        self.inner.origin.elapsed().as_millis() as u64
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

    /// The average covers the current and the previous 30 s bucket, so a sample is still read
    /// 59 s later and gone a bucket after that, as Tehuti forgets a sample after two windows.
    #[tokio::test(start_paused = true)]
    async fn test_group_response_waiting_time_avg_is_windowed() {
        let stats = HelixGroupStats::new("test_store".to_string());
        assert_eq!(stats.group_response_waiting_time_avg(0), None);

        stats.record_group_response_waiting_time(0, 10.0);
        stats.record_group_response_waiting_time(0, 20.0);
        stats.record_group_response_waiting_time(1, 4.0);
        assert_eq!(stats.group_response_waiting_time_avg(0), Some(15.0));
        assert_eq!(stats.group_response_waiting_time_avg(1), Some(4.0));
        assert_eq!(stats.group_response_waiting_time_avg(2), None);

        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        stats.record_group_response_waiting_time(0, 30.0);
        assert_eq!(stats.group_response_waiting_time_avg(0), Some(20.0));

        tokio::time::sleep(std::time::Duration::from_secs(29)).await;
        assert_eq!(stats.group_response_waiting_time_avg(1), Some(4.0));

        // The first bucket has now aged out; only the 30.0 recorded in the second remains.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert_eq!(stats.group_response_waiting_time_avg(0), Some(30.0));
        assert_eq!(stats.group_response_waiting_time_avg(1), None);

        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        assert_eq!(stats.group_response_waiting_time_avg(0), None);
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
