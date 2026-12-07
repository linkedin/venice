//! Streaming batch-get progress tracking for `Response.BatchStreamProgressTime`.
//!
//! **Java equivalent**: `com.linkedin.venice.client.store.streaming.StreamingResponseTracker`
//!
//! Records elapsed time from request start at three checkpoints:
//! - **TTFR** (First Record): when the 1st record arrives
//! - **P50**: when 50% of expected records arrive
//! - **P90**: when 90% of expected records arrive
//!
//! The tracker is shared (via `Arc`) across concurrent per-route tasks. Each call
//! to `record_received()` atomically increments the counter and fires the metric
//! if a threshold is crossed.

use super::client_metrics::ClientMetrics;
use crate::client::request_context::RequestType;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use tokio::time::Instant;

/// Progress checkpoints for batch streaming response tracking.
///
/// **Java equivalent**: `com.linkedin.venice.stats.dimensions.StreamProgress`
/// (`StreamProgress.java`)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamProgress {
    /// First record received.
    First,
    /// 50th percentile of expected records received.
    Pct50,
    /// 90th percentile of expected records received.
    Pct90,
}

impl StreamProgress {
    pub fn dimension_value(&self) -> &'static str {
        match self {
            StreamProgress::First => "FirstRecord",
            StreamProgress::Pct50 => "50thPercentileRecord",
            StreamProgress::Pct90 => "90thPercentileRecord",
        }
    }
}

/// Tracks streaming batch-get progress and records `Response.BatchStreamProgressTime`
/// at TTFR, P50, and P90 checkpoints.
///
/// **Java equivalent**: `com.linkedin.venice.client.store.streaming.StreamingResponseTracker`
///
/// Thresholds (matching Java):
/// - TTFR: `receivedKeyCnt == 1`
/// - P50:  `receivedKeyCnt == keyCnt / 2`
/// - P90:  `receivedKeyCnt == keyCnt * 9 / 10`
pub(crate) struct StreamingResponseTracker {
    metrics: ClientMetrics,
    request_type: RequestType,
    start: Instant,
    received_key_count: AtomicU32,
    /// Threshold for P50 checkpoint.
    key_count_for_p50: u32,
    /// Threshold for P90 checkpoint.
    key_count_for_p90: u32,
    /// Set once this attempt's result has been discarded, after which its progress is not
    /// reported.
    abandoned: Option<Arc<AtomicBool>>,
}

impl StreamingResponseTracker {
    pub(super) fn new(
        metrics: ClientMetrics,
        request_type: RequestType,
        key_count: usize,
        abandoned: Option<Arc<AtomicBool>>,
    ) -> Self {
        Self {
            metrics,
            request_type,
            start: Instant::now(),
            received_key_count: AtomicU32::new(0),
            // Note: for key_count = 2, P50 = 1 which collides with TTFR — both
            // metrics fire on the same record with the same timestamp. This matches
            // Java's StreamingResponseTracker (same integer arithmetic).
            key_count_for_p50: (key_count / 2) as u32,
            key_count_for_p90: (key_count * 9 / 10) as u32,
            abandoned,
        }
    }

    fn is_abandoned(&self) -> bool {
        self.abandoned
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
    }

    /// Record that one record has been received and check progress thresholds.
    ///
    /// Only computes elapsed time when a threshold is actually crossed (at most
    /// 3 times per request), avoiding unnecessary `clock_gettime` syscalls on
    /// every record in large batches.
    ///
    /// **Java equivalent**: `StreamingResponseTracker.recordReceived()`
    pub fn record_received(&self) {
        let current = self.received_key_count.fetch_add(1, Ordering::Relaxed) + 1;

        if current == 1
            || (current == self.key_count_for_p50 && self.key_count_for_p50 > 0)
            || (current == self.key_count_for_p90 && self.key_count_for_p90 > 0)
        {
            // Checked at the threshold rather than on entry so the count still advances: the
            // race is decided mid-stream, and an attempt that is abandoned after passing TTFR
            // must not go on to report its P50 and P90.
            if self.is_abandoned() {
                return;
            }
            let elapsed_ms = self.start.elapsed().as_secs_f64() * 1000.0;

            if current == 1 {
                self.metrics.record_batch_stream_progress_time(
                    self.request_type,
                    StreamProgress::First,
                    elapsed_ms,
                );
            }
            if current == self.key_count_for_p50 {
                self.metrics.record_batch_stream_progress_time(
                    self.request_type,
                    StreamProgress::Pct50,
                    elapsed_ms,
                );
            }
            if current == self.key_count_for_p90 {
                self.metrics.record_batch_stream_progress_time(
                    self.request_type,
                    StreamProgress::Pct90,
                    elapsed_ms,
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stream_progress_dimension_values() {
        assert_eq!(StreamProgress::First.dimension_value(), "FirstRecord");
        assert_eq!(
            StreamProgress::Pct50.dimension_value(),
            "50thPercentileRecord"
        );
        assert_eq!(
            StreamProgress::Pct90.dimension_value(),
            "90thPercentileRecord"
        );
    }

    #[test]
    fn test_streaming_response_tracker_ttfr() {
        let metrics = ClientMetrics::new("test_store");
        let tracker =
            metrics.create_streaming_response_tracker(RequestType::MultiGetStreaming, 10, None);
        // First record should trigger TTFR
        tracker.record_received();
        assert_eq!(tracker.received_key_count.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_streaming_response_tracker_thresholds() {
        let metrics = ClientMetrics::new("test_store");
        // 10 keys: P50 = 5, P90 = 9
        let tracker =
            metrics.create_streaming_response_tracker(RequestType::MultiGetStreaming, 10, None);
        assert_eq!(tracker.key_count_for_p50, 5);
        assert_eq!(tracker.key_count_for_p90, 9);

        for _ in 0..10 {
            tracker.record_received();
        }
        assert_eq!(tracker.received_key_count.load(Ordering::Relaxed), 10);
    }

    #[test]
    fn test_streaming_response_tracker_two_keys_p50_collides_with_ttfr() {
        let metrics = ClientMetrics::new("test_store");
        // 2 keys: P50 = 2/2 = 1, which equals TTFR threshold.
        // Both TTFR and P50 fire on the 1st record (matching Java behavior).
        // P90 = 2*9/10 = 1, also fires on the 1st record.
        let tracker =
            metrics.create_streaming_response_tracker(RequestType::MultiGetStreaming, 2, None);
        assert_eq!(tracker.key_count_for_p50, 1);
        assert_eq!(tracker.key_count_for_p90, 1);
        // First record triggers TTFR, P50, and P90 simultaneously — no panic
        tracker.record_received();
        tracker.record_received();
        assert_eq!(tracker.received_key_count.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_streaming_response_tracker_single_key() {
        let metrics = ClientMetrics::new("test_store");
        // 1 key: P50 = 0, P90 = 0 (thresholds never fire, only TTFR)
        let tracker =
            metrics.create_streaming_response_tracker(RequestType::MultiGetStreaming, 1, None);
        assert_eq!(tracker.key_count_for_p50, 0);
        assert_eq!(tracker.key_count_for_p90, 0);
        tracker.record_received();
        assert_eq!(tracker.received_key_count.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_streaming_response_tracker_zero_keys() {
        let metrics = ClientMetrics::new("test_store");
        let tracker =
            metrics.create_streaming_response_tracker(RequestType::MultiGetStreaming, 0, None);
        assert_eq!(tracker.key_count_for_p50, 0);
        assert_eq!(tracker.key_count_for_p90, 0);
    }

    /// Validates that concurrent `record_received()` calls from multiple threads
    /// don't panic or corrupt state. Verifies the final counter equals the number
    /// of calls, exercising the actual code path under contention.
    ///
    /// Exactly-once threshold firing is guaranteed by `AtomicU32::fetch_add`
    /// returning a unique previous value per caller (standard library guarantee).
    /// We can't observe metric recordings from tests (OTel NoOp meter), but we
    /// verify the counter is correct and no panics occur.
    #[test]
    fn test_streaming_response_tracker_concurrent() {
        use std::sync::Arc;
        use std::thread;

        let key_count = 100;
        let metrics = ClientMetrics::new("test_store");
        let tracker = Arc::new(metrics.create_streaming_response_tracker(
            RequestType::MultiGetStreaming,
            key_count,
            None,
        ));

        let mut handles = Vec::new();
        for _ in 0..key_count {
            let tracker = Arc::clone(&tracker);
            handles.push(thread::spawn(move || {
                tracker.record_received();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(
            tracker.received_key_count.load(Ordering::Relaxed),
            key_count as u32,
            "all records should be counted"
        );
    }
}
