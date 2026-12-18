//! Token-bucket-based retry rate limiter implementation.
//!
//! **Java equivalent**: `com.linkedin.venice.meta.RetryManager`

use super::retry_manager_stats::RetryManagerStats;
use crate::client::request_context::RequestType;
use crate::error::{VeniceError, VeniceResult};
use crate::meta::token_bucket::{Clock, SystemClock, TokenBucket};
use crate::metrics::MetricsSettings;
use log::warn;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, Weak};

/// Shared handle to the current token bucket, accessible by both
/// `RetryManager` and `RetryManagerStats` observable gauge callbacks.
pub(crate) type SharedTokenBucket = Arc<Mutex<Option<Arc<TokenBucket>>>>;

/// Refill interval for the retry token bucket.
///
/// **Java equivalent**: `RetryManager.TOKEN_BUCKET_REFILL_INTERVAL_IN_SECONDS` (= 1)
const TOKEN_BUCKET_REFILL_INTERVAL_SECS: u64 = 1;

/// Capacity multiple to accommodate retry bursts. For example, with a 10% retry budget
/// and a multiple of 5, up to 50% of requests can trigger retries for a short burst.
///
/// **Java equivalent**: `RetryManager.TOKEN_BUCKET_CAPACITY_MULTIPLE` (= 5)
const TOKEN_BUCKET_CAPACITY_MULTIPLE: i64 = 5;

/// Retry type dimension values, matching Java's `RequestRetryType`.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RequestRetryType {
    LongTailRetry,
    ErrorRetry,
}

impl RequestRetryType {
    /// **Java**: `RequestRetryType.getDimensionValue()`, the lowercase constant name.
    pub(crate) fn dimension_value(self) -> &'static str {
        match self {
            RequestRetryType::LongTailRetry => "long_tail_retry",
            RequestRetryType::ErrorRetry => "error_retry",
        }
    }
}

/// Token-bucket-based retry rate limiter.
///
/// Call [`record_request()`](RetryManager::record_request) on every user-facing request
/// and [`is_retry_allowed()`](RetryManager::is_retry_allowed) before issuing a retry.
/// A background tokio task periodically recalculates the token bucket based on observed QPS.
/// The first recorded request starts it, so building a manager needs no Tokio runtime, and
/// [`close()`](RetryManager::close) stops it.
///
/// **Java equivalent**: `com.linkedin.venice.meta.RetryManager`
pub(crate) struct RetryManager {
    /// Current retry token bucket, or `None` if not yet initialized.
    /// Shared with `RetryManagerStats` observable gauge callbacks.
    retry_token_bucket: SharedTokenBucket,
    /// Whether the retry budget feature is enabled.
    retry_budget_enabled: AtomicBool,
    /// Accumulated request count since the last token bucket update.
    request_count: AtomicI64,
    enforcement_window_ms: u64,
    retry_budget_percent_decimal: f64,
    /// Stats for recording rejected retries (OTel metrics).
    stats: Option<RetryManagerStats>,
    /// Mutable state guarded by the background task (single writer).
    update_state: Mutex<UpdateState>,
    /// Clock used for elapsed-time calculations during token bucket updates.
    clock: Arc<dyn Clock>,
    /// This manager, for the refill loop to hold without keeping the manager alive.
    weak_self: Weak<Self>,
    /// Whether the refill loop has been started or the manager closed, so a request checks
    /// `refill_loop` only once.
    refill_loop_settled: AtomicBool,
    /// The refill loop, started by the first recorded request and aborted by `close`.
    refill_loop: Mutex<RefillLoop>,
}

/// Where a manager's refill loop stands.
enum RefillLoop {
    NotStarted,
    Running(tokio::task::AbortHandle),
    Closed,
}

/// State used during periodic token bucket updates (single-writer via the background task).
struct UpdateState {
    last_update_time_ms: i64,
    previous_qps: i64,
}

impl RetryManager {
    /// Create a new `RetryManager`.
    ///
    /// - `store_name`: the Venice store name (used as a metric dimension).
    /// - `request_type`: request type (single_get, multi_get, etc.).
    /// - `retry_type`: the kind of retry this manager governs (long-tail or error).
    /// - `enforcement_window_ms`: how often (ms) the token bucket is recalculated.
    /// - `retry_budget_percent_decimal`: fraction of request QPS allowed as retries (e.g. 0.1 = 10%).
    ///
    /// If `enforcement_window_ms` or `retry_budget_percent_decimal` is 0, the retry budget
    /// is disabled and all retries are allowed unconditionally.
    ///
    /// # Errors
    /// * [`VeniceError::ConfigError`] — `retry_budget_percent_decimal` is not in [0.0, 1.0]
    ///
    /// **Java equivalent**: `RetryManager(MetricsRepository, String, String, RequestType, long, double, Clock, ScheduledExecutorService)`
    pub fn new(
        store_name: &str,
        request_type: RequestType,
        retry_type: RequestRetryType,
        enforcement_window_ms: u64,
        retry_budget_percent_decimal: f64,
        metrics_settings: &MetricsSettings,
    ) -> VeniceResult<Arc<Self>> {
        Self::with_clock(
            store_name,
            request_type,
            retry_type,
            enforcement_window_ms,
            retry_budget_percent_decimal,
            Arc::new(SystemClock::new()),
            metrics_settings,
        )
    }

    /// Create a new `RetryManager` with a custom clock.
    ///
    /// Used in tests to control time progression and in production to allow
    /// different clock implementations.
    ///
    /// **Java equivalent**: `RetryManager(MetricsRepository, String, String, RequestType, long, double, Clock, ScheduledExecutorService)`
    pub fn with_clock(
        store_name: &str,
        request_type: RequestType,
        retry_type: RequestRetryType,
        enforcement_window_ms: u64,
        retry_budget_percent_decimal: f64,
        clock: Arc<dyn Clock>,
        metrics_settings: &MetricsSettings,
    ) -> VeniceResult<Arc<Self>> {
        // **Java**: `ClientConfig.java:288-290` throws on a budget outside [0.0, 1.0]. Its
        // comparisons let NaN through, which then builds a token bucket that holds no token and
        // makes the first update fail and switch the budget off; NaN is rejected here instead.
        if !(0.0..=1.0).contains(&retry_budget_percent_decimal) {
            return Err(VeniceError::ConfigError(format!(
                "retry_budget_percentage must be in [0.0, 1.0], but got \
                 {retry_budget_percent_decimal}"
            )));
        }
        let enabled = enforcement_window_ms > 0 && retry_budget_percent_decimal > 0.0;

        let retry_token_bucket: SharedTokenBucket = Arc::new(Mutex::new(None));
        let stats = if enabled {
            Some(RetryManagerStats::new(
                store_name,
                request_type,
                retry_type,
                Arc::clone(&retry_token_bucket),
                metrics_settings,
            ))
        } else {
            None
        };
        // The refill loop is not started here: Java schedules it on the retry client's executor
        // in the constructor, but this constructor runs inside the synchronous
        // `AvroFastClient::from_store_client`, which may have no Tokio runtime to spawn on. The
        // first recorded request starts it instead (`start_refill_loop`).
        Ok(Self::build(
            enforcement_window_ms,
            retry_budget_percent_decimal,
            retry_token_bucket,
            stats,
            clock,
        ))
    }

    fn build(
        enforcement_window_ms: u64,
        retry_budget_percent_decimal: f64,
        retry_token_bucket: SharedTokenBucket,
        stats: Option<RetryManagerStats>,
        clock: Arc<dyn Clock>,
    ) -> Arc<Self> {
        let enabled = enforcement_window_ms > 0 && retry_budget_percent_decimal > 0.0;
        Arc::new_cyclic(|weak_self| Self {
            retry_token_bucket,
            retry_budget_enabled: AtomicBool::new(enabled),
            request_count: AtomicI64::new(0),
            enforcement_window_ms,
            retry_budget_percent_decimal,
            stats,
            update_state: Mutex::new(UpdateState {
                last_update_time_ms: clock.millis(),
                previous_qps: 0,
            }),
            clock,
            weak_self: weak_self.clone(),
            refill_loop_settled: AtomicBool::new(false),
            refill_loop: Mutex::new(RefillLoop::NotStarted),
        })
    }

    /// Create a `RetryManager` without starting the background update loop or stats.
    /// Used in tests to avoid races between the background task and manual updates.
    #[cfg(test)]
    fn new_for_test(
        enforcement_window_ms: u64,
        retry_budget_percent_decimal: f64,
        clock: Arc<dyn Clock>,
    ) -> Arc<Self> {
        let manager = Self::build(
            enforcement_window_ms,
            retry_budget_percent_decimal,
            Arc::new(Mutex::new(None)),
            None,
            clock,
        );
        manager.refill_loop_settled.store(true, Ordering::Release);
        manager
    }

    /// Like `new_for_test` but includes `RetryManagerStats` for OTel smoke testing.
    /// No background loop is started.
    #[cfg(test)]
    fn new_for_test_with_stats(
        store_name: &str,
        request_type: RequestType,
        retry_type: RequestRetryType,
        enforcement_window_ms: u64,
        retry_budget_percent_decimal: f64,
        clock: Arc<dyn Clock>,
    ) -> Arc<Self> {
        let enabled = enforcement_window_ms > 0 && retry_budget_percent_decimal > 0.0;
        let retry_token_bucket: SharedTokenBucket = Arc::new(Mutex::new(None));
        let stats = enabled.then(|| {
            RetryManagerStats::new(
                store_name,
                request_type,
                retry_type,
                Arc::clone(&retry_token_bucket),
                &MetricsSettings::default(),
            )
        });
        let manager = Self::build(
            enforcement_window_ms,
            retry_budget_percent_decimal,
            retry_token_bucket,
            stats,
            clock,
        );
        manager.refill_loop_settled.store(true, Ordering::Release);
        manager
    }

    /// Record a single user-facing request. Call this on every request so the retry
    /// budget tracks actual traffic volume.
    ///
    /// **Java equivalent**: `RetryManager.recordRequest()`
    pub fn record_request(&self) {
        if self.retry_budget_enabled.load(Ordering::Relaxed) {
            self.start_refill_loop();
            self.request_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Record multiple user-facing requests at once.
    ///
    /// **Java equivalent**: `RetryManager.recordRequests(int)`
    pub fn record_requests(&self, count: i64) {
        if self.retry_budget_enabled.load(Ordering::Relaxed) {
            self.start_refill_loop();
            self.request_count.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Start the refill loop on the current Tokio runtime, unless it is running, the manager is
    /// closed, or there is no runtime. The first window starts now, so the first update measures
    /// the request rate over a whole window, as Java's first update does from construction.
    fn start_refill_loop(&self) {
        if self.refill_loop_settled.load(Ordering::Acquire) {
            return;
        }
        let mut refill_loop = self.refill_loop.lock().unwrap_or_else(|e| e.into_inner());
        if !matches!(*refill_loop, RefillLoop::NotStarted) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        self.update_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_update_time_ms = self.clock.millis();
        // The loop holds a weak reference, so it does not keep the manager alive: it ends when
        // the manager is dropped, or when `close` aborts it.
        let task = runtime.spawn(Self::update_loop(self.weak_self.clone()));
        *refill_loop = RefillLoop::Running(task.abort_handle());
        self.refill_loop_settled.store(true, Ordering::Release);
    }

    /// Stop the refill loop for good. The token bucket stays as the last update left it.
    ///
    /// **Java**: `RetriableAvroGenericStoreClient.close()` shuts down the executor the update runs
    /// on (`RetriableAvroGenericStoreClient.java:358-359`).
    pub fn close(&self) {
        let mut refill_loop = self.refill_loop.lock().unwrap_or_else(|e| e.into_inner());
        if let RefillLoop::Running(task) = &*refill_loop {
            task.abort();
        }
        *refill_loop = RefillLoop::Closed;
        self.refill_loop_settled.store(true, Ordering::Release);
    }

    /// Check whether a retry (consuming 1 token) is allowed.
    ///
    /// Returns `true` if the retry budget is disabled, the token bucket hasn't been
    /// initialized yet (first enforcement window), or there are sufficient tokens.
    ///
    /// **Java equivalent**: `RetryManager.isRetryAllowed()`
    pub fn is_retry_allowed(&self) -> bool {
        self.is_retry_allowed_n(1)
    }

    /// Check whether `n` retries are allowed.
    ///
    /// **Java equivalent**: `RetryManager.isRetryAllowed(int)`
    pub fn is_retry_allowed_n(&self, n: i64) -> bool {
        if !self.retry_budget_enabled.load(Ordering::Relaxed) {
            return true;
        }
        let bucket = self
            .retry_token_bucket
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        match bucket {
            None => {
                // First enforcement window — no data yet, allow all retries.
                true
            }
            Some(b) => {
                let allowed = b.try_consume(n);
                if !allowed && let Some(stats) = &self.stats {
                    stats.record_rejected_retry(n as u64);
                }
                allowed
            }
        }
    }

    /// Get the current retry token bucket, if any.
    ///
    /// **Java equivalent**: `RetryManager.getRetryTokenBucket()`
    pub fn retry_token_bucket(&self) -> Option<Arc<TokenBucket>> {
        self.retry_token_bucket
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Background loop that periodically recalculates the retry token bucket.
    ///
    /// Uses a `Weak<Self>` so the task terminates naturally when the `RetryManager`
    /// is dropped (all strong `Arc` references gone), avoiding a permanent leak.
    ///
    /// **Java equivalent**: `RetryManager.updateRetryTokenBucket()` (scheduled via ScheduledExecutorService)
    async fn update_loop(weak: std::sync::Weak<Self>) {
        // Read enforcement_window_ms from the first successful upgrade.
        let enforcement_window_ms = match weak.upgrade() {
            Some(mgr) => mgr.enforcement_window_ms,
            None => return,
        };
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(enforcement_window_ms)).await;
            let Some(mgr) = weak.upgrade() else {
                // RetryManager has been dropped — exit the background task.
                return;
            };
            if !mgr.retry_budget_enabled.load(Ordering::Relaxed) {
                return;
            }
            if let Err(e) = mgr.update_retry_token_bucket() {
                warn!(
                    "Caught exception when trying to update retry budget, retry budget will be disabled: {e}"
                );
                mgr.retry_budget_enabled.store(false, Ordering::Relaxed);
                return;
            }
        }
    }

    /// Single iteration of the token bucket update.
    ///
    /// **Java equivalent**: `RetryManager.updateRetryTokenBucket()`
    fn update_retry_token_bucket(&self) -> Result<(), String> {
        let mut state = self.update_state.lock().unwrap_or_else(|e| e.into_inner());

        let now_ms = self.clock.millis();
        let elapsed_ms = (now_ms - state.last_update_time_ms) as u64;
        state.last_update_time_ms = now_ms;

        let request_count = self.request_count.swap(0, Ordering::Relaxed);
        if request_count <= 0 {
            return Ok(());
        }

        let elapsed_secs = elapsed_ms.max(1) as f64 / 1000.0;
        // Minimum QPS of 1 (ceil).
        let new_qps = (request_count as f64 / elapsed_secs).ceil() as i64;

        if state.previous_qps > 0 {
            let difference = (state.previous_qps - new_qps).unsigned_abs() as f64;
            let percent_change = difference / state.previous_qps as f64;
            if percent_change > 0.1 {
                // Only update if QPS changed by more than 10%.
                state.previous_qps = new_qps;
                self.update_token_bucket(new_qps);
            }
        } else {
            state.previous_qps = new_qps;
            self.update_token_bucket(new_qps);
        }

        Ok(())
    }

    /// Replace the current token bucket with one calibrated to `new_qps`.
    ///
    /// **Java equivalent**: `RetryManager.updateTokenBucket(long)`
    fn update_token_bucket(&self, new_qps: i64) {
        if new_qps <= 0 {
            return;
        }
        let new_retry_budget_qps =
            (new_qps as f64 * self.retry_budget_percent_decimal).ceil() as i64;
        let refill_amount =
            new_retry_budget_qps.saturating_mul(TOKEN_BUCKET_REFILL_INTERVAL_SECS as i64);
        // Saturates rather than overflowing for a request rate above a fifth of `i64::MAX`.
        let capacity = TOKEN_BUCKET_CAPACITY_MULTIPLE.saturating_mul(refill_amount);

        let new_bucket = Arc::new(TokenBucket::with_clock(
            capacity,
            refill_amount,
            TOKEN_BUCKET_REFILL_INTERVAL_SECS * 1000,
            Box::new(ArcClock(Arc::clone(&self.clock))),
        ));
        *self
            .retry_token_bucket
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(new_bucket);
    }

    /// Whether the retry budget feature is currently enabled.
    #[cfg(test)]
    fn is_enabled(&self) -> bool {
        self.retry_budget_enabled.load(Ordering::Relaxed)
    }
}

/// Adapter to use `Arc<dyn Clock>` where `Box<dyn Clock>` is needed.
struct ArcClock(Arc<dyn Clock>);

impl Clock for ArcClock {
    fn millis(&self) -> i64 {
        self.0.millis()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::token_bucket::MockClock;

    // -------------------------------------------------------------------------
    // Tests ported from Java: RetryManagerTest.java
    // -------------------------------------------------------------------------

    /// Helper to create a mock clock as `Arc<dyn Clock>`.
    fn mock_clock(initial_ms: i64) -> (Arc<MockClock>, Arc<dyn Clock>) {
        let mock = Arc::new(MockClock::new(initial_ms));
        let dyn_clock: Arc<dyn Clock> = Arc::clone(&mock) as Arc<dyn Clock>;
        (mock, dyn_clock)
    }

    /// **Java equivalent**: `RetryManagerTest.testRetryManagerDisabled()`
    ///
    /// When enforcement_window_ms=0, the retry budget is disabled:
    /// - Recording requests is a no-op.
    /// - All retries are allowed unconditionally.
    /// - No token bucket is created.
    #[tokio::test]
    async fn test_retry_manager_disabled() {
        let (_clock, dyn_clock) = mock_clock(1_000_000);
        let mgr = RetryManager::new_for_test(0, 0.1, dyn_clock);

        mgr.record_request();
        for _ in 0..10 {
            assert!(mgr.is_retry_allowed());
        }
        assert!(mgr.retry_token_bucket().is_none());
    }

    /// **Java equivalent**: `RetryManagerTest.testRetryManager()`
    ///
    /// Full lifecycle test with mock clock:
    /// 1. Record 50 requests over 1s window → QPS=50, budget=5/s, capacity=25.
    /// 2. All 25 retries succeed, then retries are rejected.
    /// 3. After advancing clock past refill interval, retries are allowed again.
    /// 4. Zero-request window is a no-op (bucket unchanged).
    /// 5. Recording 100 more requests increases the budget.
    #[tokio::test]
    async fn test_retry_manager() {
        let start: i64 = 1_000_000;
        let (clock, dyn_clock) = mock_clock(start);
        let mgr = RetryManager::new_for_test(1000, 0.1, dyn_clock);

        // Advance clock to end of first enforcement window
        clock.set(start + 1000);
        for _ in 0..50 {
            mgr.record_request();
        }
        mgr.update_retry_token_bucket().unwrap();

        // The retry budget should be set to 50 * 0.1 = 5
        // With refill interval of 1s and capacity multiple of 5 → capacity = 25
        let bucket = mgr.retry_token_bucket().unwrap();
        assert_eq!(
            bucket.amortized_refill_per_second() as i64,
            5,
            "retry_limit_per_seconds should be 5"
        );
        assert_eq!(
            bucket.stale_token_count(),
            25,
            "retries_remaining should be 25"
        );

        // Consume all 25 retries
        for _ in 0..25 {
            assert!(mgr.is_retry_allowed());
        }
        assert!(
            !mgr.is_retry_allowed(),
            "retries should be rejected after exhausting budget"
        );
        assert_eq!(
            mgr.retry_token_bucket().unwrap().stale_token_count(),
            0,
            "retries_remaining should be 0"
        );

        // Advance clock past refill interval → retries allowed again
        clock.set(start + 2001);
        assert!(
            mgr.is_retry_allowed(),
            "We should eventually be able to perform retries again"
        );

        // Make sure the empty request count kicks in (no requests recorded → no-op)
        clock.set(start + 3001);
        mgr.update_retry_token_bucket().unwrap();
        // Bucket should still exist but unchanged (no requests)
        assert!(mgr.retry_token_bucket().is_some());

        // Send more traffic
        clock.set(start + 4001);
        mgr.record_requests(100);
        mgr.update_retry_token_bucket().unwrap();
        // With 100 requests over 1s → QPS=100, budget=10/s, capacity=50
        assert!(
            mgr.is_retry_allowed_n(40),
            "should allow 40 retries with increased budget"
        );
    }

    /// **Java equivalent**: `RetryManagerTest.testRetryManagerWithMulti()`
    ///
    /// Verifies RetryManager works in low QPS high KPS (keys-per-second) scenarios:
    /// - 500 keys in a single multi-get → QPS=500, budget=50/s, capacity=250.
    /// - Requesting 500 retries fails (exceeds capacity).
    /// - Requesting 30 retries succeeds, leaving 220 remaining.
    #[tokio::test]
    async fn test_retry_manager_with_multi() {
        let start: i64 = 1_000_000;
        let (clock, dyn_clock) = mock_clock(start);
        let mgr = RetryManager::new_for_test(1000, 0.1, dyn_clock);

        clock.set(start + 1000);
        let multi_key_size: i64 = 500;
        mgr.record_requests(multi_key_size);
        mgr.update_retry_token_bucket().unwrap();

        // Retry budget KPS should be set to 500 * 0.1 = 50
        // Token bucket capacity should be 50 * 5 = 250
        let bucket = mgr.retry_token_bucket().unwrap();
        assert_eq!(
            bucket.amortized_refill_per_second() as i64,
            50,
            "retry_limit_per_seconds should be 50"
        );
        assert_eq!(
            bucket.stale_token_count(),
            250,
            "retries_remaining should be 250"
        );

        // Requesting more retries than capacity should fail
        assert!(
            !mgr.is_retry_allowed_n(multi_key_size),
            "500 retries should be rejected (only 250 capacity)"
        );

        // Requesting 30 retries should succeed
        assert!(mgr.is_retry_allowed_n(30), "30 retries should be allowed");
        assert_eq!(
            mgr.retry_token_bucket().unwrap().stale_token_count(),
            220,
            "retries_remaining should be 220 after consuming 30"
        );
    }

    /// **Java equivalent**: `RetryManagerTest.testRetryManagerOtelStats()`
    ///
    /// Verifies OTel metrics are recorded correctly (smoke test):
    /// - Target tokens gauge reports refill rate.
    /// - Remaining tokens gauge reports current token count.
    /// - Rejection counter records rejected retries.
    ///
    /// Uses mock clock + manual `update_retry_token_bucket()` for deterministic,
    /// fast execution (no real sleeps). The background loop is tested separately
    /// in `test_the_first_request_starts_the_refill_loop`.
    ///
    /// Note: We cannot validate OTel metric values in Rust without an in-memory
    /// exporter, so this test verifies the stats object can be created and called
    /// without panicking. The observable gauge and counter calls exercise the full
    /// OTel code path.
    #[tokio::test]
    async fn test_retry_manager_otel_stats() {
        let start: i64 = 1_000_000;
        let (clock, dyn_clock) = mock_clock(start);

        // Create manager with stats but no background task.
        let mgr = RetryManager::new_for_test_with_stats(
            "test-store",
            RequestType::SingleGet,
            RequestRetryType::LongTailRetry,
            1000,
            0.1,
            dyn_clock,
        );

        clock.set(start + 1000);

        // Record 50 requests to initialize token bucket
        for _ in 0..50 {
            mgr.record_request();
        }
        mgr.update_retry_token_bucket().unwrap();

        // Expected: QPS=50, budget=5/s, capacity=25
        let bucket = mgr.retry_token_bucket().unwrap();
        assert_eq!(bucket.amortized_refill_per_second() as i64, 5);
        assert_eq!(bucket.stale_token_count(), 25);

        // Consume all retries
        for _ in 0..25 {
            assert!(mgr.is_retry_allowed());
        }

        // Additional retries should be rejected (stats.record_rejected_retry called)
        assert!(!mgr.is_retry_allowed());
        assert!(!mgr.is_retry_allowed());

        // Verify remaining tokens is 0
        assert_eq!(mgr.retry_token_bucket().unwrap().stale_token_count(), 0);
    }

    // -------------------------------------------------------------------------
    // Additional Rust-specific unit tests
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_disabled_when_zero_budget() {
        let (_clock, dyn_clock) = mock_clock(0);
        let mgr = RetryManager::new_for_test(1000, 0.0, dyn_clock);
        assert!(!mgr.is_enabled());
        assert!(mgr.is_retry_allowed());
    }

    #[tokio::test]
    async fn test_record_request_increments_count() {
        let (_clock, dyn_clock) = mock_clock(0);
        let mgr = RetryManager::new_for_test(1000, 0.1, dyn_clock);
        mgr.record_request();
        mgr.record_request();
        mgr.record_requests(3);
        assert_eq!(mgr.request_count.load(Ordering::Relaxed), 5);
    }

    #[tokio::test]
    async fn test_record_request_noop_when_disabled() {
        let (_clock, dyn_clock) = mock_clock(0);
        let mgr = RetryManager::new_for_test(0, 0.0, dyn_clock);
        mgr.record_request();
        assert_eq!(mgr.request_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn test_no_update_when_zero_requests() {
        let (_clock, dyn_clock) = mock_clock(0);
        let mgr = RetryManager::new_for_test(100, 0.1, dyn_clock);
        mgr.update_retry_token_bucket().unwrap();
        assert!(mgr.retry_token_bucket().is_none());
    }

    #[tokio::test]
    async fn test_qps_change_below_threshold_does_not_update() {
        let start: i64 = 1_000_000;
        let (clock, dyn_clock) = mock_clock(start);
        let mgr = RetryManager::new_for_test(1000, 0.1, dyn_clock);

        // First update: establish baseline QPS.
        clock.set(start + 1000);
        mgr.record_requests(100);
        mgr.update_retry_token_bucket().unwrap();
        let bucket1_refill = mgr
            .retry_token_bucket()
            .unwrap()
            .amortized_refill_per_second();

        // Second update: same QPS (within 10%).
        clock.set(start + 2000);
        mgr.record_requests(100);
        mgr.update_retry_token_bucket().unwrap();
        let bucket2_refill = mgr
            .retry_token_bucket()
            .unwrap()
            .amortized_refill_per_second();

        // Bucket should not have changed (QPS change < 10%)
        assert!(
            (bucket1_refill - bucket2_refill).abs() < 0.001,
            "bucket should not update when QPS change < 10%: {bucket1_refill} vs {bucket2_refill}"
        );
    }

    /// A budget computed for a huge request rate saturates instead of overflowing the bucket
    /// capacity, which is five times the refill amount.
    #[tokio::test]
    async fn test_a_huge_budget_saturates_the_bucket_capacity() {
        let (_clock, dyn_clock) = mock_clock(0);
        let mgr = RetryManager::new_for_test(1000, 1.0, dyn_clock);
        mgr.update_token_bucket(i64::MAX);
        assert_eq!(
            mgr.retry_token_bucket().unwrap().stale_token_count(),
            i64::MAX
        );
    }

    /// The refill loop starts with the first request, not in the constructor, so a manager built
    /// outside a Tokio runtime, as the synchronous `AvroFastClient::from_store_client` can build
    /// one, does not panic.
    #[test]
    fn test_a_manager_built_outside_a_runtime_does_not_panic() {
        let mgr = RetryManager::new(
            "store",
            RequestType::SingleGet,
            RequestRetryType::LongTailRetry,
            50,
            0.1,
            &MetricsSettings::default(),
        )
        .unwrap();
        assert!(mgr.is_enabled());
    }

    #[tokio::test(start_paused = true)]
    async fn test_the_first_request_starts_the_refill_loop() {
        let mgr = RetryManager::new(
            "store",
            RequestType::SingleGet,
            RequestRetryType::LongTailRetry,
            50,
            0.1,
            &MetricsSettings::default(),
        )
        .unwrap();
        assert!(mgr.is_enabled());
        mgr.record_requests(1000);
        // Advance paused time past the enforcement window (50ms) so the
        // background task fires deterministically, without real-time sleeps.
        // Use sleep (instant with paused time) to yield control and let the
        // spawned background task progress through its wake → upgrade → update cycle.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(mgr.retry_token_bucket().is_some());
    }
}
