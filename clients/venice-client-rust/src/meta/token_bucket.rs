//! High-performance token bucket rate limiter.
//!
//! Uses atomic operations to avoid auxiliary threads and maintain lock-free performance
//! for large numbers of buckets.
//!
//! **Java equivalent**: `com.linkedin.venice.throttle.TokenBucket`

use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};
use tokio::time::Instant;

/// Clock trait for testability.
///
/// Production code uses [`SystemClock`] (backed by `Instant`), while tests can
/// inject a [`MockClock`] to control time progression.
///
/// **Java equivalent**: `java.time.Clock` parameter in `TokenBucket` constructor.
pub(crate) trait Clock: Send + Sync {
    /// Current time in milliseconds (monotonic, relative to an unspecified epoch).
    fn millis(&self) -> i64;
}

/// Real-time clock backed by `tokio::time::Instant`.
pub(crate) struct SystemClock {
    epoch: Instant,
}

impl SystemClock {
    pub fn new() -> Self {
        Self {
            epoch: Instant::now(),
        }
    }
}

impl Clock for SystemClock {
    fn millis(&self) -> i64 {
        self.epoch.elapsed().as_millis() as i64
    }
}

/// Mock clock for deterministic tests.
///
/// **Java equivalent**: `Mockito.mock(Clock.class)` with `doReturn(time).when(mockClock).millis()`
#[cfg(test)]
pub(crate) struct MockClock {
    time_ms: AtomicI64,
}

#[cfg(test)]
impl MockClock {
    pub fn new(initial_ms: i64) -> Self {
        Self {
            time_ms: AtomicI64::new(initial_ms),
        }
    }

    pub fn set(&self, ms: i64) {
        self.time_ms.store(ms, Ordering::Release);
    }

    pub fn advance(&self, ms: i64) {
        self.time_ms.fetch_add(ms, Ordering::Relaxed);
    }
}

#[cfg(test)]
impl Clock for MockClock {
    fn millis(&self) -> i64 {
        self.time_ms.load(Ordering::Acquire)
    }
}

/// A token bucket rate limiter using atomic operations for high performance.
///
/// Tokens are consumed atomically and refilled lazily on the next `try_consume()` call
/// when the refill interval has elapsed. This avoids needing a background timer thread
/// per bucket.
///
/// **Java equivalent**: `com.linkedin.venice.throttle.TokenBucket`
pub(crate) struct TokenBucket {
    capacity: i64,
    refill_amount: i64,
    refill_interval_ms: u64,
    refill_per_second: f64,
    clock: Box<dyn Clock>,
    tokens: AtomicI64,
    tokens_requested_since_last_refill: AtomicI64,
    /// Guards refill updates so only one thread computes the refill at a time.
    refill_lock: Mutex<()>,
    /// Milliseconds (from clock) of the previous refill.
    previous_refill_time_ms: AtomicI64,
    /// Milliseconds (from clock) of the next scheduled refill.
    next_update_time_ms: AtomicI64,
}

impl TokenBucket {
    /// Create a new token bucket with the system clock.
    ///
    /// - `capacity`: maximum number of tokens the bucket can hold.
    /// - `refill_amount`: tokens added per refill interval.
    /// - `refill_interval_ms`: interval between refills, in milliseconds.
    ///
    /// **Java equivalent**: `TokenBucket(long capacity, long refillAmount, long refillInterval, TimeUnit refillUnit, Clock clock)`
    pub fn new(capacity: i64, refill_amount: i64, refill_interval_ms: u64) -> Self {
        Self::with_clock(
            capacity,
            refill_amount,
            refill_interval_ms,
            Box::new(SystemClock::new()),
        )
    }

    /// Create a new token bucket with a custom clock (for testing).
    ///
    /// **Java equivalent**: `TokenBucket(long, long, long, TimeUnit, Clock)` constructor used in tests.
    pub fn with_clock(
        capacity: i64,
        refill_amount: i64,
        refill_interval_ms: u64,
        clock: Box<dyn Clock>,
    ) -> Self {
        assert!(capacity > 0, "capacity must be > 0, got {capacity}");
        assert!(
            refill_amount > 0,
            "refill_amount must be > 0, got {refill_amount}"
        );
        assert!(
            refill_interval_ms > 0,
            "refill_interval_ms must be > 0, got {refill_interval_ms}"
        );

        let refill_per_second = (refill_amount as f64) / (refill_interval_ms as f64 / 1000.0);
        let now = clock.millis();

        Self {
            capacity,
            refill_amount,
            refill_interval_ms,
            refill_per_second,
            tokens: AtomicI64::new(capacity),
            tokens_requested_since_last_refill: AtomicI64::new(0),
            refill_lock: Mutex::new(()),
            previous_refill_time_ms: AtomicI64::new(now),
            next_update_time_ms: AtomicI64::new(now + refill_interval_ms as i64),
            clock,
        }
    }

    /// Refill tokens if the refill interval has elapsed.
    ///
    /// Uses a mutex to prevent multiple threads from refilling simultaneously,
    /// matching Java's `synchronized (this)` block in `TokenBucket.update()`.
    fn update(&self) {
        let now = self.clock.millis();
        if now > self.next_update_time_ms.load(Ordering::Acquire) {
            let _guard = self.refill_lock.lock().unwrap_or_else(|e| e.into_inner());
            let time_now = self.clock.millis();
            let next_update = self.next_update_time_ms.load(Ordering::Acquire);
            if time_now > next_update {
                let refill_count = (time_now - next_update) as u64 / self.refill_interval_ms + 1;
                let total_refill = refill_count as i64 * self.refill_amount;
                let cap = self.capacity;
                self.tokens
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |existing| {
                        let new_tokens = existing + total_refill;
                        Some(new_tokens.min(cap))
                    })
                    .ok();
                self.previous_refill_time_ms
                    .store(time_now, Ordering::Release);
                self.tokens_requested_since_last_refill
                    .store(0, Ordering::Release);
                self.next_update_time_ms
                    .store(time_now + self.refill_interval_ms as i64, Ordering::Release);
            }
        }
    }

    /// Attempt to consume `tokens_to_consume` tokens from the bucket.
    ///
    /// Returns `true` if the tokens were consumed, `false` if there were insufficient
    /// tokens. On failure, triggers a refill and retries once.
    ///
    /// **Java equivalent**: `TokenBucket.tryConsume(long)`
    pub fn try_consume(&self, tokens_to_consume: i64) -> bool {
        self.tokens_requested_since_last_refill
            .fetch_add(tokens_to_consume, Ordering::Relaxed);
        if self.no_retry_try_consume(tokens_to_consume) {
            return true;
        }
        self.update();
        self.no_retry_try_consume(tokens_to_consume)
    }

    /// Single attempt to consume tokens without triggering a refill.
    ///
    /// Uses a load + compare_exchange_weak loop that returns `false` immediately
    /// (without writing) when tokens are insufficient, avoiding unnecessary CAS
    /// contention on the fast-reject hot path when the bucket is exhausted.
    fn no_retry_try_consume(&self, tokens_to_consume: i64) -> bool {
        loop {
            let existing = self.tokens.load(Ordering::SeqCst);
            if tokens_to_consume > existing {
                // Insufficient tokens — reject without a CAS write.
                return false;
            }
            // Attempt to consume. On spurious CAS failure, retry the loop.
            if self
                .tokens
                .compare_exchange_weak(
                    existing,
                    existing - tokens_to_consume,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Current token count without triggering a refill.
    ///
    /// **Java equivalent**: `TokenBucket.getStaleTokenCount()`
    pub fn stale_token_count(&self) -> i64 {
        self.tokens.load(Ordering::Relaxed)
    }

    /// Amortized refill rate in tokens per second.
    ///
    /// **Java equivalent**: `TokenBucket.getAmortizedRefillPerSecond()`
    pub fn amortized_refill_per_second(&self) -> f64 {
        self.refill_per_second
    }

    /// Stale usage ratio: ratio of requested tokens per second to refill rate.
    ///
    /// **Java equivalent**: `TokenBucket.getStaleUsageRatio()`
    pub fn stale_usage_ratio(&self) -> f64 {
        let time_since_last_refill_secs =
            (self.clock.millis() - self.previous_refill_time_ms.load(Ordering::Relaxed)) / 1000;
        if time_since_last_refill_secs > 0 {
            (self
                .tokens_requested_since_last_refill
                .load(Ordering::Relaxed) as f64
                / time_since_last_refill_secs as f64)
                / self.refill_per_second
        } else {
            0.0
        }
    }

    /// Maximum capacity of the bucket.
    ///
    /// **Java equivalent**: `TokenBucket.getCapacity()`
    pub fn capacity(&self) -> i64 {
        self.capacity
    }

    /// Refill amount per interval.
    ///
    /// **Java equivalent**: `TokenBucket.getRefillAmount()`
    pub fn refill_amount(&self) -> i64 {
        self.refill_amount
    }

    /// Refill interval in milliseconds.
    ///
    /// **Java equivalent**: `TokenBucket.getEnforcementInterval()`
    pub fn enforcement_interval(&self) -> u64 {
        self.refill_interval_ms
    }

    /// Create a token bucket from an RCU (Request Capacity Units) per second specification.
    ///
    /// **Java equivalent**: `TokenBucket.tokenBucketFromRcuPerSecond(long, double, long, int, Clock)`
    pub fn from_rcu_per_second(
        total_rcu_per_second: i64,
        this_bucket_proportion: f64,
        enforcement_interval_ms: u64,
        enforcement_capacity_multiple: i64,
        clock: Box<dyn Clock>,
    ) -> Self {
        let total_rcu_per_ms = total_rcu_per_second as f64 / 1000.0;
        let total_refill_amount = (total_rcu_per_ms * enforcement_interval_ms as f64).ceil() as i64;
        let total_capacity = total_refill_amount * enforcement_capacity_multiple;

        let this_refill_amount =
            (total_refill_amount as f64 * this_bucket_proportion).ceil() as i64;
        let this_capacity = (total_capacity as f64 * this_bucket_proportion).ceil() as i64;

        Self::with_clock(
            this_capacity,
            this_refill_amount,
            enforcement_interval_ms,
            clock,
        )
    }
}

// TokenBucket is automatically Send + Sync because all fields are:
// - AtomicI64: Send + Sync
// - Mutex<()>: Send + Sync
// - Box<dyn Clock>: Send + Sync (Clock trait requires Send + Sync)
// - i64, u64, f64: Send + Sync

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    // -------------------------------------------------------------------------
    // Tests ported from Java: TokenBucketTest.java
    // -------------------------------------------------------------------------

    /// **Java equivalent**: `TokenBucketTest.testConsume()`
    ///
    /// Tests core consume/refill behavior with a mock clock:
    /// 1. Bucket starts at capacity (100).
    /// 2. Consuming 80 succeeds, leaves 20.
    /// 3. Consuming 40 fails (only 20 available), leaves 20 unchanged.
    /// 4. Stale usage ratio is 0 when no time has passed.
    /// 5. After advancing clock 3.5s (3 refills of 10 → +30, bucket at 50),
    ///    stale usage ratio matches expected formula.
    /// 6. Consuming 40 succeeds after refill, leaves 10.
    #[test]
    fn test_consume() {
        let start: i64 = 1_000_000; // arbitrary epoch
        let clock = Arc::new(MockClock::new(start));

        let capacity: i64 = 100;
        let refill_amount: i64 = 10;

        // Clone clock Arc and wrap in a Box via a thin adapter.
        let clock_clone = Arc::clone(&clock);
        let bucket = TokenBucket::with_clock(
            capacity,
            refill_amount,
            1000, // 1 second
            Box::new(SharedMockClock(clock_clone)),
        );

        // "TokenBucket must start with full capacity"
        assert_eq!(
            bucket.stale_token_count(),
            capacity,
            "TokenBucket must start with full capacity"
        );

        // "TokenBucket must allow consuming available tokens"
        assert!(
            bucket.try_consume(80),
            "TokenBucket must allow consuming available tokens"
        );

        // "After consuming tokens, the remaining tokens in the bucket must be reduced"
        assert_eq!(
            bucket.stale_token_count(),
            20,
            "After consuming tokens, the remaining tokens in the bucket must be reduced"
        );

        // "TokenBucket must not allow consuming more tokens than available"
        assert!(
            !bucket.try_consume(40),
            "TokenBucket must not allow consuming more tokens than available"
        );

        // "After failing to consume tokens, the remaining tokens in the bucket must be unchanged"
        assert_eq!(
            bucket.stale_token_count(),
            20,
            "After failing to consume tokens, the remaining tokens in the bucket must be unchanged"
        );

        // "Stale usage ratio should be zero since time hasn't moved"
        assert_eq!(
            bucket.stale_usage_ratio(),
            0.0,
            "Stale usage ratio should be zero since time hasn't moved"
        );

        // Advance clock 3.5 seconds → 3 refills of 10 each = +30, bucket goes from 20 to 50.
        clock.set(start + 3500);

        // Check stale usage ratio matches Java's formula:
        //   (tokens_requested_since_last_refill / seconds_since_last_refill) / refill_per_second
        // tokens_requested = 80 + 40 = 120 (both successful and failed attempts)
        // seconds_since_last_refill = 3500ms → 3s (integer division)
        let expected_ratio =
            (120.0 / (3500_f64 / 1000.0).floor()) / bucket.amortized_refill_per_second();
        assert_eq!(bucket.stale_usage_ratio(), expected_ratio);

        // "After refill, bucket must support consumption"
        assert!(
            bucket.try_consume(40),
            "After refill, bucket must support consumption"
        );

        // "After refill and consumption, bucket must have correct tokens"
        assert_eq!(
            bucket.stale_token_count(),
            10,
            "After refill and consumption, bucket must have correct tokens"
        );
    }

    /// **Java equivalent**: `TokenBucketTest.testTokenBucketFromRcuPerSecond()`
    ///
    /// Tests the factory method that creates a token bucket from RCU specs:
    /// 1. With 1000 RCU/s, 50% proportion, 1s interval, 5x capacity multiple →
    ///    refill=500, capacity=2500.
    /// 2. Zero RCU/s with proportion 0.5 should panic (capacity=0).
    /// 3. With 2000 RCU/s, 100% proportion, 500ms interval, 3x capacity →
    ///    refill=1000, capacity=3000.
    #[test]
    fn test_token_bucket_from_rcu_per_second() {
        let total_rcu_per_second: i64 = 1000;
        let bucket_proportion: f64 = 0.5;
        let enforcement_interval_ms: u64 = 1000;
        let enforcement_capacity_multiple: i64 = 5;

        let bucket = TokenBucket::from_rcu_per_second(
            total_rcu_per_second,
            bucket_proportion,
            enforcement_interval_ms,
            enforcement_capacity_multiple,
            Box::new(SystemClock::new()),
        );

        let expected_refill: i64 = 500; // ceil(1000 / 1000.0 * 1000 * 0.5)
        let expected_capacity: i64 = 2500; // 500 * 5

        assert_eq!(bucket.capacity(), expected_capacity);
        assert_eq!(bucket.refill_amount(), expected_refill);
        assert_eq!(bucket.enforcement_interval(), enforcement_interval_ms);

        // Zero RCU → capacity=0 → should panic
        // Java: Assert.expectThrows(IllegalArgumentException.class, ...)
        let result = std::panic::catch_unwind(|| {
            TokenBucket::from_rcu_per_second(0, 0.5, 1000, 1, Box::new(SystemClock::new()));
        });
        assert!(result.is_err(), "Zero RCU should panic with capacity=0");

        // 100% bucket proportion should match the total RCU
        let total_rcu_per_second: i64 = 2000;
        let bucket_proportion: f64 = 1.0;
        let enforcement_interval_ms: u64 = 500;
        let enforcement_capacity_multiple: i64 = 3;

        let bucket = TokenBucket::from_rcu_per_second(
            total_rcu_per_second,
            bucket_proportion,
            enforcement_interval_ms,
            enforcement_capacity_multiple,
            Box::new(SystemClock::new()),
        );

        let expected_refill: i64 = 1000; // ceil(2000 / 1000.0 * 500 * 1.0)
        let expected_capacity: i64 = expected_refill * enforcement_capacity_multiple;
        assert_eq!(bucket.capacity(), expected_capacity);
        assert_eq!(bucket.refill_amount(), expected_refill);
    }

    // -------------------------------------------------------------------------
    // Adapter to share MockClock via Arc while satisfying Box<dyn Clock>.
    // -------------------------------------------------------------------------

    /// Thin wrapper so an `Arc<MockClock>` can be boxed as `Box<dyn Clock>`.
    struct SharedMockClock(Arc<MockClock>);

    impl Clock for SharedMockClock {
        fn millis(&self) -> i64 {
            self.0.millis()
        }
    }

    // -------------------------------------------------------------------------
    // Additional Rust-specific unit tests
    // -------------------------------------------------------------------------

    #[test]
    fn test_new_starts_at_capacity() {
        let bucket = TokenBucket::new(100, 10, 1000);
        assert_eq!(bucket.stale_token_count(), 100);
    }

    #[test]
    fn test_try_consume_success() {
        let bucket = TokenBucket::new(100, 10, 1000);
        assert!(bucket.try_consume(50));
        assert_eq!(bucket.stale_token_count(), 50);
    }

    #[test]
    fn test_try_consume_exact_capacity() {
        let bucket = TokenBucket::new(100, 10, 1000);
        assert!(bucket.try_consume(100));
        assert_eq!(bucket.stale_token_count(), 0);
    }

    #[test]
    fn test_try_consume_insufficient_tokens_no_refill() {
        // refill interval is very long so no refill will happen
        let bucket = TokenBucket::new(10, 5, 60_000);
        assert!(bucket.try_consume(10));
        // All tokens consumed, no refill expected
        assert!(!bucket.try_consume(1));
        assert_eq!(bucket.stale_token_count(), 0);
    }

    #[test]
    fn test_try_consume_refills_after_interval() {
        let bucket = TokenBucket::new(100, 50, 50);
        // Drain all tokens
        assert!(bucket.try_consume(100));
        assert_eq!(bucket.stale_token_count(), 0);
        // Wait for refill
        thread::sleep(Duration::from_millis(80));
        // Next try_consume should trigger refill and succeed
        assert!(bucket.try_consume(1));
        assert!(bucket.stale_token_count() > 0);
    }

    #[test]
    fn test_refill_does_not_exceed_capacity() {
        let bucket = TokenBucket::new(20, 10, 50);
        // Consume a small amount
        assert!(bucket.try_consume(5));
        // Wait for multiple refill intervals
        thread::sleep(Duration::from_millis(200));
        bucket.try_consume(0);
        assert!(bucket.stale_token_count() <= 20);
    }

    #[test]
    fn test_amortized_refill_per_second() {
        let bucket = TokenBucket::new(100, 10, 1000);
        let rps = bucket.amortized_refill_per_second();
        assert!((rps - 10.0).abs() < 0.001);
    }

    #[test]
    fn test_amortized_refill_per_second_sub_second_interval() {
        let bucket = TokenBucket::new(100, 5, 500);
        let rps = bucket.amortized_refill_per_second();
        assert!((rps - 10.0).abs() < 0.001);
    }

    #[test]
    #[should_panic(expected = "capacity must be > 0")]
    fn test_new_zero_capacity_panics() {
        TokenBucket::new(0, 10, 1000);
    }

    #[test]
    #[should_panic(expected = "refill_amount must be > 0")]
    fn test_new_zero_refill_amount_panics() {
        TokenBucket::new(100, 0, 1000);
    }

    #[test]
    #[should_panic(expected = "refill_interval_ms must be > 0")]
    fn test_new_zero_refill_interval_panics() {
        TokenBucket::new(100, 10, 0);
    }

    #[test]
    fn test_concurrent_consume() {
        let bucket = Arc::new(TokenBucket::new(1000, 100, 1000));
        let mut handles = vec![];
        for _ in 0..10 {
            let b = Arc::clone(&bucket);
            handles.push(thread::spawn(move || {
                let mut consumed = 0;
                for _ in 0..100 {
                    if b.try_consume(1) {
                        consumed += 1;
                    }
                }
                consumed
            }));
        }
        let total: i64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
        // All 1000 tokens should have been consumed (no refill in 1s interval)
        assert_eq!(total, 1000);
    }
}
