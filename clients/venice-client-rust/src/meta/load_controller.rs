//! Client-side load shedding, per storage instance and per store.
//!
//! Java: `com.linkedin.venice.reliability.LoadController`,
//! `com.linkedin.venice.fastclient.meta.InstanceLoadController` and
//! `com.linkedin.venice.fastclient.meta.StoreLoadController`.
//!
//! Borrows the adaptive-throttling idea from
//! <https://sre.google/sre-book/handling-overload/>: track request and accept rates over a
//! sliding window, and once a server starts signalling overload, reject a proportion of requests
//! on the client side before they are sent.
//!
//! ```text
//! rejection_ratio = max(0, (requests - accept_multiplier * accepts) / (requests + 1))
//! ```
//!
//! [`InstanceLoadController`] keeps one of these per replica and reacts to a replica answering
//! `529`. [`StoreLoadController`] keeps one for the store and reacts to `429`, the status servers
//! return when the store is over its read quota.
//!
//! Both are disabled by default, matching Java.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};

use dashmap::DashMap;
use log::warn;
use tokio::time::Instant;

use crate::config::ClientConfig;
use crate::meta::instance_health_monitor_config::{
    DEFAULT_LOAD_CONTROLLER_ACCEPT_MULTIPLIER, DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO,
    InstanceHealthMonitorConfig,
};

/// HTTP status a Venice server returns when it is shedding load.
/// Java: `HttpConstants.SC_SERVICE_OVERLOADED` (HttpConstants.java)
pub(crate) const SC_SERVICE_OVERLOADED: i32 = 529;

/// Tehuti's `MetricConfig` default `samples`, which Java's `LoadController` does not override.
/// A sample expires at `timeWindowMs * samples`, so the retention horizon is this multiple of the
/// configured window size.
///
/// This is also the bucket count: Tehuti resets whole samples round-robin, so evidence recorded
/// just before a boundary survives one further sample and no longer.
///
/// The expiry schedules are not identical. Tehuti anchors a sample at the record that rolls it
/// over and coalesces every later record into that same sample, so they all expire together,
/// `samples * window` after the anchor. These buckets sit on a fixed grid, so each slot expires
/// on its own schedule. Under continuous traffic the two coincide, since a record then arrives
/// in every bucket. Under sparse traffic they differ in both directions: a record sharing a
/// Tehuti sample with an older one is forgotten sooner here, and one that would have shared a
/// sample is forgotten later. Neither client holds evidence beyond `samples * window` from the
/// sample or slot that carried it.
const TEHUTI_DEFAULT_SAMPLES: u64 = 2;
/// How often an overloaded instance may be warned about, matching the fixed duration Java's
/// `RedundantExceptionFilter` uses.
const OVERLOAD_LOG_INTERVAL_MS: u64 = 60_000;

/// Uniform sample in `[0, 1)`.
///
/// Java uses `Math.random()`; SplitMix64 is the equivalent for a coin flip per request.
pub(crate) fn next_random(state: &AtomicU64) -> f64 {
    let mut z = state
        .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
        .wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    // Top 53 bits give a uniform double in [0, 1).
    (z >> 11) as f64 / (1u64 << 53) as f64
}

/// Distinct starting seed for each [`InstanceLoadController`]'s sampler.
pub(crate) fn next_rng_seed() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    nanos
        ^ COUNTER
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
            .wrapping_mul(0xBF58_476D_1CE4_E5B9)
}

/// Count over a sliding window, kept as a ring of per-bucket counters.
///
/// Java uses Tehuti's `SampledCount` with a `MetricConfig` time window; this is the same idea
/// with a fixed bucket count.
///
/// Each bucket packs its epoch and count into one atomic word. Rolling a stale bucket and
/// counting the sample that rolled it must be a single transition, so that a concurrent
/// increment either lands in the old epoch or in the reset one, never between the two.
#[derive(Debug)]
struct SlidingWindowCounter {
    buckets: Vec<AtomicU64>,
    bucket_ms: u64,
}

/// Bits reserved for a bucket's sample count; the rest hold its epoch.
///
/// Counts saturate rather than wrap, at 16,777,215 per bucket. Java's Tehuti counter is a
/// `double` and does not saturate, so a bucket sustaining more than ~559k requests per second at
/// the default window would under-report offered load here and shed less than Java would.
const COUNT_BITS: u32 = 24;
const COUNT_MASK: u64 = (1 << COUNT_BITS) - 1;

fn pack(epoch: u64, count: u64) -> u64 {
    (epoch << COUNT_BITS) | count.min(COUNT_MASK)
}

fn unpack(packed: u64) -> (u64, u64) {
    (packed >> COUNT_BITS, packed & COUNT_MASK)
}

impl SlidingWindowCounter {
    fn new(window_ms: u64) -> Self {
        let bucket_ms = (window_ms / TEHUTI_DEFAULT_SAMPLES).max(1);
        Self {
            // Epoch `0` with count `0` contributes nothing, so untouched buckets need no
            // separate "empty" marker.
            buckets: (0..TEHUTI_DEFAULT_SAMPLES)
                .map(|_| AtomicU64::new(0))
                .collect(),
            bucket_ms,
        }
    }

    fn record(&self, now_ms: u64) {
        let epoch = now_ms / self.bucket_ms;
        let slot = &self.buckets[(epoch % TEHUTI_DEFAULT_SAMPLES) as usize];
        let mut observed = slot.load(Ordering::Acquire);
        loop {
            let (slot_epoch, count) = unpack(observed);
            let next = if slot_epoch == epoch {
                pack(epoch, count.saturating_add(1))
            } else if epoch > slot_epoch {
                // The bucket belongs to an older window: replace it with this sample.
                pack(epoch, 1)
            } else {
                // Another thread already rolled this slot forward. Rewinding it would throw away
                // the newer samples, so drop this one instead.
                return;
            };
            match slot.compare_exchange_weak(observed, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(current) => observed = current,
            }
        }
    }

    fn sum(&self, now_ms: u64) -> f64 {
        let current_epoch = now_ms / self.bucket_ms;
        let oldest_valid = current_epoch.saturating_sub(TEHUTI_DEFAULT_SAMPLES - 1);
        self.buckets
            .iter()
            .map(|slot| {
                let (epoch, count) = unpack(slot.load(Ordering::Acquire));
                if epoch >= oldest_valid && epoch <= current_epoch {
                    count as f64
                } else {
                    0.0
                }
            })
            .sum()
    }
}

/// Tracks the overload status of a single instance.
///
/// Java: `LoadController` (LoadController.java)
#[derive(Debug)]
pub(crate) struct LoadControllerCore {
    requests: SlidingWindowCounter,
    accepts: SlidingWindowCounter,
    accept_multiplier: f64,
    max_rejection_ratio: f64,
    update_interval_ms: u64,

    /// Earliest time at which the cached ratio may be recomputed.
    next_update_ms: AtomicU64,

    /// Cached rejection ratio, stored as `f64::to_bits`.
    rejection_ratio_bits: AtomicU64,
    /// Clock reading when this controller was created; bucket epochs are relative to it.
    created_at_ms: u64,
}

impl LoadControllerCore {
    pub(crate) fn new(
        window_size_secs: u64,
        update_interval_secs: u64,
        max_rejection_ratio: f64,
        accept_multiplier: f64,
        created_at_ms: u64,
    ) -> Self {
        // `ClientConfigBuilder` rejects an interval that is not smaller than the window, as
        // Java's `LoadController` constructor does. `InstanceHealthMonitorConfig` and
        // `ClientConfig` are public and bypass that check, so the interval is capped here
        // instead. Zero is left alone: Java accepts it and schedules the next update at
        // `now + 0`, recomputing on every read.
        //
        // Java's window is an `int` number of seconds, so it is capped there too, which also
        // keeps the conversions to milliseconds below from overflowing.
        let window_secs = window_size_secs.clamp(1, i32::MAX as u64);
        let update_interval_secs = update_interval_secs.min(window_secs - 1);
        // The same escape hatch admits a non-finite ratio or multiplier. Rust's `f64::min` and
        // `max` ignore NaN where Java's `Math.min`/`max` propagate it, so a NaN ceiling would
        // lift the cap here while disabling shedding entirely in Java.
        let max_rejection_ratio = if (0.0..=1.0).contains(&max_rejection_ratio) {
            max_rejection_ratio
        } else {
            warn!(
                "loadControllerMaxRejectionRatio {max_rejection_ratio} is outside 0.0..=1.0; \
                 using the default {DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO}"
            );
            DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO
        };
        let accept_multiplier = if accept_multiplier.is_finite() && accept_multiplier >= 0.0 {
            accept_multiplier
        } else {
            warn!(
                "loadControllerAcceptMultiplier {accept_multiplier} is negative or non-finite; \
                 using the default {DEFAULT_LOAD_CONTROLLER_ACCEPT_MULTIPLIER}"
            );
            DEFAULT_LOAD_CONTROLLER_ACCEPT_MULTIPLIER
        };
        // Java builds `new MetricConfig().timeWindow(windowSizeInSec, SECONDS)` and leaves
        // `samples` at Tehuti's default. The configured window is the granularity of ageing, not
        // its horizon: see `TEHUTI_DEFAULT_SAMPLES`.
        let window_ms = window_secs * 1000 * TEHUTI_DEFAULT_SAMPLES;
        Self {
            requests: SlidingWindowCounter::new(window_ms),
            accepts: SlidingWindowCounter::new(window_ms),
            accept_multiplier,
            max_rejection_ratio,
            update_interval_ms: update_interval_secs * 1000,
            next_update_ms: AtomicU64::new(0),
            rejection_ratio_bits: AtomicU64::new(0),
            created_at_ms,
        }
    }

    /// Time since this controller was created.
    ///
    /// Bucket boundaries are anchored per instance, so every instance gets a full retention
    /// horizon from its own first sighting. This matches Tehuti, where `SampledStat` seeds its
    /// samples when the controller is constructed and each instance's controller is constructed
    /// lazily on its first response.
    fn elapsed_ms(&self, now_ms: u64) -> u64 {
        now_ms.saturating_sub(self.created_at_ms)
    }

    pub(crate) fn record_request(&self, now_ms: u64) {
        self.requests.record(self.elapsed_ms(now_ms));
    }

    pub(crate) fn record_accept(&self, now_ms: u64) {
        self.accepts.record(self.elapsed_ms(now_ms));
    }

    /// Whether to shed this request. Recording the shed request is the caller's job, matching
    /// Java, where `LoadController.shouldRejectRequest` records nothing: `InstanceLoadController`
    /// records it in its own wrapper, and for the store-level controller
    /// `LoadControlledAvroGenericStoreClient` calls `recordRejectedRequest` on the reject path.
    ///
    /// Java: `LoadController.shouldRejectRequest`
    pub(crate) fn should_reject(&self, ratio: f64, sample: impl FnOnce() -> f64) -> bool {
        if ratio == 0.0 {
            false
        } else if ratio >= 1.0 {
            true
        } else {
            sample() < ratio
        }
    }

    /// The cached ratio, recomputed at most once per update interval.
    ///
    /// Diverges from Java, deliberately: Java recomputes inside a `synchronized` block, so a
    /// concurrent caller blocks and then reads the fresh value. This is on the routing hot path
    /// and is called once per candidate replica per routing decision, so it publishes the next
    /// deadline with a CAS instead and lets callers that lose it read the previous value. A
    /// caller that wins the CAS but is descheduled before storing can also publish its result
    /// after a later one, so the cached value is approximate rather than bounded by a single
    /// interval; the ratio is a shedding heuristic, not an accounting figure.
    pub(crate) fn rejection_ratio(&self, now_ms: u64) -> f64 {
        let next = self.next_update_ms.load(Ordering::Acquire);
        if now_ms < next {
            return f64::from_bits(self.rejection_ratio_bits.load(Ordering::Acquire));
        }
        if self
            .next_update_ms
            .compare_exchange(
                next,
                now_ms + self.update_interval_ms,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            // Another caller is recomputing; use the cached value rather than duplicating work.
            return f64::from_bits(self.rejection_ratio_bits.load(Ordering::Acquire));
        }

        let request_count = self.requests.sum(self.elapsed_ms(now_ms));
        let uncapped = if request_count == 0.0 {
            0.0
        } else {
            let accept_count = self.accepts.sum(self.elapsed_ms(now_ms));
            ((request_count - self.accept_multiplier * accept_count) / (request_count + 1.0))
                .max(0.0)
        };
        // Java clamps outside the zero-request branch, so a negative ceiling caps that case too.
        let ratio = uncapped.min(self.max_rejection_ratio);
        self.rejection_ratio_bits
            .store(ratio.to_bits(), Ordering::Release);
        ratio
    }

    /// Java: `isOverloaded` (LoadController.java)
    fn is_overloaded(&self, now_ms: u64) -> bool {
        self.rejection_ratio(now_ms) > 0.0
    }
}

/// Per-instance load controllers.
///
/// Java: `InstanceLoadController` (InstanceLoadController.java)
pub(crate) struct InstanceLoadController {
    enabled: bool,
    config: InstanceHealthMonitorConfig,
    controllers: DashMap<String, LoadControllerCore>,
    origin: Instant,
    rng_state: AtomicU64,

    /// Last time an overload warning was emitted per instance, for log throttling.
    last_log_ms: DashMap<String, u64>,
}

impl InstanceLoadController {
    /// The configured window and update interval, in milliseconds, after the constructor's
    /// floors have been applied.
    #[cfg(test)]
    fn window_and_interval_ms_for_test(&self) -> (u64, u64) {
        let core = LoadControllerCore::new(
            self.config.load_controller_window_size_secs,
            self.config
                .load_controller_rejection_ratio_update_interval_secs,
            self.config.load_controller_max_rejection_ratio,
            self.config.load_controller_accept_multiplier,
            0,
        );
        (
            core.requests.bucket_ms * TEHUTI_DEFAULT_SAMPLES,
            core.update_interval_ms,
        )
    }

    pub(crate) fn new(config: &InstanceHealthMonitorConfig) -> Self {
        Self {
            enabled: config.load_controller_enabled,
            config: config.clone(),
            controllers: DashMap::new(),
            last_log_ms: DashMap::new(),
            origin: Instant::now(),
            // Seeded per controller. Java draws from `Math.random()`, a single JVM-wide
            // generator, so its controllers share one stream; independent streams here are a
            // difference in mechanism, not in the distribution each controller sees.
            rng_state: AtomicU64::new(next_rng_seed()),
        }
    }

    fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    fn with_controller<R>(&self, instance: &str, f: impl FnOnce(&LoadControllerCore) -> R) -> R {
        if let Some(controller) = self.controllers.get(instance) {
            return f(&controller);
        }
        let controller = self
            .controllers
            .entry(instance.to_string())
            .or_insert_with(|| {
                LoadControllerCore::new(
                    self.config.load_controller_window_size_secs,
                    self.config
                        .load_controller_rejection_ratio_update_interval_secs,
                    self.config.load_controller_max_rejection_ratio,
                    self.config.load_controller_accept_multiplier,
                    // Anchored at first sighting, as Java's lazy `computeIfAbsent` construction is.
                    self.now_ms(),
                )
            });
        f(&controller)
    }

    /// Record a completed request's response status.
    ///
    /// Java: `recordResponse` (InstanceLoadController.java)
    pub(crate) fn record_response(&self, instance: &str, http_status: i32) {
        if !self.enabled {
            return;
        }
        let now_ms = self.now_ms();
        let overloaded = self.with_controller(instance, |controller| {
            // Java: any status other than the server's overload signal counts as an
            // accept, so the ratio only rises once the server itself starts shedding.
            if http_status != SC_SERVICE_OVERLOADED {
                controller.record_accept(now_ms);
            }
            controller.record_request(now_ms);
            let ratio = controller.rejection_ratio(now_ms);
            (ratio > 0.0).then_some(ratio)
        });
        if let Some(ratio) = overloaded {
            self.log_overloaded(instance, now_ms, ratio);
        }
    }

    /// Whether a request to `instance` should be rejected before it is sent.
    ///
    /// Java: `shouldRejectRequest` (InstanceLoadController.java)
    pub(crate) fn should_reject_request(&self, instance: &str) -> bool {
        if !self.enabled {
            return false;
        }
        let now_ms = self.now_ms();
        // The whole decision runs against one controller reference, as Java's does from
        // `computeIfAbsent`: a concurrent `retain_instances` must not be able to swap in a fresh
        // empty controller between deciding the rejection and recording it.
        let (ratio, reject) = self.with_controller(instance, |controller| {
            let ratio = controller.rejection_ratio(now_ms);
            // Java: LoadController.shouldRejectRequest (LoadController.java)
            let reject = controller.should_reject(ratio, || next_random(&self.rng_state));
            if reject {
                // Java: a rejected request still counts toward the window, so the ratio
                // reflects offered load rather than only what was sent.
                controller.record_request(now_ms);
            }
            (ratio, reject)
        });
        if ratio > 0.0 {
            self.log_overloaded(instance, now_ms, ratio);
        }
        reject
    }

    /// Per-instance state held by this controller, as `(controllers, log throttles)`.
    ///
    /// Both maps are keyed by instance and both must be pruned together, so tests assert on the
    /// pair rather than reaching for either map directly.
    #[cfg(test)]
    fn per_instance_state_len(&self) -> (usize, usize) {
        (self.controllers.len(), self.last_log_ms.len())
    }

    /// Java: `getTotalNumberOfOverLoadedInstances` (InstanceLoadController.java)
    pub(crate) fn overloaded_instance_count(&self) -> u32 {
        if !self.enabled {
            return 0;
        }
        let now_ms = self.now_ms();
        self.controllers
            .iter()
            .filter(|entry| entry.value().is_overloaded(now_ms))
            .count() as u32
    }

    /// Java: `getRejectionRatio` (InstanceLoadController.java)
    pub(crate) fn rejection_ratio(&self, instance: &str) -> f64 {
        if !self.enabled {
            return 0.0;
        }
        let now_ms = self.now_ms();
        self.with_controller(instance, |controller| controller.rejection_ratio(now_ms))
    }

    /// Drop state for hosts no longer serving the store, so the map does not grow unbounded.
    ///
    /// Java: `retainInstances` (InstanceLoadController.java)
    pub(crate) fn retain_instances(&self, live_instances: &HashSet<String>) {
        self.controllers
            .retain(|instance, _| live_instances.contains(instance));
        self.last_log_ms
            .retain(|instance, _| live_instances.contains(instance));
    }

    /// Warn at most once per instance per minute. This runs on every completed request and on
    /// every rejection check, so an unthrottled warning would cost more than the shedding saves.
    ///
    /// The interval is fixed rather than tied to the window: Java throttles through
    /// `RedundantExceptionFilter`, whose duration is a constant independent of any load-controller
    /// setting, so a short window must not turn this into a per-request log.
    fn log_overloaded(&self, instance: &str, now_ms: u64, ratio: f64) {
        if self
            .last_log_ms
            .get(instance)
            .is_some_and(|last| now_ms.saturating_sub(*last) < OVERLOAD_LOG_INTERVAL_MS)
        {
            return;
        }
        self.last_log_ms.insert(instance.to_string(), now_ms);
        warn!(
            "Instance: {} is overloaded, start rejecting request on client side, rejection ratio: {}",
            instance, ratio
        );
    }
}

/// Whether the store-level controller lets a request through, and the ratio that decided it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Admission {
    /// The rejection ratio in force when the request arrived. Java records it for every request.
    pub(crate) rejection_ratio: f64,
    /// Whether the request is shed instead of sent.
    pub(crate) rejected: bool,
}

/// Client-side load shedding for the whole store.
///
/// Servers answer `429` when the store is over its read quota. Every such answer raises the ratio
/// of later requests this controller fails locally, before they reach a server, and every other
/// outcome lowers it. It is separate from [`InstanceLoadController`], which sheds load on one
/// replica that answers `529`.
///
/// Java: `StoreLoadController` (StoreLoadController.java), applied by
/// `LoadControlledAvroGenericStoreClient` around the retry client, so a request is admitted or
/// shed once however many attempts the retry client then makes.
pub(crate) struct StoreLoadController {
    core: LoadControllerCore,
    origin: Instant,
    rng_state: AtomicU64,
}

impl StoreLoadController {
    /// The controller `config` asks for, or `None` when the store-level controller is disabled,
    /// as it is by default.
    pub(crate) fn from_config(config: &ClientConfig) -> Option<Self> {
        if !config.store_load_controller_enabled {
            return None;
        }
        Some(Self {
            core: LoadControllerCore::new(
                whole_secs_rounded_up(config.store_load_controller_window_size),
                whole_secs_rounded_up(config.store_load_controller_rejection_ratio_update_interval),
                config.store_load_controller_max_rejection_ratio,
                config.store_load_controller_accept_multiplier,
                0,
            ),
            origin: Instant::now(),
            // Seeded per controller, as `InstanceLoadController` is.
            rng_state: AtomicU64::new(next_rng_seed()),
        })
    }

    fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    /// Decide whether to send a request. A shed request still counts toward the window, so the
    /// ratio reflects offered load rather than only what was sent.
    ///
    /// Java: `LoadControlledAvroGenericStoreClient` reads `getRejectionRatio()` into the request
    /// context, then calls `shouldRejectRequest()` and, on rejection, `recordRejectedRequest()`.
    pub(crate) fn admit(&self) -> Admission {
        let now_ms = self.now_ms();
        let rejection_ratio = self.core.rejection_ratio(now_ms);
        let rejected = self
            .core
            .should_reject(rejection_ratio, || next_random(&self.rng_state));
        if rejected {
            self.core.record_request(now_ms);
        }
        Admission {
            rejection_ratio,
            rejected,
        }
    }

    /// Record the outcome of a request that was sent. Only a store-quota rejection counts against
    /// the store: other failures, such as a replica timing out, say nothing about the quota.
    ///
    /// Java: `StoreLoadController.recordResponse`
    pub(crate) fn record_response(&self, rate_exceeded: bool) {
        let now_ms = self.now_ms();
        if !rate_exceeded {
            self.core.record_accept(now_ms);
        }
        self.core.record_request(now_ms);
    }

    #[cfg(test)]
    pub(crate) fn rejection_ratio(&self) -> f64 {
        self.core.rejection_ratio(self.now_ms())
    }
}

/// `duration` in whole seconds, rounded up.
///
/// Java's store controller settings are `int` seconds. `ClientConfig` holds durations and its
/// fields are public, so a part of a second can bypass the builder. Rounding down would turn an
/// update interval under a second into zero, which recomputes the ratio on every request.
fn whole_secs_rounded_up(duration: std::time::Duration) -> u64 {
    let secs = duration.as_secs();
    if duration.subsec_nanos() == 0 {
        secs
    } else {
        secs.saturating_add(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enabled_config() -> InstanceHealthMonitorConfig {
        InstanceHealthMonitorConfig {
            load_controller_enabled: true,
            ..Default::default()
        }
    }

    /// `InstanceHealthMonitorConfig` is public and bypasses the builder's validation, so the
    /// controller's own cap is the only thing keeping the update interval below the window --
    /// the condition Java's `LoadController` constructor throws on.
    ///
    /// A zero interval is left alone rather than floored: Java accepts it and recomputes the
    /// ratio on every read. A window beyond Java's `int` seconds is capped there, so converting
    /// it to milliseconds cannot overflow.
    #[tokio::test(start_paused = true)]
    async fn test_direct_construction_cannot_produce_an_interval_at_or_above_the_window() {
        for (window, interval, expected_interval_secs) in [
            (0, 0, 0),
            (1, 0, 0),
            (1, 1, 0),
            (1, 5, 0),
            (2, 2, 1),
            (5, 99, 4),
            (u64::MAX, u64::MAX, i32::MAX as u64 - 1),
        ] {
            let controller = InstanceLoadController::new(&InstanceHealthMonitorConfig {
                load_controller_enabled: true,
                load_controller_window_size_secs: window,
                load_controller_rejection_ratio_update_interval_secs: interval,
                ..Default::default()
            });
            let (window_ms, interval_ms) = controller.window_and_interval_ms_for_test();
            assert!(
                window_ms >= 1000 * TEHUTI_DEFAULT_SAMPLES,
                "window {window}s must be floored to a whole second of retention, got {window_ms}ms"
            );
            assert!(
                interval_ms * TEHUTI_DEFAULT_SAMPLES < window_ms,
                "window {window}s / interval {interval}s produced {interval_ms}ms, \
                 which is not below the {window_ms}ms window"
            );
            assert_eq!(
                interval_ms,
                expected_interval_secs * 1000,
                "window {window}s / interval {interval}s"
            );
        }
    }

    /// Each disabled-path guard is exercised against state the others cannot suppress, since
    /// any one of them alone is enough to keep the controller inert.
    #[tokio::test(start_paused = true)]
    async fn test_each_disabled_guard_holds_on_its_own() {
        let disabled = InstanceHealthMonitorConfig {
            load_controller_enabled: false,
            load_controller_rejection_ratio_update_interval_secs: 1,
            ..Default::default()
        };

        // `record_response` must not create a controller, so nothing downstream has state to read.
        let controller = InstanceLoadController::new(&disabled);
        for _ in 0..500 {
            controller.record_response("host1", SC_SERVICE_OVERLOADED);
        }
        advance_past_update_interval().await;
        assert_eq!(
            controller.per_instance_state_len().0,
            0,
            "a disabled controller must not record responses at all"
        );

        // The readers must stay inert even when state exists, which is what an enabled
        // controller leaves behind if the feature is turned off afterwards.
        let controller = InstanceLoadController::new(&enabled_config());
        for _ in 0..500 {
            controller.record_response("host1", SC_SERVICE_OVERLOADED);
        }
        advance_past_update_interval().await;
        assert!(controller.rejection_ratio("host1") > 0.0);

        let readers = InstanceLoadController::new(&disabled);
        readers.record_response("host1", SC_SERVICE_OVERLOADED);
        assert_eq!(
            readers.rejection_ratio("host1"),
            0.0,
            "a disabled controller must report a zero ratio"
        );
        assert_eq!(
            readers.overloaded_instance_count(),
            0,
            "a disabled controller must report no overloaded instances"
        );
        assert!(
            !readers.should_reject_request("host1"),
            "a disabled controller must never reject"
        );
        // The readers that look an instance up would allocate state for it, which is the only
        // trace a disabled controller can leave. `overloaded_instance_count` only walks what is
        // already there, so its guard has no observable effect and is defensive only.
        assert_eq!(
            readers.per_instance_state_len().0,
            0,
            "no reader may create controller state while disabled"
        );
    }

    /// The health monitor of a client built from `config`.
    fn monitor_of_a_client(
        config: &crate::config::ClientConfig,
    ) -> std::sync::Arc<crate::meta::InstanceHealthMonitor> {
        crate::meta::RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            std::sync::Arc::clone(&config.http_client)
                as std::sync::Arc<dyn crate::transport::TransportClient>,
        )
        .get_instance_health_monitor()
    }

    /// The builder's window and multiplier settings must reach the controller.
    ///
    /// Validation reads them off the builder, so a setter that never reaches
    /// `InstanceHealthMonitorConfig` would pass every config test while the controller ran on
    /// defaults.
    #[tokio::test(start_paused = true)]
    async fn test_builder_window_and_multiplier_reach_the_controller() {
        // A two-second window retains four seconds, so evidence recorded now is gone by t+5s
        // where the 30s default would still hold it.
        let config = crate::config::ClientConfig::test_builder()
            .load_controller_enabled(true)
            .load_controller_window_size_secs(2)
            .load_controller_rejection_ratio_update_interval_secs(1)
            .build()
            .expect("failed to build config");
        let monitor = monitor_of_a_client(&config);
        for _ in 0..500 {
            monitor
                .track_health_based_on_request_to_instance("host1")
                .complete(SC_SERVICE_OVERLOADED);
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert!(monitor.get_rejection_ratio("host1") > 0.0);
        tokio::time::sleep(std::time::Duration::from_secs(6)).await;
        assert_eq!(
            monitor.get_rejection_ratio("host1"),
            0.0,
            "a two-second window must age the signal out well before the default would"
        );

        // The ceiling caps the ratio, so sustained rejections settle at exactly the configured
        // value rather than the 0.9 default.
        let config = crate::config::ClientConfig::test_builder()
            .load_controller_enabled(true)
            .load_controller_max_rejection_ratio(0.05)
            .load_controller_rejection_ratio_update_interval_secs(1)
            .build()
            .expect("failed to build config");
        let monitor = monitor_of_a_client(&config);
        for _ in 0..500 {
            monitor
                .track_health_based_on_request_to_instance("host3")
                .complete(SC_SERVICE_OVERLOADED);
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let capped = monitor.get_rejection_ratio("host3");
        assert!(
            (capped - 0.05).abs() < 1e-9,
            "the configured ceiling must reach the controller, got {capped}"
        );

        // A zero multiplier stops accepts offsetting rejections, so a mostly healthy host still
        // sheds -- with the default of 2.0 the same traffic floors at zero.
        let config = crate::config::ClientConfig::test_builder()
            .load_controller_enabled(true)
            .load_controller_accept_multiplier(0.0)
            .load_controller_rejection_ratio_update_interval_secs(1)
            .build()
            .expect("failed to build config");
        let monitor = monitor_of_a_client(&config);
        for _ in 0..100 {
            monitor
                .track_health_based_on_request_to_instance("host2")
                .complete(SC_SERVICE_OVERLOADED);
        }
        for _ in 0..400 {
            monitor
                .track_health_based_on_request_to_instance("host2")
                .complete(200);
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert!(
            monitor.get_rejection_ratio("host2") > 0.0,
            "a zero accept multiplier must let rejections stand"
        );
    }

    /// Only the server's own overload signal raises the ratio. Every other status -- including
    /// the errors a struggling host produces -- counts as an accept, so shedding engages when
    /// the server asks for it and not merely because a host is failing.
    #[tokio::test(start_paused = true)]
    async fn test_only_529_raises_the_ratio_every_other_status_is_an_accept() {
        for status in [200, 404, 410, 429, 500, 503] {
            let controller = InstanceLoadController::new(&enabled_config());
            for _ in 0..500 {
                controller.record_response("host1", status);
            }
            advance_past_update_interval().await;
            assert_eq!(
                controller.rejection_ratio("host1"),
                0.0,
                "status {status} must count as an accept, not an overload signal"
            );
        }

        let controller = InstanceLoadController::new(&enabled_config());
        for _ in 0..500 {
            controller.record_response("host1", SC_SERVICE_OVERLOADED);
        }
        advance_past_update_interval().await;
        assert!(
            controller.rejection_ratio("host1") > 0.0,
            "529 is the only status that raises the ratio"
        );
    }

    /// A non-finite ceiling or multiplier from the public config must not change what shedding
    /// does. Rust's `f64::min` ignores NaN where Java's `Math.min` propagates it, so leaving it
    /// unsanitised would lift the cap here while disabling shedding entirely in Java.
    #[tokio::test(start_paused = true)]
    async fn test_a_non_finite_ceiling_falls_back_to_the_default() {
        for ratio in [f64::NAN, f64::INFINITY, -1.0, 2.0] {
            let controller = InstanceLoadController::new(&InstanceHealthMonitorConfig {
                load_controller_enabled: true,
                load_controller_max_rejection_ratio: ratio,
                load_controller_rejection_ratio_update_interval_secs: 1,
                ..Default::default()
            });
            for _ in 0..500 {
                controller.record_response("host1", SC_SERVICE_OVERLOADED);
            }
            advance_past_update_interval().await;

            let observed = controller.rejection_ratio("host1");
            assert!(
                (observed - DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO).abs() < f64::EPSILON,
                "ceiling {ratio} must fall back to the default, got {observed}"
            );
        }
    }

    /// The accept multiplier is sanitised on the same escape hatch as the ceiling. It is
    /// subtracted from the request count, so a negative one turns healthy responses into
    /// evidence of overload, and a non-finite one drives the ratio to zero and silently
    /// disables shedding.
    ///
    /// The traffic mix matters: an all-healthy load floors at zero under every candidate
    /// multiplier, so it cannot tell the fallback from an unsanitised value. This mix gives the
    /// default a non-trivial ratio that each bad multiplier would move.
    #[tokio::test(start_paused = true)]
    async fn test_a_non_finite_accept_multiplier_falls_back_to_the_default() {
        // 600 requests, 100 accepts: (600 - 2*100) / 601 under the default multiplier of 2.
        const EXPECTED: f64 = 400.0 / 601.0;

        for multiplier in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -2.0] {
            let controller = InstanceLoadController::new(&InstanceHealthMonitorConfig {
                load_controller_enabled: true,
                load_controller_accept_multiplier: multiplier,
                load_controller_rejection_ratio_update_interval_secs: 1,
                ..Default::default()
            });
            for _ in 0..500 {
                controller.record_response("host1", SC_SERVICE_OVERLOADED);
            }
            for _ in 0..100 {
                controller.record_response("host1", 200);
            }
            advance_past_update_interval().await;

            let observed = controller.rejection_ratio("host1");
            assert!(
                (observed - EXPECTED).abs() < 1e-9,
                "multiplier {multiplier} must fall back to the default: expected {EXPECTED}, \
                 got {observed}"
            );
        }
    }

    /// Drive the cached ratio past its update interval so the next read recomputes.
    async fn advance_past_update_interval() {
        tokio::time::sleep(std::time::Duration::from_secs(
            DEFAULT_LOAD_CONTROLLER_REJECTION_RATIO_UPDATE_INTERVAL_SECS + 1,
        ))
        .await;
    }

    use crate::meta::instance_health_monitor_config::DEFAULT_LOAD_CONTROLLER_REJECTION_RATIO_UPDATE_INTERVAL_SECS;

    /// Buckets are indexed modulo the window, so a sample a full window late aliases onto the
    /// slot now holding current samples. Letting it take the slot over would rewind the bucket to
    /// an expired epoch, and the window would then discard every live sample counted there.
    #[test]
    fn test_sample_a_full_window_late_does_not_evict_current_samples() {
        let counter = SlidingWindowCounter::new(30_000);
        let bucket_ms = counter.bucket_ms;
        let now = (TEHUTI_DEFAULT_SAMPLES + 10) * bucket_ms;
        let a_full_window_ago = now - TEHUTI_DEFAULT_SAMPLES * bucket_ms;

        for _ in 0..5 {
            counter.record(now);
        }
        counter.record(a_full_window_ago);

        assert_eq!(counter.sum(now), 5.0);
    }

    /// A sample dies when its own bucket is recycled, not a fixed span after it was recorded, so
    /// how long it survives depends on where in a bucket it landed. This is what Tehuti does --
    /// it resets whole samples rather than sliding a finer window -- and it is why the retention
    /// horizon is a range rather than a single number.
    #[test]
    fn test_a_sample_dies_when_its_bucket_is_recycled() {
        // A 60s retention horizon across two 30s buckets.
        let counter = SlidingWindowCounter::new(60_000);

        // Recorded 1ms before its bucket rolls over, so it survives barely over 30s.
        counter.record(29_999);
        assert_eq!(counter.sum(59_999), 1.0, "its bucket has not been recycled");
        assert_eq!(
            counter.sum(60_000),
            0.0,
            "its bucket is recycled at 60s, only 30s after it was recorded"
        );
    }

    /// An instance first seen partway through the process's life gets a full retention horizon.
    ///
    /// Java constructs each instance's controller lazily on first response, and Tehuti seeds its
    /// samples at that moment. Anchoring buckets to a clock shared across instances instead would
    /// align a late arrival to boundaries that had already partly elapsed, expiring its first
    /// evidence early and returning a still-struggling host to full traffic.
    #[tokio::test(start_paused = true)]
    async fn test_an_instance_seen_late_still_gets_a_full_retention_horizon() {
        let controller = InstanceLoadController::new(&enabled_config());

        // Land the first sighting deep inside a bucket the shared clock has nearly finished.
        tokio::time::sleep(std::time::Duration::from_millis(29_999)).await;
        for _ in 0..500 {
            controller.record_response("late_host", SC_SERVICE_OVERLOADED);
        }
        advance_past_update_interval().await;
        assert!(controller.rejection_ratio("late_host") > 0.0);

        // Just under the horizon measured from that first sighting.
        tokio::time::sleep(std::time::Duration::from_secs(31)).await;
        advance_past_update_interval().await;
        assert!(
            controller.rejection_ratio("late_host") > 0.0,
            "retention must run from the instance's first sighting, not the process clock"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_disabled_by_default_never_rejects() {
        let controller = InstanceLoadController::new(&InstanceHealthMonitorConfig::default());
        for _ in 0..100 {
            controller.record_response("host1", SC_SERVICE_OVERLOADED);
        }
        advance_past_update_interval().await;
        assert!(!controller.should_reject_request("host1"));
        assert_eq!(controller.rejection_ratio("host1"), 0.0);
        assert_eq!(controller.overloaded_instance_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn test_healthy_responses_never_trigger_rejection() {
        let controller = InstanceLoadController::new(&enabled_config());
        for _ in 0..500 {
            controller.record_response("host1", 200);
        }
        advance_past_update_interval().await;
        assert_eq!(
            controller.rejection_ratio("host1"),
            0.0,
            "accepts outrun requests, so the ratio stays clamped at 0"
        );
        assert!(!controller.should_reject_request("host1"));
    }

    #[tokio::test(start_paused = true)]
    async fn test_overload_responses_raise_the_rejection_ratio() {
        let controller = InstanceLoadController::new(&enabled_config());
        for _ in 0..500 {
            controller.record_response("host1", SC_SERVICE_OVERLOADED);
        }
        advance_past_update_interval().await;

        let ratio = controller.rejection_ratio("host1");
        assert!(
            ratio > 0.0,
            "sustained 529s must raise the ratio, got {ratio}"
        );
        assert!(
            ratio <= DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO,
            "ratio must stay under the ceiling so the server keeps some traffic, got {ratio}"
        );
        assert_eq!(controller.overloaded_instance_count(), 1);
    }

    use crate::meta::instance_health_monitor_config::DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO;

    #[tokio::test(start_paused = true)]
    async fn test_rejection_is_proportional_and_never_total() {
        let controller = InstanceLoadController::new(&enabled_config());
        for _ in 0..500 {
            controller.record_response("host1", SC_SERVICE_OVERLOADED);
        }
        advance_past_update_interval().await;

        let rejected = (0..1000)
            .filter(|_| controller.should_reject_request("host1"))
            .count();
        // The ratio is pinned at `max_rejection_ratio` (0.9) and cached for the whole loop, so
        // this is Binomial(1000, 0.9): mean 900, sd ~9.5. The bounds pin the proportion itself
        // and sit over 8 sd from the mean, so they are tight enough to be meaningful and wide
        // enough not to flake.
        assert!(
            (820..=970).contains(&rejected),
            "load shedding shears a proportion of traffic, not all or none; rejected {rejected}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_overload_on_one_instance_does_not_affect_another() {
        let controller = InstanceLoadController::new(&enabled_config());
        for _ in 0..500 {
            controller.record_response("host1", SC_SERVICE_OVERLOADED);
            controller.record_response("host2", 200);
        }
        advance_past_update_interval().await;

        assert!(controller.rejection_ratio("host1") > 0.0);
        assert_eq!(controller.rejection_ratio("host2"), 0.0);
        assert_eq!(controller.overloaded_instance_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn test_ratio_decays_once_the_server_recovers() {
        let controller = InstanceLoadController::new(&enabled_config());
        for _ in 0..500 {
            controller.record_response("host1", SC_SERVICE_OVERLOADED);
        }
        advance_past_update_interval().await;
        assert!(controller.rejection_ratio("host1") > 0.0);

        // Nothing further is recorded from here, so only ageing can move the ratio: with no
        // accepts to offset the old rejections, reaching zero can only mean the window expired
        // them.
        //
        // Retention is `window * TEHUTI_DEFAULT_SAMPLES`, so one configured window is half the
        // horizon and the signal must still be there.
        tokio::time::sleep(std::time::Duration::from_secs(31)).await;
        advance_past_update_interval().await;
        assert!(
            controller.rejection_ratio("host1") > 0.0,
            "one window is half of Java's retention; the signal must survive it"
        );

        // Past the second window the sample has expired at both clients, and traffic returns.
        tokio::time::sleep(std::time::Duration::from_secs(31)).await;
        advance_past_update_interval().await;
        assert_eq!(
            controller.rejection_ratio("host1"),
            0.0,
            "the window must age out the overload signal so traffic returns"
        );
    }

    /// A request this client sheds must still count as offered load. If only the requests that
    /// reached a server counted, shedding would erase its own evidence: the window would empty,
    /// the ratio would collapse, traffic would be unshed onto the still-overloaded host, and the
    /// cycle would repeat.
    #[tokio::test(start_paused = true)]
    async fn test_a_shed_request_still_counts_as_offered_load() {
        // Enough accepts to hold the ratio well below `max_rejection_ratio`, where the shed
        // request's contribution to the window is still visible in the ratio.
        let controller = InstanceLoadController::new(&enabled_config());
        for _ in 0..500 {
            controller.record_response("host1", SC_SERVICE_OVERLOADED);
        }
        for _ in 0..200 {
            controller.record_response("host1", 200);
        }
        advance_past_update_interval().await;
        let engaged = controller.rejection_ratio("host1");
        assert!(
            engaged > 0.0 && engaged < 0.5,
            "the ratio must be engaged but off the cap, got {engaged}"
        );

        // Offer more traffic without any of it reaching the server, which is what shedding does.
        for _ in 0..500 {
            controller.should_reject_request("host1");
        }
        advance_past_update_interval().await;

        let after = controller.rejection_ratio("host1");
        assert!(
            after > engaged,
            "shed requests must keep the window populated, got {after} after {engaged}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_retain_instances_drops_departed_hosts() {
        let controller = InstanceLoadController::new(&enabled_config());
        // Overload both so each also takes a log-throttle entry, which is keyed by instance and
        // must be pruned alongside the controller itself.
        for _ in 0..500 {
            controller.record_response("host1", SC_SERVICE_OVERLOADED);
            controller.record_response("host2", SC_SERVICE_OVERLOADED);
        }
        advance_past_update_interval().await;
        controller.record_response("host1", SC_SERVICE_OVERLOADED);
        controller.record_response("host2", SC_SERVICE_OVERLOADED);
        assert_eq!(controller.per_instance_state_len(), (2, 2));

        controller.retain_instances(&HashSet::from(["host2".to_string()]));
        assert!(!controller.controllers.contains_key("host1"));
        assert!(controller.controllers.contains_key("host2"));
        assert_eq!(
            controller.per_instance_state_len(),
            (1, 1),
            "a departed host must leave neither a controller nor a log throttle behind"
        );
    }

    fn store_config(enabled: bool) -> ClientConfig {
        ClientConfig::test_builder()
            .store_load_controller_enabled(enabled)
            .build()
            .expect("valid config")
    }

    #[test]
    fn test_store_load_controller_is_off_by_default() {
        assert!(StoreLoadController::from_config(&ClientConfig::for_test()).is_none());
        assert!(StoreLoadController::from_config(&store_config(false)).is_none());
        assert!(StoreLoadController::from_config(&store_config(true)).is_some());
    }

    /// Only a store-quota rejection counts against the store. Every other outcome is an accept,
    /// so failures that say nothing about the quota never shed anything.
    #[tokio::test(start_paused = true)]
    async fn test_only_store_quota_rejections_raise_the_store_ratio() {
        let quota_rejected = StoreLoadController::from_config(&store_config(true)).unwrap();
        let other_outcomes = StoreLoadController::from_config(&store_config(true)).unwrap();
        for _ in 0..500 {
            quota_rejected.record_response(true);
            other_outcomes.record_response(false);
        }
        advance_past_update_interval().await;

        assert_eq!(
            quota_rejected.rejection_ratio(),
            DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO
        );
        assert_eq!(other_outcomes.rejection_ratio(), 0.0);
        assert!((0..1000).all(|_| !other_outcomes.admit().rejected));
    }

    /// The shed share follows the ratio, and every admission reports the ratio that decided it,
    /// which is what the client publishes as `request.rejection_ratio`.
    #[tokio::test(start_paused = true)]
    async fn test_store_shedding_is_proportional_and_reports_its_ratio() {
        let controller = StoreLoadController::from_config(&store_config(true)).unwrap();
        for _ in 0..500 {
            controller.record_response(true);
        }
        advance_past_update_interval().await;

        let admissions: Vec<Admission> = (0..1000).map(|_| controller.admit()).collect();
        let shed = admissions.iter().filter(|a| a.rejected).count();
        // Binomial(1000, 0.9), as in `test_rejection_is_proportional_and_never_total`.
        assert!((820..=970).contains(&shed), "shed {shed}");
        assert!(
            admissions
                .iter()
                .all(|a| a.rejection_ratio == DEFAULT_LOAD_CONTROLLER_MAX_REJECTION_RATIO)
        );
    }

    /// Java's reject path calls `recordRejectedRequest`, so a shed request counts as offered
    /// load. Without that, shedding would empty the window and lift itself.
    #[tokio::test(start_paused = true)]
    async fn test_a_request_the_store_controller_sheds_still_counts_as_offered_load() {
        let controller = StoreLoadController::from_config(&store_config(true)).unwrap();
        for _ in 0..500 {
            controller.record_response(true);
        }
        for _ in 0..200 {
            controller.record_response(false);
        }
        advance_past_update_interval().await;
        let engaged = controller.rejection_ratio();
        assert!(engaged > 0.0 && engaged < 0.5, "got {engaged}");

        for _ in 0..500 {
            controller.admit();
        }
        advance_past_update_interval().await;
        let after = controller.rejection_ratio();
        assert!(after > engaged, "got {after} after {engaged}");
    }

    /// The store-level settings reach the controller: a 1 s update interval recomputes where the
    /// 3 s default would still serve the cached zero, the accept multiplier sets the ratio, and a
    /// 2 s window forgets the rejections after its 4 s horizon.
    #[tokio::test(start_paused = true)]
    async fn test_store_settings_reach_the_controller() {
        let config = ClientConfig::test_builder()
            .store_load_controller_enabled(true)
            .store_load_controller_window_size_secs(2)
            .store_load_controller_rejection_ratio_update_interval_secs(1)
            .store_load_controller_max_rejection_ratio(1.0)
            .store_load_controller_accept_multiplier(4.0)
            .build()
            .expect("valid config");
        let controller = StoreLoadController::from_config(&config).unwrap();
        assert_eq!(controller.rejection_ratio(), 0.0);
        for _ in 0..500 {
            controller.record_response(true);
        }
        for _ in 0..100 {
            controller.record_response(false);
        }

        tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
        // (600 - 4 * 100) / (600 + 1)
        assert_eq!(controller.rejection_ratio(), 200.0 / 601.0);

        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        assert_eq!(controller.rejection_ratio(), 0.0);
    }

    /// `ClientConfig`'s store settings are public durations, so a part of a second can bypass
    /// the builder. Java takes whole seconds; rounding down would turn a 500 ms update interval
    /// into zero, which recomputes the ratio on every request, so it is rounded up instead.
    #[test]
    fn test_store_settings_with_a_part_of_a_second_round_up() {
        let mut config = store_config(true);
        config.store_load_controller_window_size = std::time::Duration::from_millis(2_500);
        config.store_load_controller_rejection_ratio_update_interval =
            std::time::Duration::from_millis(500);
        let controller = StoreLoadController::from_config(&config).unwrap();
        assert_eq!(
            controller.core.requests.bucket_ms * TEHUTI_DEFAULT_SAMPLES,
            3 * 1000 * TEHUTI_DEFAULT_SAMPLES,
            "a 2.5 s window"
        );
        assert_eq!(
            controller.core.update_interval_ms, 1000,
            "a 500 ms update interval"
        );
    }
}
