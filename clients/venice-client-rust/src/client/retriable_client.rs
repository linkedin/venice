//! Retry layer for Venice Fast Client.
//!
//! `RetriableAvroGenericStoreClient` wraps [`AvroGenericStoreClient`] and triggers retries in
//! two scenarios:
//! 1. **Long-tail retry**: the original request latency exceeds a configurable threshold.
//! 2. **Error retry**: the original request fails (except for HTTP 429 rate-exceeded errors).
//!
//! The retry budget is enforced by a `RetryManager` (token-bucket based) to prevent retry
//! storms from causing cascading failures.
//!
//! **Java equivalent**: `com.linkedin.venice.fastclient.RetriableAvroGenericStoreClient`

use crate::client::internal::AvroGenericStoreClient;
use crate::client::internal::avro_generic_store_client::{SelectedRoute, SpeculativeAttempt};
use crate::client::internal::types::{ValueRead, raw_bytes, raw_entity};
use crate::client::request_context::{BatchGetRequestContext, GetRequestContext, RequestType};
use crate::client::types::VeniceKeyBound;
use crate::client::{EntityResponse, StreamingHandle, VeniceResponseMap};
use crate::config::ClientConfig;
use crate::error::{VeniceError, VeniceResult};
use crate::meta::retry_manager::{RequestRetryType, RetryManager};
use crate::metrics::{
    AbandonSignal, ClientMetrics, ReadRecorder, RequestOutcome, SC_INTERNAL_SERVER_ERROR,
    SC_NOT_FOUND, SC_OK, SC_TOO_MANY_REQUESTS, StreamingResponseTracker,
    app_http_status_from_error,
};
use crate::transport::{CallContext, RequestExtension};
use log::{debug, warn};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::sleep;

/// Parsed range-based retry thresholds for multi-key operations.
///
/// Maps key-count ranges to retry delay durations. Config format:
/// `"1-10:20,11-50:50,51-200:80,201-:1000"` where each segment is
/// `<lower>-<upper>:<threshold_ms>`. The last segment must have an open upper bound
/// (`<lower>-:`), meaning "this lower bound and above".
///
/// Ranges must be contiguous (no gaps) and start from 1.
///
/// **Java equivalent**: `BatchGetConfigUtils.parseRetryThresholdForBatchGet(String)`
/// (`BatchGetConfigUtils.java` lines 51-118)
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RangeBasedRetryThreshold {
    /// Maps lower_bound → threshold Duration.
    /// Lookup via `BTreeMap::range(..=n).next_back()` to find the entry whose
    /// lower bound is ≤ the requested key count.
    ///
    /// **Java fields**: `NavigableMap<Integer, Integer> localThresholdsMs`
    /// (`BatchGetRetryThresholdResolver.java` line 21) for batch get and
    /// `TreeMap<Integer, Integer> computeLongTailRetryThresholdMap`
    /// (`RetriableAvroGenericStoreClient.java` line 64) for compute
    thresholds: BTreeMap<usize, Duration>,
}

/// Reject a malformed range-based retry threshold. Java's
/// `BatchGetConfigUtils.parseRetryThresholdForBatchGet` throws, failing client construction;
/// parsing it lazily and logging would leave long-tail retry silently switched off.
pub(crate) fn validate_range_based_retry_threshold(spec: &str) -> VeniceResult<()> {
    // An empty spec parses to an empty map, which would leave the operation it configures without
    // a threshold, so with long-tail retry silently off. Java's
    // `BatchGetConfigUtils.parseRetryThresholdForBatchGet` throws on it, so reject it here
    // rather than at parse time, which returns an empty map for it.
    if spec.trim().is_empty() {
        return Err(VeniceError::ConfigError(
            "range-based retry threshold is empty; long-tail retry would be silently disabled"
                .to_string(),
        ));
    }
    RangeBasedRetryThreshold::parse(spec).map(|_| ())
}

impl RangeBasedRetryThreshold {
    /// Parse a range-based retry threshold config string.
    ///
    /// Format: `"1-10:20,11-50:50,51-200:80,201-:1000"`
    /// - Segments separated by `,`
    /// - Each segment: `<lower>-<upper>:<threshold_ms>` or `<lower>-:<threshold_ms>`
    /// - Ranges must be contiguous starting from 1
    /// - Last range must be unbounded (e.g. `201-:`)
    ///
    /// Returns an empty map if `spec` is empty.
    ///
    /// **Java equivalent**: `BatchGetConfigUtils.parseRetryThresholdForBatchGet(String)`
    /// (`BatchGetConfigUtils.java` lines 51-118)
    fn parse(spec: &str) -> VeniceResult<Self> {
        let spec = spec.trim();
        if spec.is_empty() {
            return Ok(Self {
                thresholds: BTreeMap::new(),
            });
        }

        // Parse all segments into (lower, upper_option, threshold_ms) tuples.
        // **Java**: split on `,\s*`, then each on `:\s*`, then range on `-\s*`
        // (BatchGetConfigUtils.java lines 52-54)
        let mut entries: Vec<(usize, Option<usize>, u64)> = Vec::new();
        for segment in spec.split(',') {
            let segment = segment.trim();
            // Split on `:` to get [range, threshold]
            // **Java**: singleRetryThresholdParts = singleRetryThreshold.split(":\\s*")
            // (BatchGetConfigUtils.java line 80)
            let parts: Vec<&str> = segment.splitn(2, ':').collect();
            if parts.len() != 2 {
                return Err(VeniceError::ConfigError(format!(
                    "Invalid retry threshold segment (expected '<range>:<ms>'): '{segment}'"
                )));
            }
            let threshold_ms: u64 = parts[1].trim().parse().map_err(|_| {
                VeniceError::ConfigError(format!(
                    "Invalid threshold value in retry config: '{}'",
                    parts[1].trim()
                ))
            })?;

            // Split range on `-` to get [lower, upper]
            // **Java**: keyRange = parts[0].split("-\\s*")
            // (BatchGetConfigUtils.java line 87)
            let range_str = parts[0].trim();
            let range_parts: Vec<&str> = range_str.splitn(2, '-').collect();
            if range_parts.len() != 2 {
                return Err(VeniceError::ConfigError(format!(
                    "Invalid range in retry config (expected '<lo>-<hi>' or '<lo>-'): '{range_str}'"
                )));
            }
            let lower: usize = range_parts[0].trim().parse().map_err(|_| {
                VeniceError::ConfigError(format!(
                    "Invalid lower bound in retry config: '{}'",
                    range_parts[0].trim()
                ))
            })?;
            let upper_str = range_parts[1].trim();
            let upper: Option<usize> = if upper_str.is_empty() {
                // Unbounded: `"201-:"` → upper is None (represents MAX)
                // **Java**: `upperBound = MAX_KEY_COUNT` when second part is empty
                // (BatchGetConfigUtils.java line 96)
                None
            } else {
                Some(upper_str.parse().map_err(|_| {
                    VeniceError::ConfigError(format!(
                        "Invalid upper bound in retry config: '{upper_str}'"
                    ))
                })?)
            };
            // Java: `lowerBoundKeyCount > upperBoundKeyCount` is rejected outright. A reversed
            // range otherwise slips through and its duplicate lower bound shadows another entry.
            if let Some(upper) = upper
                && lower > upper
            {
                return Err(VeniceError::ConfigError(format!(
                    "Invalid range in retry config: lower bound {lower} exceeds upper bound {upper}"
                )));
            }
            entries.push((lower, upper, threshold_ms));
        }

        // Sort by lower bound.
        // **Java**: retryThresholdList.sort(...) (BatchGetConfigUtils.java lines 58-73)
        entries.sort_by_key(|&(lower, _, _)| lower);

        // Validate contiguous ranges starting from 1.
        // **Java**: previousUpperBound starts at 0, each lower must == previousUpperBound + 1
        // (BatchGetConfigUtils.java lines 76-107)
        let mut previous_upper: usize = 0;
        let mut thresholds = BTreeMap::new();
        for (i, &(lower, upper, threshold_ms)) in entries.iter().enumerate() {
            if lower != previous_upper + 1 {
                return Err(VeniceError::ConfigError(format!(
                    "Non-contiguous range in retry config: expected lower bound {}, got {lower}",
                    previous_upper + 1
                )));
            }
            thresholds.insert(lower, Duration::from_millis(threshold_ms));
            let is_last = i == entries.len() - 1;
            match upper {
                None => {
                    // Unbounded — must be the last entry.
                    // **Java**: `upperBound == MAX_KEY_COUNT` must be last
                    // (BatchGetConfigUtils.java lines 101-104)
                    if !is_last {
                        return Err(VeniceError::ConfigError(
                            "Unbounded range must be the last entry in retry config".to_string(),
                        ));
                    }
                }
                Some(u) => {
                    if is_last {
                        // **Java**: last entry must have upperBound == MAX_KEY_COUNT
                        // (BatchGetConfigUtils.java lines 112-115)
                        return Err(VeniceError::ConfigError(
                            "Last range in retry config must be unbounded (e.g. '201-:1000')"
                                .to_string(),
                        ));
                    }
                    previous_upper = u;
                }
            }
        }

        Ok(Self { thresholds })
    }

    /// Parse the retry thresholds a cluster advertises in its metadata (v5 and later).
    ///
    /// The server's value is untrusted, so it is checked more strictly than a client's own
    /// range: each range must be `<lower>-<upper>:<ms>` with positive numbers that fit an `int`
    /// and a delay small enough to convert to microseconds, on top of what [`parse`](Self::parse)
    /// checks: ranges contiguous from 1, the last one open. An empty value means the cluster
    /// advertises nothing; the caller handles it before calling this.
    ///
    /// **Java**: `BatchGetConfigUtils.parseServerMultiKeyRetryThresholds(String)`
    pub(crate) fn parse_server_policy(spec: &str) -> VeniceResult<Self> {
        let invalid = |why: &str| {
            VeniceError::ConfigError(format!(
                "Invalid server multi-key retry thresholds '{spec}': {why}"
            ))
        };
        // **Java**: `ranges.split(",\\s*", -1)`: whitespace after a comma is dropped, but not
        // before the first range, and a trailing comma leaves an empty range.
        for (i, segment) in spec.split(',').enumerate() {
            let segment = if i == 0 {
                segment
            } else {
                segment.trim_start_matches(is_java_whitespace)
            };
            let delay_ms =
                parse_server_range(segment).ok_or_else(|| invalid("malformed retry range"))?;
            if delay_ms <= 0 {
                return Err(invalid("retry delays must be positive"));
            }
            if delay_ms > i32::MAX / 1000 {
                return Err(invalid("retry delay overflows microsecond conversion"));
            }
        }
        // Java also rejects key bounds below 1 and requires some range to be open at the top.
        // The parse below covers both: its ranges must run contiguously from 1, and the last one
        // must have no upper bound, where Java's shared parser counts `Integer.MAX_VALUE` as none.
        Self::parse(spec).map_err(|e| invalid(&e.to_string()))
    }

    /// Look up the retry threshold for a given key count.
    ///
    /// Returns the threshold for the range containing `key_count`, or `None` if
    /// the map is empty or `key_count` is below the smallest lower bound.
    ///
    /// **Java equivalent**: `localThresholdsMs.floorEntry(numKeys).getValue()`
    /// (`BatchGetRetryThresholdResolver.java` lines 46-53), and the same lookup in
    /// `computeLongTailRetryThresholdMap` for compute (`RetriableAvroGenericStoreClient.java` line 594)
    pub(crate) fn threshold_for_key_count(&self, key_count: usize) -> Option<Duration> {
        self.thresholds
            .range(..=key_count)
            .next_back()
            .map(|(_, &dur)| dur)
    }
}

/// Parse a client's range-based retry threshold, rejecting an empty or malformed range, which
/// would otherwise leave long-tail retry off for the operation it configures.
///
/// **Java**: `BatchGetConfigUtils.parseRetryThresholdForBatchGet`, which throws on both.
fn parse_retry_range(label: &str, spec: &str) -> VeniceResult<RangeBasedRetryThreshold> {
    validate_range_based_retry_threshold(spec)
        .and_then(|()| RangeBasedRetryThreshold::parse(spec))
        .map_err(|e| {
            VeniceError::ConfigError(format!(
                "invalid {label} range-based retry threshold {spec:?}: {e}"
            ))
        })
}

/// Java's `\s`: space, tab, line feed, vertical tab, form feed and carriage return.
fn is_java_whitespace(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\u{0B}' | '\u{0C}' | '\r')
}

/// Match one server range against Java's `([0-9]+)-\s*([0-9]*):\s*([0-9]+)` and return its
/// delay. The lower bound and the delay must fit an `int`, as Java's `Integer.parseInt` requires.
/// An upper bound that does not would need the next range to start past it, so the lower bound
/// check covers it.
fn parse_server_range(segment: &str) -> Option<i32> {
    fn digits(s: &str) -> (&str, &str) {
        let end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
        s.split_at(end)
    }
    let (lower, rest) = digits(segment);
    let rest = rest
        .strip_prefix('-')?
        .trim_start_matches(is_java_whitespace);
    let (_upper, rest) = digits(rest);
    let rest = rest
        .strip_prefix(':')?
        .trim_start_matches(is_java_whitespace);
    let (delay, rest) = digits(rest);
    if lower.is_empty() || delay.is_empty() || !rest.is_empty() {
        return None;
    }
    lower.parse::<i32>().ok()?;
    delay.parse().ok()
}

/// Retriable wrapper around [`AvroGenericStoreClient`].
///
/// For single-key `get()` operations, this client races the original request against a
/// delayed retry. The first successful response wins. If the original request fails with
/// a non-429 error, an immediate error-retry is triggered without waiting for the
/// long-tail threshold.
///
/// **Java equivalent**: `com.linkedin.venice.fastclient.RetriableAvroGenericStoreClient<K, V>`
#[derive(Clone)]
pub struct RetriableAvroGenericStoreClient {
    /// The underlying dispatching client.
    delegate: Arc<AvroGenericStoreClient>,

    // --- Single-key (Phase 1) ---
    /// Threshold for triggering long-tail retry on single-get operations.
    ///
    /// **Java field**: `longTailRetryThresholdForSingleGetInMicroSeconds`
    /// (`RetriableAvroGenericStoreClient.java` line 50)
    long_tail_retry_threshold_for_single_get: Duration,

    /// Token-bucket retry manager for single-key long-tail retries. [`new`](Self::new) always
    /// creates one; `None` leaves the retries unbudgeted.
    ///
    /// **Java field**: `singleKeyLongTailRetryManager`
    /// (`RetriableAvroGenericStoreClient.java` line 61)
    single_key_long_tail_retry_manager: Option<Arc<RetryManager>>,

    // --- Multi-key (Phase 2) ---
    /// Flat threshold for batch-get long-tail retry (priority 1 over range-based).
    /// If > 0, this takes precedence and `batch_get_retry_threshold_map` is unused.
    ///
    /// **Java field**: `BatchGetRetryThresholdResolver.fixedThresholdInMicroSeconds`
    /// (`BatchGetRetryThresholdResolver.java` line 18)
    long_tail_retry_threshold_for_batch_get: Duration,

    /// Parsed range-based thresholds for batch-get (priority 2).
    /// Used when `long_tail_retry_threshold_for_batch_get` is zero, and `None` when it is not.
    ///
    /// **Java field**: `BatchGetRetryThresholdResolver.localThresholdsMs`
    /// (`BatchGetRetryThresholdResolver.java` line 21)
    batch_get_retry_threshold_map: Option<RangeBasedRetryThreshold>,

    /// Token-bucket retry manager for multi-key long-tail retries.
    /// Shared between batch-get and compute operations. [`new`](Self::new) always creates one;
    /// `None` leaves the retries unbudgeted.
    ///
    /// **Java field**: `multiKeyLongTailRetryManager`
    /// (`RetriableAvroGenericStoreClient.java` line 62)
    multi_key_long_tail_retry_manager: Option<Arc<RetryManager>>,

    /// Parsed range-based thresholds for compute. [`new`](Self::new) always parses them, as Java
    /// does whatever the compute flag says.
    ///
    /// **Java field**: `computeLongTailRetryThresholdMap`
    /// (`RetriableAvroGenericStoreClient.java` line 64)
    compute_retry_threshold_map: Option<RangeBasedRetryThreshold>,

    /// Whether the batch-get range was set explicitly, so the cluster's advertised thresholds
    /// do not replace it.
    ///
    /// **Java field**: `BatchGetRetryThresholdResolver.localRangeExplicit`
    batch_get_retry_range_explicit: bool,

    /// Whether the compute range was set explicitly, so the cluster's advertised thresholds do
    /// not replace it.
    ///
    /// **Java field**: `computeRetryRangeExplicit`
    compute_retry_range_explicit: bool,
}

/// Which type of retry was triggered.
///
/// **Java equivalent**: `RetriableAvroGenericStoreClient.RetryType`
#[derive(Debug, Clone, Copy)]
enum RetryType {
    LongTailRetry,
    ErrorRetry,
}

struct MultiKeyRetryResult<K, V> {
    /// Keys found, with their values, kept for a caller that collects the whole result.
    answered: HashMap<K, V>,
    /// Keys the store does not have, kept for a caller that collects the whole result.
    non_existing: HashSet<K>,
    /// Keys already sent to a streaming caller as they settled, which are in neither map.
    streamed: usize,
    original_drained: bool,
    /// Whether a retry was actually dispatched. `original_drained == false` alone does not
    /// imply the retry answered the caller: the original can answer every key between the
    /// timer firing and its stream closing, in which case no retry runs, and the original, which
    /// answered the read alone, is awaited rather than detached and marked discarded.
    retry_dispatched: bool,
    /// Whether the retry was the discarded side. The loop also ends when the original answers
    /// every key without its stream closing, so `original_drained == false` does not by itself
    /// mean the retry won — marking the original in that case would mark both attempts discarded
    /// and detach an original that answered every key.
    retry_abandoned: bool,
    /// Keys the retry actually resolved. Java increments `numKeysCompleted` only when the retry
    /// removes a still-pending key, so keys the original had already answered do not count.
    retry_resolved_keys: u64,
    /// A route was rejected for read quota and keys are still unanswered. Only a request that
    /// allows partial success ends this way, keeping the keys answered so far; one that does not
    /// fails with [`VeniceError::RateExceeded`].
    rate_exceeded: bool,
}

impl<K, V> MultiKeyRetryResult<K, V> {
    /// The race's outcome, with no retry dispatched, for the keys `settled` holds.
    fn settled_by(settled: SettledKeys<'_, K, V>) -> Self {
        Self {
            answered: settled.answered,
            non_existing: settled.non_existing,
            streamed: settled.streamed.len(),
            original_drained: false,
            retry_dispatched: false,
            retry_abandoned: false,
            retry_resolved_keys: 0,
            rate_exceeded: false,
        }
    }

    /// How many keys either attempt settled, kept or already streamed.
    fn settled(&self) -> usize {
        self.answered.len() + self.non_existing.len() + self.streamed
    }
}

/// The caller's end of a streaming request.
type ResultSender<K, V> = tokio::sync::mpsc::Sender<VeniceResult<(K, Option<V>)>>;

/// Where a retry attempt hands each answer to the race as it arrives: a value found, or `None`
/// for a key the store does not have.
type RetryAnswers<K, V> = tokio::sync::mpsc::UnboundedSender<(K, Option<V>)>;

/// The keys a multi-key retry race has settled, each by the first answer either attempt gave for
/// it. A caller that collects the whole result gets the answers kept here; a streaming caller is
/// sent each one as it settles.
///
/// **Java**: `deliverRecord` removes the key from `pendingKeysFuture` and completes its future,
/// which hands the record to the caller's `onRecordReceived` at once; a later answer for the same
/// key finds it removed and is dropped (`RetriableAvroGenericStoreClient.java` lines 392-393,
/// 531-543).
struct SettledKeys<'a, K, V> {
    answered: HashMap<K, V>,
    non_existing: HashSet<K>,
    /// Keys sent to the streaming caller, whose answers are not kept.
    streamed: HashSet<K>,
    stream: Option<&'a ResultSender<K, V>>,
    /// The read's progress, told of each key as it settles.
    progress: Option<&'a ReadProgress>,
}

impl<'a, K: VeniceKeyBound, V> SettledKeys<'a, K, V> {
    fn new(stream: Option<&'a ResultSender<K, V>>, progress: Option<&'a ReadProgress>) -> Self {
        Self {
            answered: HashMap::new(),
            non_existing: HashSet::new(),
            streamed: HashSet::new(),
            stream,
            progress,
        }
    }

    fn contains(&self, key: &K) -> bool {
        self.answered.contains_key(key)
            || self.non_existing.contains(key)
            || self.streamed.contains(key)
    }

    fn len(&self) -> usize {
        self.answered.len() + self.non_existing.len() + self.streamed.len()
    }

    /// Settle `key` with `answer` unless an earlier answer already settled it, and say whether
    /// this one did.
    async fn settle(&mut self, key: K, answer: Option<V>) -> bool {
        if self.contains(&key) {
            return false;
        }
        if let Some(progress) = self.progress {
            progress.received(answer.is_some());
        }
        match self.stream {
            Some(stream) => {
                self.streamed.insert(key.clone());
                // A caller that stopped reading does not stop the race: the request runs on as
                // if it were still read (see `run_to_completion`).
                let _ = stream.send(Ok((key, answer))).await;
            }
            None => match answer {
                Some(value) => {
                    self.answered.insert(key, value);
                }
                None => {
                    self.non_existing.insert(key);
                }
            },
        }
        true
    }
}

/// What the caller of a multi-key read with long-tail retry has received so far, as each key
/// settles.
///
/// **Java**: `StatsAvroGenericStoreClient` wraps the caller's callback above the retry layer in a
/// `StatTrackingStreamingCallBack`, which tracks the read's streaming progress and counts the keys
/// received with a value in the request's `successRequestKeyCount`
/// (`StatsAvroGenericStoreClient.java` lines 338-345). The read records that count as its response
/// key count, healthy or not.
struct ReadProgress {
    tracker: StreamingResponseTracker,
    found: AtomicUsize,
}

impl ReadProgress {
    fn new(metrics: &ClientMetrics, request_type: RequestType, key_count: usize) -> Self {
        Self {
            tracker: metrics.create_streaming_response_tracker(request_type, key_count),
            found: AtomicUsize::new(0),
        }
    }

    fn received(&self, found: bool) {
        self.tracker.record_received();
        if found {
            self.found.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn found(&self) -> usize {
        self.found.load(Ordering::Relaxed)
    }
}

/// The request metrics outcome of a multi-key read with long-tail retry that `failed` or not,
/// whose caller received `found` keys with a value.
///
/// **Java**: the read completes normally once its caller has every key, and is otherwise
/// unhealthy (`RetriableAvroGenericStoreClient.java` lines 479-502). A read that allows partial
/// success then completes with a partial response, and the stats layer reports the first route
/// failure of its original attempt, or failing that the failure the read ended with
/// (`setPartialResponseExceptionIfNull`; `StatsAvroGenericStoreClient.java` lines 158-164). Any
/// other read fails with a `VeniceClientException` wrapping its failure, which reports 500
/// (`BasicClientStats.getUnhealthyRequestHttpStatus`).
fn multi_key_read_outcome<K, V>(
    result: &VeniceResult<MultiKeyRetryResult<K, V>>,
    failed: bool,
    total_key_count: usize,
    is_partial_success_allowed: bool,
    found: usize,
    original_failure_status: Option<u16>,
) -> RequestOutcome {
    let (is_healthy, http_status) = if !failed {
        (true, if found > 0 { SC_OK } else { SC_NOT_FOUND } as u16)
    } else if is_partial_success_allowed {
        let status = original_failure_status.unwrap_or_else(|| match result {
            Ok(result) if result.rate_exceeded => SC_TOO_MANY_REQUESTS as u16,
            Err(e) => app_http_status_from_error(e),
            Ok(_) => SC_INTERNAL_SERVER_ERROR as u16,
        });
        (false, status)
    } else {
        (false, SC_INTERNAL_SERVER_ERROR as u16)
    };
    RequestOutcome {
        is_healthy,
        http_status,
        request_key_count: total_key_count as u64,
        response_key_count: found as u64,
    }
}

/// How a single get with long-tail retry ended, for its request metrics.
#[derive(Clone, Copy, Debug)]
enum GetAnswer {
    Value,
    Missing,
    Failed,
}

impl GetAnswer {
    fn of<T>(result: &VeniceResult<Option<T>>) -> Self {
        match result {
            Ok(Some(_)) => Self::Value,
            Ok(None) => Self::Missing,
            Err(_) => Self::Failed,
        }
    }

    /// The read's outcome. **Java**: a failed read records 500 whatever failed, as
    /// `CompletableFuture.allOf` hands the stats layer a `CompletionException`, which
    /// `BasicClientStats.getUnhealthyRequestHttpStatus` does not unwrap
    /// (`RetriableAvroGenericStoreClient.java` lines 263-275). A read its retry answers counts its
    /// value, where Java counts the original's `successRequestKeyCount` and so records such a read
    /// as a 404 with no response key.
    fn outcome(self) -> RequestOutcome {
        let (is_healthy, http_status, response_key_count) = match self {
            Self::Value => (true, SC_OK, 1),
            Self::Missing => (true, SC_NOT_FOUND, 0),
            Self::Failed => (false, SC_INTERNAL_SERVER_ERROR, 0),
        };
        RequestOutcome {
            is_healthy,
            http_status: http_status as u16,
            request_key_count: 1,
            response_key_count,
        }
    }
}

/// The record of a single get with long-tail retry, shared by the retry layer and the task that
/// runs the get's original attempt.
///
/// The retry layer records the read once it has its answer. A caller can stop waiting before then
/// only while the retry layer runs in the caller's own future, before a retry is sent: the race and
/// the error retry run in a task of their own. The read then ends with its original's answer, as
/// no retry will be sent, so the original's task records it with that answer.
struct SingleGetRecord {
    state: std::sync::Mutex<SingleGetRecordState>,
}

struct SingleGetRecordState {
    /// Taken by whoever records the read.
    recorder: Option<ReadRecorder>,
    /// The original's answer, once it has one.
    original_answer: Option<GetAnswer>,
    /// The retry layer stopped before recording the read.
    caller_gone: bool,
}

impl SingleGetRecord {
    fn new(recorder: ReadRecorder) -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(SingleGetRecordState {
                recorder: Some(recorder),
                original_answer: None,
                caller_gone: false,
            }),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, SingleGetRecordState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Called by the original's task with its answer, which records the read if the retry layer
    /// is gone.
    fn original_answered(&self, answer: GetAnswer) {
        let recorder = {
            let mut state = self.state();
            state.original_answer = Some(answer);
            if state.caller_gone {
                state.recorder.take()
            } else {
                None
            }
        };
        if let Some(recorder) = recorder {
            recorder.record(answer.outcome());
        }
    }
}

/// The retry layer's hold on a single get's record. Recording through it records the read;
/// dropping it before then leaves the read to the original's task.
struct SingleGetRecordOwner(Option<Arc<SingleGetRecord>>);

impl SingleGetRecordOwner {
    fn record<T>(mut self, result: &VeniceResult<Option<T>>) {
        if let Some(record) = self.0.take() {
            let recorder = record.state().recorder.take();
            if let Some(recorder) = recorder {
                recorder.record(GetAnswer::of(result).outcome());
            }
        }
    }
}

impl Drop for SingleGetRecordOwner {
    fn drop(&mut self) {
        if let Some(record) = self.0.take() {
            let recorded = {
                let mut state = record.state();
                state.caller_gone = true;
                match state.original_answer {
                    Some(answer) => state.recorder.take().map(|recorder| (recorder, answer)),
                    None => None,
                }
            };
            if let Some((recorder, answer)) = recorded {
                recorder.record(answer.outcome());
            }
        }
    }
}

/// How a multi-key request with long-tail retry ends once no attempt is still answering for it:
/// `result` holds the keys settled, and `error` and `saw_rate_exceeded` the failure it ends with if
/// keys remain, that of the attempt that finished last when a retry ran.
fn settle_multi_key_request<K, V>(
    mut result: MultiKeyRetryResult<K, V>,
    total_key_count: usize,
    saw_rate_exceeded: bool,
    error: Option<VeniceError>,
    is_partial_success_allowed: bool,
) -> VeniceResult<MultiKeyRetryResult<K, V>> {
    let settled = result.settled();
    // A 429 that the retry outran is not the caller's outcome: Java completes normally once
    // no keys are pending, whichever attempt supplied them. When keys do remain, the quota
    // rejection outranks any aggregate error captured alongside it, so this is checked before
    // the two branches below: store-level shedding keys off `RateExceeded`, and an aggregate
    // error carries the rejection only as text, so returning that is recorded as an accept.
    // Java keeps an attempt's first route failure, so a 429 that follows another failure is lost
    // there; keeping it is a deliberate difference, which follows what Java's own comment says it
    // intends: a 429 from any route cancels the retry and ends the request
    // (`RetriableAvroGenericStoreClient.java` lines 457-460).
    // A request that allows partial success keeps the keys answered so far, as Java's streaming
    // callback has already received them.
    if saw_rate_exceeded && settled < total_key_count {
        if is_partial_success_allowed {
            result.rate_exceeded = true;
            return Ok(result);
        }
        return Err(VeniceError::RateExceeded);
    }
    if let Some(e) = error {
        // **Java**: `finalRequestCompletionFuture.whenComplete` → if both original and retry
        // had exceptions → `completeExceptionally(savedException)` (lines 479-502, 563-574).
        // If we have no results at all and an error occurred, propagate the error
        // instead of returning a silent empty success.
        if settled == 0 {
            return Err(e);
        }
        // A caller that disallows partial success must not receive a short map. Java completes
        // exceptionally whenever a route did not complete and `isPartialSuccessAllowed` is false,
        // regardless of how many keys the other routes managed to return — so a single resolved
        // key must not mask the failure of the rest.
        if !is_partial_success_allowed && settled < total_key_count {
            return Err(e);
        }
    }
    Ok(result)
}

/// Whether a multi-key request with long-tail retry failed, for its retry metrics: it ended on an
/// error, on a 429, or with keys neither attempt answered, which only a request allowing partial
/// success returns.
///
/// **Java**: `StatsAvroGenericStoreClient.recordRequestMetrics` counts a request that completed
/// with a partial response as an exception (line 160), and then records neither the retry's
/// success key count nor a retry win (line 226).
fn multi_key_request_failed<K, V>(
    result: &VeniceResult<MultiKeyRetryResult<K, V>>,
    total_key_count: usize,
) -> bool {
    result
        .as_ref()
        .map_or(true, |r| r.rate_exceeded || r.settled() < total_key_count)
}

/// Send what is left of a retried streaming request's outcome to its receiver, which the race has
/// already sent each settled key: any keys kept rather than sent, then a
/// [`VeniceError::RateExceeded`] item if a 429 left keys unanswered, as the stream without retry
/// sends that item alongside the keys the other routes answered, or the request's error.
async fn send_multi_key_retry_result<K, V>(
    tx: &tokio::sync::mpsc::Sender<VeniceResult<(K, Option<V>)>>,
    result: VeniceResult<MultiKeyRetryResult<K, V>>,
) {
    match result {
        Ok(result) => {
            for (k, v) in result.answered {
                let _ = tx.send(Ok((k, Some(v)))).await;
            }
            for k in result.non_existing {
                let _ = tx.send(Ok((k, None))).await;
            }
            if result.rate_exceeded {
                let _ = tx.send(Err(VeniceError::RateExceeded)).await;
            }
        }
        Err(e) => {
            let _ = tx.send(Err(e)).await;
        }
    }
}

struct AbortOnDrop(Option<tokio::task::AbortHandle>);

impl AbortOnDrop {
    fn new(abort_handle: tokio::task::AbortHandle) -> Self {
        Self(Some(abort_handle))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(abort_handle) = &self.0 {
            abort_handle.abort();
        }
    }
}

/// Run a retried request in a task of its own and wait for its answer.
///
/// A caller that drops the returned future stops waiting but cancels nothing: the request runs on
/// as if it were still awaited, so the retry still fires at the threshold, the attempt that loses
/// the race is still marked discarded, both attempts finish (the original's Helix group latency is
/// recorded when it completes) and the request records the metrics it would record if awaited.
/// Racing the attempts in the caller's own future would drop the race with the future.
///
/// **Java**: cancelling the caller's future does not reach the requests under it.
/// `HelixGroupRoutingStrategy` records the group latency when the request's result future
/// completes (lines 108-112), and `StatsAvroGenericStoreClient.recordRequestMetrics` records the
/// request from the retry layer's own future (line 143).
async fn run_to_completion<R: Send + 'static>(
    request: impl Future<Output = VeniceResult<R>> + Send + 'static,
    operation: &str,
) -> VeniceResult<R> {
    tokio::spawn(request).await.unwrap_or_else(|e| {
        Err(VeniceError::ClientException(format!(
            "{operation} task died: {e}"
        )))
    })
}

/// Hand a retry attempt's answers to the race as they arrive, and say how the attempt ended: with
/// [`VeniceError::RateExceeded`] when the servers rejected one of its routes for read quota,
/// otherwise with its first error, otherwise fine.
///
/// The answers the retry delivered stand whatever its other routes do afterwards, and the error
/// only decides how the request ends if keys remain and the retry is the last attempt to finish.
/// A 429 is reported whatever error came before it, as the original's is (see
/// `settle_multi_key_request`). **Java**: the retry's callback completes each record into the
/// original request as it arrives (`RetriableAvroGenericStoreClient.java` line 536), and its
/// `onCompletion` saves the attempt's first route failure (lines 553-563).
async fn forward_retry_answers<K, V>(
    mut rx: tokio::sync::mpsc::Receiver<VeniceResult<(K, Option<V>)>>,
    answers: RetryAnswers<K, V>,
) -> VeniceResult<()> {
    let mut rate_exceeded = false;
    let mut first_error: Option<VeniceError> = None;
    while let Some(item) = rx.recv().await {
        match item {
            Ok(answer) => {
                // The race stops listening once every key is settled. The attempt still runs to
                // its end, so its routes' trackers see it through.
                let _ = answers.send(answer);
            }
            Err(VeniceError::RateExceeded) => rate_exceeded = true,
            Err(e) => {
                // Keep draining rather than abandoning the fan-out: this attempt's other routes
                // may still deliver keys, and Java's `onRecordReceived` completes them regardless
                // of a saved exception. First error wins, matching `savedException.compareAndSet`.
                first_error.get_or_insert(e);
            }
        }
    }
    if rate_exceeded {
        return Err(VeniceError::RateExceeded);
    }
    match first_error {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

impl RetriableAvroGenericStoreClient {
    /// Create a new `RetriableAvroGenericStoreClient`.
    ///
    /// The client retries single gets, batch gets and compute alike: the per-operation
    /// long-tail retry flags in `config` only decide whether
    /// [`AvroFastClient`](crate::client::AvroFastClient) builds this client, as they decide in
    /// Java's `ClientFactory` (`ClientFactory.java:113-115`).
    ///
    /// # Errors
    /// * [`VeniceError::ConfigError`] — a retry setting Java rejects: a zero
    ///   `long_tail_retry_threshold_for_single_get` while single-get retry is enabled
    ///   (`ClientConfig.java:218-224`), a `retry_budget_percentage` outside [0.0, 1.0]
    ///   (`ClientConfig.java:288-290`), or an empty or malformed range for batch get (when it has
    ///   no fixed threshold) or compute, which `BatchGetConfigUtils.parseRetryThresholdForBatchGet`
    ///   throws on when Java's constructor parses it. `ClientConfig`'s fields are public, so a
    ///   config can reach here without the builder's checks.
    ///
    /// **Java constructor**: `RetriableAvroGenericStoreClient(InternalAvroStoreClient, ClientConfig, TimeoutProcessor)`
    /// (`RetriableAvroGenericStoreClient.java` lines 68-113)
    pub fn new(delegate: Arc<AvroGenericStoreClient>, config: &ClientConfig) -> VeniceResult<Self> {
        // **Java**: `ClientConfig.java:218-224` checks the threshold only while single-get retry
        // is enabled.
        if config.long_tail_retry_enabled_for_single_get
            && config.long_tail_retry_threshold_for_single_get.is_zero()
        {
            return Err(VeniceError::ConfigError(
                "long_tail_retry_threshold_for_single_get must be positive while single-get \
                 long-tail retry is enabled, but got 0"
                    .to_string(),
            ));
        }

        // --- Retry managers ---
        // **Java**: lines 88-104 — both created whatever the flags say.
        let metrics_settings = config.metrics_settings();
        let single_key_retry_manager = Some(RetryManager::new(
            config.store_name(),
            RequestType::SingleGet,
            RequestRetryType::LongTailRetry,
            config.long_tail_retry_budget_enforcement_window_ms,
            config.retry_budget_percentage,
            &metrics_settings,
        )?);
        let multi_key_retry_manager = Some(RetryManager::new(
            config.store_name(),
            RequestType::MultiGet,
            RequestRetryType::LongTailRetry,
            config.long_tail_retry_budget_enforcement_window_ms,
            config.retry_budget_percentage,
            &metrics_settings,
        )?);

        // --- Batch-get thresholds ---
        // Priority 1: flat threshold > 0 → use it, skip range-based parse.
        // Priority 2: parse range-based config string.
        // **Java**: `BatchGetRetryThresholdResolver` constructor
        let batch_get_retry_threshold_map =
            if config.long_tail_retry_threshold_for_batch_get > Duration::ZERO {
                // Flat threshold set — range-based map left empty (Java: new TreeMap<>())
                None
            } else {
                Some(parse_retry_range(
                    "batch-get",
                    &config.long_tail_range_based_retry_threshold_for_batch_get,
                )?)
            };

        // --- Compute thresholds ---
        // **Java**: lines 111-112 — always range-based, no flat threshold option, and parsed
        // whatever the compute flag says.
        let compute_retry_threshold_map = Some(parse_retry_range(
            "compute",
            &config.long_tail_range_based_retry_threshold_for_compute,
        )?);

        Ok(Self {
            delegate,
            // Phase 1
            long_tail_retry_threshold_for_single_get: config
                .long_tail_retry_threshold_for_single_get,
            single_key_long_tail_retry_manager: single_key_retry_manager,
            // Phase 2
            long_tail_retry_threshold_for_batch_get: config.long_tail_retry_threshold_for_batch_get,
            batch_get_retry_threshold_map,
            multi_key_long_tail_retry_manager: multi_key_retry_manager,
            compute_retry_threshold_map,
            batch_get_retry_range_explicit: config.batch_get_retry_range_explicit,
            compute_retry_range_explicit: config.compute_retry_range_explicit,
        })
    }

    /// Look up the retry threshold for a batch-get with the given key count.
    ///
    /// Priority 1: flat threshold (`long_tail_retry_threshold_for_batch_get > 0`).
    /// Priority 2: the thresholds the store's cluster advertises, unless the local range was
    /// set explicitly.
    /// Priority 3: range-based lookup from `batch_get_retry_threshold_map`.
    /// Returns `None`, so that the batch is not retried, for an empty key set and for a client
    /// built without a range.
    ///
    /// **Java method**: `BatchGetRetryThresholdResolver.getThresholdInMicroSeconds(int)`
    fn get_batch_get_retry_threshold(&self, num_keys: usize) -> Option<Duration> {
        // **Java**: an empty key set goes to the dispatching client without retry
        // (`RetriableAvroGenericStoreClient.streamingBatchGet`, lines 308-311).
        if num_keys == 0 {
            return None;
        }
        if self.long_tail_retry_threshold_for_batch_get > Duration::ZERO {
            // **Java**: if (fixedThresholdInMicroSeconds > 0) return it
            return Some(self.long_tail_retry_threshold_for_batch_get);
        }
        let local = self.batch_get_retry_threshold_map.as_ref()?;
        self.threshold_for(local, self.batch_get_retry_range_explicit, num_keys)
    }

    /// Look up the retry threshold for a compute operation with the given key count.
    ///
    /// No flat threshold option for compute: the cluster's advertised thresholds apply unless
    /// the local range was set explicitly, and the local range otherwise.
    /// Returns `None`, so that the request is not retried, for an empty key set and for a client
    /// built without a range.
    ///
    /// **Java method**: `RetriableAvroGenericStoreClient.getLongTailRetryThresholdForComputeInMicroSeconds(int)`
    fn get_compute_retry_threshold(&self, num_keys: usize) -> Option<Duration> {
        // **Java**: an empty key set goes to the dispatching client without retry
        // (`RetriableAvroGenericStoreClient.compute`, lines 334-337).
        if num_keys == 0 {
            return None;
        }
        let local = self.compute_retry_threshold_map.as_ref()?;
        self.threshold_for(local, self.compute_retry_range_explicit, num_keys)
    }

    /// The threshold for `num_keys` from the cluster's advertised policy, or from `local` when
    /// the local range was set explicitly or the cluster advertises none.
    ///
    /// **Java**: `MultiKeyLongTailRetryThresholds policy = explicit ? null : serverRetryPolicy.get()`
    fn threshold_for(
        &self,
        local: &RangeBasedRetryThreshold,
        local_range_explicit: bool,
        num_keys: usize,
    ) -> Option<Duration> {
        if !local_range_explicit
            && let Some(policy) = self
                .delegate
                .metadata()
                .multi_key_long_tail_retry_thresholds()
        {
            return policy.threshold_for_key_count(num_keys);
        }
        local.threshold_for_key_count(num_keys)
    }

    /// Get a single value by key, with long-tail and error retry.
    ///
    /// Races the original request against a delayed retry. The first successful response
    /// wins. If the original request fails with a non-429 error before the long-tail
    /// threshold, an immediate error-retry is triggered.
    ///
    /// The retry state is not handed back to the caller: unlike Java's
    /// `get(GetRequestContext, K)`, this method builds its own request context. Whether a retry
    /// ran, and whether it won, is recorded in the retry metrics
    /// (`venice.fast_client.retry.call_count`, `venice.fast_client.retry.request.win_count`).
    ///
    /// **Java method**: `RetriableAvroGenericStoreClient.get(GetRequestContext, K)`
    pub async fn get<K: VeniceKeyBound>(
        &self,
        key: &K,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<Option<EntityResponse>> {
        self.get_read(key, ctx, raw_entity()).await
    }

    /// [`get`](Self::get), with each attempt reading its value by `read` before the race takes
    /// it (see [`ValueRead`]). A value that does not read fails its attempt, so a failed original
    /// makes an error retry, as a value that fails to deserialize does in Java.
    pub(crate) async fn get_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        key: &K,
        ctx: &impl RequestExtension,
        read: ValueRead<EntityResponse, T>,
    ) -> VeniceResult<Option<T>> {
        // The read is recorded once, here, above its attempts (see `ReadRecorder`). Each attempt
        // carries an `AbandonSignal` saying it is one side of the race, and records none of the
        // read's request metrics.
        let recorder = ReadRecorder::start(self.client_metrics(), RequestType::SingleGet, 1);
        let call_context = &self.delegate.call_context(ctx);
        debug!(
            "Retriable single-get: threshold={:?}, retry_manager={}",
            self.long_tail_retry_threshold_for_single_get,
            self.single_key_long_tail_retry_manager.is_some()
        );
        let mut request_context = GetRequestContext::<K>::new();
        // Record request for retry budget tracking.
        // **Java**: singleKeyLongTailRetryManager.recordRequest(); (line 167)
        if let Some(ref mgr) = self.single_key_long_tail_retry_manager {
            mgr.record_request();
        }

        let threshold = self.long_tail_retry_threshold_for_single_get;

        let original_abandon_signal = recorder.original_signal();
        let record = SingleGetRecord::new(recorder);
        let owner = SingleGetRecordOwner(Some(Arc::clone(&record)));
        let orig_delegate = Arc::clone(&self.delegate);
        let orig_key = key.clone();
        let orig_li = call_context.clone();
        let orig_abandon_signal = original_abandon_signal.clone();
        // The original publishes the replica it picked so the retry can avoid it.
        let original_route = SelectedRoute::new();
        let orig_route_slot = original_route.clone();
        let orig_read = Arc::clone(&read);
        let mut original_handle = tokio::spawn(async move {
            let result = orig_delegate
                .get_speculative(
                    &orig_key,
                    &orig_li,
                    SpeculativeAttempt {
                        abandon_signal: Some(&orig_abandon_signal),
                        publish_route: Some(&orig_route_slot),
                        exclude_route: None,
                    },
                    &*orig_read,
                )
                .await;
            record.original_answered(GetAnswer::of(&result));
            result
        });

        // Race original request against the long-tail timer.
        // `biased` prefers the original: if it answered in the same wakeup the timer fired,
        // there is no reason to dispatch a retry.
        let original_completed_early = tokio::select! {
            biased;
            orig_result = &mut original_handle => {
                Some(orig_result)
            }
            _ = sleep(threshold) => {
                None
            }
        };

        // --- Path 1: Original completed before the long-tail threshold ---
        if let Some(join_result) = original_completed_early {
            let result = match join_result {
                Ok(r) => r,
                Err(join_err) => {
                    let result = Err(VeniceError::ClientException(format!(
                        "Original get task failed: {join_err}"
                    )));
                    owner.record(&result);
                    return result;
                }
            };
            return match result {
                Ok(_) => {
                    owner.record(&result);
                    result
                }
                Err(VeniceError::RateExceeded) => {
                    // 429: do not retry.
                    // **Java**: if (isExceptionCausedByTooManyRequests(throwable)) abort retry
                    owner.record(&result);
                    result
                }
                Err(_) => {
                    // Non-429 error: trigger an immediate error retry.
                    // **Java**: requestContext.retryContext = new RetryContext();
                    // **Java**: requestContext.retryContext.errorRetryRequestTriggered = true;
                    self.init_retry_context(&mut request_context, RetryType::ErrorRetry);

                    // The retry budget gates long-tail retries only: Java short-circuits on
                    // `savedException != null` before consulting `isRetryAllowed`, so a request
                    // that already failed always gets its second attempt. Gating it here would
                    // strand exactly the requests this retry exists to rescue, since a routing
                    // timeout arrives on this path.
                    debug!("Original single-get failed, triggering error retry");
                    // **Java**: the error retry runs through the same `retryTask`, which builds
                    // `createRetryRequestContext()` and so excludes the replica the original
                    // used — the one that just failed.
                    //
                    // Like a long-tail retry, the error retry runs in a task of its own, so a
                    // caller that stops waiting does not cancel it (see Path 2).
                    let retry_client = self.clone();
                    let key = key.clone();
                    let call_context = call_context.clone();
                    run_to_completion(
                        async move {
                            let error_retry_signal = AbandonSignal::new();
                            let error_retry_result = match retry_client
                                .delegate
                                .get_speculative(
                                    &key,
                                    &call_context,
                                    SpeculativeAttempt {
                                        abandon_signal: Some(&error_retry_signal),
                                        publish_route: None,
                                        exclude_route: Some(&original_route),
                                    },
                                    &*read,
                                )
                                .await
                            {
                                Ok(value) => {
                                    request_context
                                        .get_retry_context_mut()
                                        .unwrap()
                                        .set_retry_win(true);
                                    Ok(value)
                                }
                                Err(_) => result, // Retry also failed, return original error
                            };
                            retry_client.record_single_get_retry_metrics(&request_context);
                            owner.record(&error_retry_result);
                            error_retry_result
                        },
                        "Error-retried get",
                    )
                    .await
                }
            };
        }

        // --- Path 2: Long-tail threshold exceeded, original still running ---
        // **Java**: requestContext.retryContext = new RetryContext();
        // **Java**: requestContext.retryContext.longTailRetryRequestTriggered = true;
        self.init_retry_context(&mut request_context, RetryType::LongTailRetry);
        debug!("Long-tail threshold exceeded for single-get, attempting retry");

        let retry_allowed = self
            .single_key_long_tail_retry_manager
            .as_ref()
            .is_none_or(|mgr| mgr.is_retry_allowed());

        if !retry_allowed {
            // Budget exhausted — just wait for the original to complete.
            // **Java**: originalRequestFuture.whenComplete -> retryFuture.complete/completeExceptionally
            self.record_single_get_retry_metrics(&request_context);
            let result = match original_handle.await {
                Ok(result) => result,
                Err(join_err) => Err(VeniceError::ClientException(format!(
                    "Original get task failed: {join_err}"
                ))),
            };
            owner.record(&result);
            return result;
        }

        let retry_abandon_signal = AbandonSignal::new();
        let retry_delegate = Arc::clone(&self.delegate);
        let retry_key = key.clone();
        let retry_li = call_context.clone();
        let retry_abandon_signal_inner = retry_abandon_signal.clone();
        // **Java**: `retryRequestContext` inherits the original's route map, so replica
        // selection skips the replica the original is still waiting on. The slot is passed rather
        // than read here, so the retry sees a replica the original publishes after this point.
        let excluded = original_route.clone();
        let retry_read = Arc::clone(&read);
        let mut retry_handle = tokio::spawn(async move {
            retry_delegate
                .get_speculative(
                    &retry_key,
                    &retry_li,
                    SpeculativeAttempt {
                        abandon_signal: Some(&retry_abandon_signal_inner),
                        publish_route: None,
                        exclude_route: Some(&excluded),
                    },
                    &*retry_read,
                )
                .await
        });

        // Once the retry is sent, the race runs in a task of its own, so a caller that stops
        // waiting changes nothing about it: the read is recorded once it has its answer, retry
        // metrics included, as if the caller still waited. A get dropped before the threshold
        // sends no retry, where Java's timer still sends one, and is recorded with its original's
        // answer (see `SingleGetRecord`); running the race in its own task from the start would
        // cost every single get another task.
        // **Java**: cancelling the caller's future does not reach the attempts under it, and
        // `StatsAvroGenericStoreClient.recordRequestMetrics` records the read once, from the
        // retry layer's own future (line 143).
        let retry_client = self.clone();
        run_to_completion(
            async move {
                // Race the original (still running) and the retry.
                // First successful result wins. If both fail, return the original error.
                // Both attempts run to completion: the loser's RequestTracker feeds the routing
                // timeout and the instance's pending-request counter.
                // **Java**: CompletableFuture.allOf(originalRequestFuture, retryFuture).whenComplete(...)
                let result = {
                    let retry_ctx = request_context.get_retry_context_mut().unwrap();
                    tokio::select! {
                        biased;
                        orig_result = &mut original_handle => {
                            match orig_result {
                                Ok(Ok(value)) => {
                                    // **Java**: requestContext.retryContext.retryWin = false;
                                    retry_abandon_signal.mark();
                                    retry_ctx.set_retry_win(false);
                                    Ok(value)
                                }
                                Ok(Err(orig_err)) => {
                                    // Original failed — wait for retry.
                                    match (&mut retry_handle).await {
                                        Ok(Ok(value)) => {
                                            retry_ctx.set_retry_win(true);
                                            Ok(value)
                                        }
                                        Ok(Err(_retry_err)) => Err(orig_err),
                                        Err(join_err) => Err(VeniceError::ClientException(
                                            format!("Retry get task failed: {join_err}")
                                        )),
                                    }
                                }
                                Err(join_err) => {
                                    retry_abandon_signal.mark();
                                    Err(VeniceError::ClientException(
                                        format!("Original get task failed: {join_err}")
                                    ))
                                }
                            }
                        }
                        retry_result = &mut retry_handle => {
                            match retry_result {
                                Ok(Ok(value)) => {
                                    // **Java**: requestContext.retryContext.retryWin = true;
                                    original_abandon_signal.mark();
                                    retry_ctx.set_retry_win(true);
                                    Ok(value)
                                }
                                Ok(Err(_retry_err)) => {
                                    // Retry failed — wait for original.
                                    match (&mut original_handle).await {
                                        Ok(Ok(value)) => {
                                            retry_ctx.set_retry_win(false);
                                            Ok(value)
                                        }
                                        Ok(Err(orig_err)) => Err(orig_err),
                                        Err(join_err) => Err(VeniceError::ClientException(
                                            format!("Original get task failed: {join_err}")
                                        )),
                                    }
                                }
                                Err(join_err) => {
                                    // Retry task panicked — wait for original.
                                    match (&mut original_handle).await {
                                        Ok(orig_result) => orig_result,
                                        Err(join_err2) => Err(VeniceError::ClientException(
                                            format!("Both tasks failed: original={join_err2}, retry={join_err}")
                                        )),
                                    }
                                }
                            }
                        }
                    }
                };
                retry_client.record_single_get_retry_metrics(&request_context);
                owner.record(&result);
                result
            },
            "Retried get",
        )
        .await
    }

    /// Multi-key streaming retry for both batch-get and compute operations.
    ///
    /// This is the Rust equivalent of Java's `retryStreamingMultiKeyRequest`. It handles:
    /// 1. Firing the original streaming request and collecting per-key results
    /// 2. Scheduling a long-tail retry after the threshold delay
    /// 3. Retrying only pending (unanswered) keys
    /// 4. Merging results (first response per key wins)
    ///
    /// Unlike single-key `get()`, there is no error-retry path — only long-tail retry
    /// on a timer. An original that has finished with a 429 (rate-exceeded) from any route is
    /// not retried; a route's 429 while the original's other routes are still running is not
    /// known to Java's retry task yet, so the pending keys are retried as usual.
    ///
    /// The caller provides:
    /// - `original_rx`: a receiver from the original streaming request
    /// - `retry_fn`: an async function that retries the given pending keys, handing each answer
    ///   to the race as it arrives
    /// - `stream`: for a streaming caller, its end of the stream, which is sent each key's first
    ///   answer from either attempt as soon as it arrives. Without it the answers are kept and
    ///   returned when the race ends.
    /// - `progress`: the read's progress, told of each key as it settles, which the read records
    ///   (see [`ReadProgress`])
    ///
    /// **Java method**: `RetriableAvroGenericStoreClient.retryStreamingMultiKeyRequest`
    /// (`RetriableAvroGenericStoreClient.java` lines 363-503)
    ///
    /// ## Line-by-line Java mapping
    ///
    /// | Rust                                       | Java (RetriableAvroGenericStoreClient.java)             |
    /// |--------------------------------------------|---------------------------------------------------------|
    /// | `retry_manager.record_requests(n)`         | `multiKeyLongTailRetryManager.recordRequests(n)` (476)  |
    /// | `pendingKeysFuture` → `pending_keys`       | `VeniceConcurrentHashMap<K, CF> pendingKeysFuture` (389)|
    /// | `tokio::select! { rx.recv(), sleep() }`    | `timeoutProcessor.schedule(retryTask, threshold)` (434-454) |
    /// | `settled.settle(key, answer)`              | `pendingKeysFuture.remove(key); removed.complete(value)` (533-536) |
    /// | `saw_rate_exceeded` flag                   | `isExceptionCausedByTooManyRequests(savedException)` (401) |
    /// | `pending_keys = all - settled`             | `pendingKeysFuture.keySet()` (409)                      |
    /// | `is_retry_allowed_n(pending.len())`        | `multiKeyLongTailRetryManager.isRetryAllowed(size)` (408) |
    /// | `retry_fn(pending_keys, retry_answers)`    | `streamingRequestExecutor.trigger(retryCtx, ...)` (416-425) |
    /// | `settle` drops a key's later answer        | `pendingKeysFuture.remove(key)` returns null (533)      |
    /// | 429 from a finished original → skip retry  | `finalRequestCompletionFuture.completeExceptionally` (404, 573) |
    /// | drain `rx` after retry fires               | original callback continues populating pending map      |
    /// | `retry_answers_rx.recv()` in the select    | `getStreamingCallback` for the retry delivers into the same map (419) |
    ///
    /// ## Differences from Java
    ///
    /// - Java fires original + schedules retry concurrently via callbacks; Rust uses
    ///   `tokio::select!` to race the streaming receiver against a sleep timer.
    /// - Java tracks pending keys in a `VeniceConcurrentHashMap` shared between original
    ///   and retry callbacks; Rust computes pending keys as `all_keys - settled` when
    ///   the timer fires, since we have sequential access to the receiver.
    /// - Java's `getStreamingCallback` (lines 510-579) handles `onRecordReceived` and
    ///   `onCompletion`; Rust handles these inline in the `rx.recv()` loop.
    #[allow(clippy::too_many_arguments)]
    async fn retry_streaming_multi_key_request<K, V, RetryFut>(
        &self,
        all_keys: HashSet<K>,
        threshold: Duration,
        mut rx: tokio::sync::mpsc::Receiver<VeniceResult<(K, Option<V>)>>,
        retry_fn: impl FnOnce(HashSet<K>, RetryAnswers<K, V>) -> RetryFut,
        retry_abandon_signal: &AbandonSignal,
        is_partial_success_allowed: bool,
        stream: Option<&ResultSender<K, V>>,
        progress: Option<&ReadProgress>,
    ) -> VeniceResult<MultiKeyRetryResult<K, V>>
    where
        K: VeniceKeyBound,
        V: Send + 'static,
        RetryFut: Future<Output = VeniceResult<()>> + Send + 'static,
    {
        let total_key_count = all_keys.len();
        let mut settled = SettledKeys::new(stream, progress);
        let mut saw_rate_exceeded = false;
        let mut original_error: Option<VeniceError> = None;

        // Phase A: Collect results from original request until timer fires or channel closes.
        //
        // **Java**: The original request is fired via `streamingRequestExecutor.trigger()`
        // (lines 465-474) and the timer is scheduled via `timeoutProcessor.schedule(retryTask, threshold)`
        // (lines 434-454). The `getStreamingCallback` (lines 510-579) processes each key:
        // - `onRecordReceived`: removes key from `pendingKeysFuture`, completes its future (lines 520-543)
        // - `onCompletion`: handles errors, 429 detection, and final completion (lines 545-577)
        //
        // In Rust, we use `tokio::select!` to race `rx.recv()` against `sleep(threshold)`.
        let timer = sleep(threshold);
        tokio::pin!(timer);
        let mut timer_fired = false;
        // Whether the original's stream has closed, which means every one of its routes is done.
        let mut original_closed = false;

        loop {
            tokio::select! {
                item = rx.recv() => {
                    match item {
                        // **Java**: `onRecordReceived(key, value)` → `pendingKeysFuture.remove(key); removed.complete(value)`
                        // (lines 531-536). An answer of `None` means the store does not have the
                        // key.
                        Some(Ok((key, answer))) => { settled.settle(key, answer).await; }
                        // **Java**: `isExceptionCausedByTooManyRequests(throwable)` check in
                        // `onCompletion` (line 564), saves to `savedException` (line 563)
                        Some(Err(VeniceError::RateExceeded)) => { saw_rate_exceeded = true; }
                        // **Java**: `savedException.compareAndSet(null, exception)` — keeps first error
                        Some(Err(e)) => { original_error.get_or_insert(e); }
                        // **Java**: channel closed = `onCompletion` called (line 546)
                        None => {
                            original_closed = true;
                            break;
                        }
                    }
                }
                // **Java**: `timeoutProcessor.schedule(retryTask, longTailRetryThresholdInMicroSeconds)`
                // (lines 434-454) — the retryTask Runnable fires after the delay
                _ = &mut timer, if !timer_fired => {
                    timer_fired = true;
                    break;
                }
            }
        }

        // The original's stream can close early while keys are still unresolved, which is what a
        // fast route failure looks like: a failed route emits nothing for its keys. Java
        // schedules the retry for the threshold regardless of when the original finished, and
        // runs it whenever keys remain, so wait out the remaining threshold rather than giving up
        // on keys a second attempt could still answer.
        if !timer_fired && settled.len() < total_key_count && !saw_rate_exceeded {
            timer.as_mut().await;
            timer_fired = true;
        }

        // If original completed before threshold, no retry needed.
        // **Java**: if `pendingKeysFuture.isEmpty()` at retry time → "no incomplete keys. Ignoring."
        // (line 430)
        if !timer_fired {
            // Propagate 429 as error even on the pre-timer path.
            // **Java**: savedException captures the 429 and completeExceptionally propagates it
            // regardless of timer state (getStreamingCallback.onCompletion lines 552-577).
            if saw_rate_exceeded {
                if is_partial_success_allowed {
                    return Ok(MultiKeyRetryResult {
                        original_drained: true,
                        rate_exceeded: true,
                        ..MultiKeyRetryResult::settled_by(settled)
                    });
                }
                return Err(VeniceError::RateExceeded);
            }
            // Without a 429, the original only gets here with every key answered, since
            // otherwise the wait above runs out the threshold. An error it reported along the way,
            // such as a compute footer error after a route's last record, does not fail the
            // request. **Java**: `deliverRecord` completes `finalRequestCompletionFuture` once no
            // key is pending, so the route's later `onCompletion(exception)` finds it done.
            return Ok(MultiKeyRetryResult {
                original_drained: true,
                ..MultiKeyRetryResult::settled_by(settled)
            });
        }

        // The timer and an already-delivered response can become ready in the same poll, and the
        // select is unbiased, so a response sitting in the channel can lose the race and its key
        // be retried needlessly, adding load to servers that are already slow. Take everything
        // buffered before deciding what is still pending.
        loop {
            match rx.try_recv() {
                Ok(Ok((key, answer))) => {
                    settled.settle(key, answer).await;
                }
                Ok(Err(VeniceError::RateExceeded)) => {
                    saw_rate_exceeded = true;
                }
                Ok(Err(e)) => {
                    original_error.get_or_insert(e);
                }
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                    original_closed = true;
                    break;
                }
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
            }
        }

        // Phase B: Timer fired — compute pending keys.
        // **Java**: `Set<K> pendingKeys = Collections.unmodifiableSet(pendingKeysFuture.keySet())`
        // (line 409)
        let pending_keys: HashSet<K> = all_keys
            .into_iter()
            .filter(|k| !settled.contains(k))
            .collect();

        // **Java**: `if (!pendingKeysFuture.isEmpty()) { ... } else { LOGGER.debug("no incomplete keys") }`
        // (lines 399, 427-431)
        if pending_keys.is_empty() {
            debug!("All keys answered before retry threshold, no retry needed");
            return Ok(MultiKeyRetryResult::settled_by(settled));
        }

        // A 429 skips the retry once the original has finished with it. Java's retry task reads
        // the 429 from `savedException`, which the original's `onCompletion` saves only when all of
        // its routes are done (`RetriableAvroGenericStoreClient.java` lines 400-405,
        // `DispatchingAvroGenericStoreClient.java` lines 607-650). While another of the original's
        // routes is still running, the retry task does not know of the 429 yet, so the pending
        // keys, the rejected route's included, are retried below like any others, and the
        // original's other routes keep answering.
        //
        // `settle_multi_key_request` prefers the 429 over any other error, the signal store-level
        // shedding keys off, and keeps the answered keys of a request that allows partial success.
        if saw_rate_exceeded && original_closed {
            debug!("RateExceeded error 429 detected, skipping multi-key retry");
            return settle_multi_key_request(
                MultiKeyRetryResult {
                    original_drained: true,
                    ..MultiKeyRetryResult::settled_by(settled)
                },
                total_key_count,
                saw_rate_exceeded,
                original_error,
                is_partial_success_allowed,
            );
        }

        // Budget check.
        // **Java**: `if (throwable != null || multiKeyLongTailRetryManager == null || multiKeyLongTailRetryManager.isRetryAllowed(pendingKeysFuture.keySet().size()))`
        // (lines 407-408)
        // Java allows retry unconditionally when `throwable != null` (original had an error),
        // even if the retry budget is exhausted. This ensures error recovery is always attempted.
        // A route that fails in a request allowing partial success sends no error item, so the
        // original's stream closing with keys still pending stands for that error: Java's
        // dispatcher records the route failure, or the partitions with no route, in the request
        // context (`MultiKeyRequestContext.markCompleteExceptionally`), and the original's
        // `onCompletion` saves it as `savedException` (line 563) even when no exception reaches
        // the callback.
        let original_failed = original_error.is_some() || original_closed;
        let retry_allowed = original_failed
            || self
                .multi_key_long_tail_retry_manager
                .as_ref()
                .is_none_or(|mgr| mgr.is_retry_allowed_n(pending_keys.len() as i64));

        if !retry_allowed {
            debug!("Multi-key retry budget exhausted, waiting for original");
            Self::drain_receiver(
                &mut rx,
                &mut settled,
                &mut original_error,
                &mut saw_rate_exceeded,
            )
            .await;
            // The original alone settles the request, as both attempts do when a retry runs.
            return settle_multi_key_request(
                MultiKeyRetryResult {
                    original_drained: true,
                    ..MultiKeyRetryResult::settled_by(settled)
                },
                total_key_count,
                saw_rate_exceeded,
                original_error,
                is_partial_success_allowed,
            );
        }

        // Fire retry for pending keys only.
        // **Java**: `R retryRequestContext = requestContextConstructor.construct(pendingKeys.size())`
        // (line 411)
        // **Java**: `requestContext.retryContext.retryRequestContext = retryRequestContext`
        // (line 413)
        // **Java**: `streamingRequestExecutor.trigger(retryRequestContext, pendingKeys, retryCallback)`
        // (lines 416-425)
        debug!(
            "Long-tail threshold exceeded, retrying {} pending keys",
            pending_keys.len()
        );
        // The retry hands over each answer as it arrives, so a key it answers settles at once,
        // whatever its other routes are still doing. **Java**: the retry's callback completes
        // each record into `pendingKeysFuture` as it arrives (line 536).
        let (retry_answers, mut retry_answers_rx) = tokio::sync::mpsc::unbounded_channel();
        let retry_handle = tokio::spawn(retry_fn(pending_keys, retry_answers));
        let mut retry_guard = AbortOnDrop::new(retry_handle.abort_handle());
        tokio::pin!(retry_handle);
        // An original that finished before the retry was sent has nothing left to deliver.
        let mut original_drained = original_closed;
        let mut retry_answering = true;
        let mut retry_finished = false;
        // Whether the retry finished after the original, which decides the request's error.
        let mut retry_finished_last = false;
        let mut retry_resolved_keys: u64 = 0;
        let mut retry_error: Option<VeniceError> = None;

        while settled.len() < total_key_count && (!original_drained || !retry_finished) {
            tokio::select! {
                item = rx.recv(), if !original_drained => {
                    match item {
                        // First answer wins, across both attempts: Java resolves a key by removing
                        // it from `pendingKeysFuture`, so whichever attempt gets there first
                        // settles it and the other is dropped. Counting a key twice would let the
                        // completion check reach the total while another key is still outstanding.
                        Some(Ok((key, answer))) => {
                            settled.settle(key, answer).await;
                        }
                        Some(Err(VeniceError::RateExceeded)) => {
                            // Java cancels the retry only while it is still scheduled
                            // (`!scheduledRetryTask.isDone()`). Once dispatched, the 429 is saved
                            // but the final future is left pending so the retry can still answer.
                            // Keep draining: `onRecordReceived` completes keys regardless of the
                            // saved exception, so one route's 429 must not discard results the
                            // fan-out's healthy routes have already delivered.
                            saw_rate_exceeded = true;
                            original_error.get_or_insert(VeniceError::RateExceeded);
                        }
                        Some(Err(e)) => {
                            original_error.get_or_insert(e);
                        }
                        None => {
                            original_drained = true;
                        }
                    }
                }
                answer = retry_answers_rx.recv(), if retry_answering => {
                    match answer {
                        // A key the retry confirms absent is resolved just as much as one it
                        // returns a value for. Dropping it leaves the key pending, which a
                        // non-partial batch-get reports as a route that never completed.
                        Some((key, answer)) => {
                            if settled.settle(key, answer).await {
                                retry_resolved_keys += 1;
                            }
                        }
                        None => {
                            retry_answering = false;
                        }
                    }
                }
                retry_result = &mut retry_handle, if !retry_answering && !retry_finished => {
                    retry_finished = true;
                    match retry_result {
                        Ok(Ok(())) => {
                            retry_finished_last = original_drained;
                        }
                        Ok(Err(e)) => {
                            retry_finished_last = original_drained;
                            retry_error = Some(e);
                        }
                        Err(join_err) => {
                            warn!("Multi-key retry task panicked: {join_err}");
                        }
                    }
                }
            }
        }

        // The race marks at most one attempt as the discarded side, which then records no
        // transport time for what it still has out and reports no transcoding time (see
        // `AbandonSignal`). The read is recorded once either way, by the retry layer (see
        // `ReadRecorder`). An attempt that has finished is not marked. The retry is marked if it
        // is still running and either settled no key, so the caller used none of its answers, or
        // the original's stream has closed, so the loop ended because every key was settled and
        // the read did not wait on what the retry still has out. Otherwise, while the original's
        // stream is still open, the retry layer marks the original (see `retry_answered` in
        // `batch_get_with_retry`).
        let retry_abandoned = !retry_finished && (retry_resolved_keys == 0 || original_drained);
        if retry_abandoned {
            retry_abandon_signal.mark();
        }

        retry_guard.disarm();
        // Keys that remain end the request with the failure of the attempt that finished last: a
        // 429 if any of its routes got one, which outranks an aggregate error it reported
        // alongside (see `settle_multi_key_request`), otherwise its error. The other attempt's
        // error stands in only when the last one reported none, as a route that fails in a
        // request allowing partial success reports nothing. **Java**: each attempt's
        // `onCompletion` takes its first route failure, the first to complete keeps it in
        // `savedException`, and the second ends the request with its own
        // (`RetriableAvroGenericStoreClient.java` lines 553-574).
        let retry_rate_exceeded = matches!(retry_error, Some(VeniceError::RateExceeded));
        let (rate_exceeded, error) = if retry_finished_last {
            (retry_rate_exceeded, retry_error.or(original_error))
        } else {
            (saw_rate_exceeded, original_error.or(retry_error))
        };
        settle_multi_key_request(
            MultiKeyRetryResult {
                original_drained,
                retry_dispatched: true,
                retry_abandoned,
                retry_resolved_keys,
                ..MultiKeyRetryResult::settled_by(settled)
            },
            total_key_count,
            rate_exceeded,
            error,
            is_partial_success_allowed,
        )
    }

    /// Shared batch-get retry logic: records requests, fires original via streaming
    /// receiver, and calls [`retry_streaming_multi_key_request`].
    ///
    /// The caller is responsible for checking the threshold before calling this method
    /// (to avoid cloning keys when retry is not configured).
    ///
    /// **Java method**: `RetriableAvroGenericStoreClient.streamingBatchGet(BatchGetRequestContext, Set, StreamingCallback)`
    /// (`RetriableAvroGenericStoreClient.java` lines 303-324)
    async fn batch_get_with_retry<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        threshold: Duration,
        call_context: &CallContext,
        is_partial_success_allowed: bool,
        read: ValueRead<EntityResponse, T>,
        stream: Option<&ResultSender<K, T>>,
    ) -> VeniceResult<MultiKeyRetryResult<K, T>> {
        debug!(
            "Retriable batch-get: num_keys={}, threshold={:?}, retry_manager={}",
            keys.len(),
            threshold,
            self.multi_key_long_tail_retry_manager.is_some()
        );

        // The read is recorded once, here, above its attempts (see `ReadRecorder`), with the
        // progress its caller sees as each key settles.
        let recorder = ReadRecorder::start(
            self.client_metrics(),
            RequestType::MultiGetStreaming,
            keys.len(),
        );
        let progress = ReadProgress::new(
            self.client_metrics(),
            RequestType::MultiGetStreaming,
            keys.len(),
        );

        // **Java**: `multiKeyLongTailRetryManager.recordRequests(numKeysInRequest)`
        // (RetriableAvroGenericStoreClient.java lines 475-477)
        if let Some(ref mgr) = self.multi_key_long_tail_retry_manager {
            mgr.record_requests(keys.len() as i64);
        }

        // Create original context and fire original request.
        // **Java**: `new BatchGetRequestContext<>(keys.size(), true)` +
        // `streamingRequestExecutor.trigger(requestContext, keys, originalCallback)`
        // (`InternalAvroStoreClient.java` line 70, `RetriableAvroGenericStoreClient.java` line 465)
        let num_keys = keys.len();
        let mut original_ctx =
            BatchGetRequestContext::<K>::new(num_keys, is_partial_success_allowed);
        // Signal retry is configured — multi_key_streaming_request will create
        // the retry context only when this is set.
        // **Java**: `requestContext.retryContext = new RetryContext<>()` (line 377)
        let retry_metadata = original_ctx.inner_mut().init_retry_context();
        let original_abandon_signal = recorder.original_signal();
        let (rx, initial_task, retry_ctx) = {
            let (rx, task, ctx) = self
                .delegate
                .stream_batch_get_internal(
                    keys.clone(),
                    original_ctx,
                    RequestType::MultiGetStreaming,
                    call_context,
                    Some(&original_abandon_signal),
                    Arc::clone(&read),
                )
                .await?;
            // Retry context should be Some because we called init_retry_context.
            // Fall back to a fresh context (loses replica exclusion) if the
            // invariant is broken by a future refactor.
            let retry_ctx = ctx.unwrap_or_else(|| {
                BatchGetRequestContext::<K>::new(num_keys, is_partial_success_allowed)
            });
            (rx, task, retry_ctx)
        };
        // Cancels the original only if the task running this race is itself aborted: a caller that
        // stops waiting does not drop the race (see `run_to_completion`).
        let mut initial_guard = AbortOnDrop::new(initial_task.abort_handle());

        let delegate = Arc::clone(&self.delegate);
        let li = call_context.clone();
        let retry_metadata_for_metrics = Arc::clone(&retry_metadata);
        // Shared counter for the retry's key count. Relaxed ordering is sufficient because the
        // `.await` on `retry_streaming_multi_key_request` establishes a happens-before
        // relationship — the store inside the spawned closure completes before the load below.
        let retry_key_count = Arc::new(AtomicU64::new(0));
        let retry_key_count_clone = Arc::clone(&retry_key_count);
        let retry_abandon_signal = AbandonSignal::new();
        let retry_abandon_signal_inner = retry_abandon_signal.clone();

        let result = self
            .retry_streaming_multi_key_request(
                keys,
                threshold,
                rx,
                move |pending_keys, answers| {
                    let delegate = delegate;
                    let li = li;
                    let retry_metadata = retry_metadata;
                    let num_pending = pending_keys.len();
                    let retry_key_count = retry_key_count_clone;
                    async move {
                        // **Java**: `requestContext.retryContext.retryRequestContext = retryRequestContext`
                        retry_metadata.set_retry_request_triggered();
                        // **Java**: `retryRequestContext.numKeysInRequest`
                        retry_key_count.store(num_pending as u64, Ordering::Relaxed);
                        let (rx, task, _) = delegate
                            .stream_batch_get_internal(
                                pending_keys,
                                retry_ctx,
                                RequestType::MultiGetStreaming,
                                &li,
                                Some(&retry_abandon_signal_inner),
                                read,
                            )
                            .await?;
                        let _retry_orchestrator_guard = AbortOnDrop::new(task.abort_handle());
                        let outcome = forward_retry_answers(rx, answers).await;
                        AvroGenericStoreClient::surface_orchestrator_panic(
                            task.await,
                            "batch_get_with_retry retry",
                        )?;
                        outcome
                    }
                },
                &retry_abandon_signal,
                is_partial_success_allowed,
                stream,
                Some(&progress),
            )
            .await;

        // Decided before awaiting, so no borrow of the result is held across the await.
        let retry_answered = matches!(
            result.as_ref(),
            Ok(result)
                if result.retry_dispatched && !result.original_drained && !result.retry_abandoned
        );
        let initial_panic = if retry_answered {
            // The retry answered the caller. Detach the original instead of cancelling it:
            // it keeps its RequestTracker, so the routing timeout and the instance's
            // pending-request counter still see the slow route.
            original_abandon_signal.mark();
            initial_guard.disarm();
            Ok(())
        } else {
            AvroGenericStoreClient::surface_orchestrator_panic(
                initial_task.await,
                "batch_get_with_retry initial",
            )
        };

        // Record retry metrics.
        // **Java**: StatsAvroGenericStoreClient.recordRequestMetrics() lines 216-233
        let failed = multi_key_request_failed(&result, num_keys) || initial_panic.is_err();
        self.record_multi_key_retry_metrics(
            RequestType::MultiGetStreaming,
            retry_metadata_for_metrics.is_retry_request_triggered(),
            retry_key_count.load(Ordering::Relaxed),
            // Only the keys the retry actually resolved: a key the original had already answered
            // is not a retry success, matching Java's `pendingKeysFuture.remove(key) != null`
            // guard around `numKeysCompleted`.
            result.as_ref().map_or(0, |r| r.retry_resolved_keys),
            failed,
        );
        let outcome = multi_key_read_outcome(
            &result,
            failed,
            num_keys,
            is_partial_success_allowed,
            progress.found(),
            recorder.original().first_route_failure_status(),
        );
        recorder.record(outcome);

        initial_panic?;
        result
    }

    /// Batch-get multiple values by key, with long-tail retry for pending keys.
    ///
    /// Returns only found keys. Non-existing keys (server returned null) are discarded —
    /// callers cannot distinguish "key not found" from "key not returned due to partial
    /// failure". This matches Java's `batchGet` which returns `Map<K, V>` with the same
    /// information loss (`InternalAvroStoreClient.java` line 43). Callers who need the
    /// distinction should use [`stream_batch_get`](Self::stream_batch_get) which returns `VeniceResponseMap`
    /// with a separate `non_existing_keys` field.
    ///
    /// **Java method**: `RetriableAvroGenericStoreClient.streamingBatchGet(BatchGetRequestContext, Set, StreamingCallback)`
    /// (`RetriableAvroGenericStoreClient.java` lines 303-324)
    pub async fn batch_get<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, EntityResponse>> {
        self.batch_get_read(keys, ctx, raw_entity()).await
    }

    /// [`batch_get`](Self::batch_get), with each value read by `read` inside its route (see
    /// [`ValueRead`]). A value that does not read fails its route, so its keys are retried with
    /// the other pending keys when the threshold fires, as a record that fails to deserialize is
    /// in Java.
    pub(crate) async fn batch_get_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
        read: ValueRead<EntityResponse, T>,
    ) -> VeniceResult<HashMap<K, T>> {
        let call_context = &self.delegate.call_context(ctx);
        // **Java**: `getLongTailRetryThresholdForBatchGetInMicroSeconds(keys.size())`
        // (RetriableAvroGenericStoreClient.java lines 312-313)
        match self.get_batch_get_retry_threshold(keys.len()) {
            Some(threshold) => {
                let retry_client = self.clone();
                let call_context = call_context.clone();
                let result = run_to_completion(
                    async move {
                        retry_client
                            .batch_get_with_retry(keys, threshold, &call_context, false, read, None)
                            .await
                    },
                    "batch_get_with_retry",
                )
                .await?;
                Ok(result.answered)
            }
            None => self.delegate.batch_get_read(keys, call_context, read).await,
        }
    }

    /// Streaming batch-get with long-tail retry, returning a `VeniceResponseMap`.
    ///
    /// **Java method**: `RetriableAvroGenericStoreClient.streamingBatchGet(BatchGetRequestContext, Set, StreamingCallback)`
    /// (`RetriableAvroGenericStoreClient.java` lines 303-324)
    pub async fn stream_batch_get<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<VeniceResponseMap<K>> {
        let call_context = &self.delegate.call_context(ctx);
        let threshold = match self.get_batch_get_retry_threshold(keys.len()) {
            Some(t) => t,
            None => return self.delegate.stream_batch_get(keys, call_context).await,
        };
        let total_keys = keys.len();
        let retry_client = self.clone();
        let call_context = call_context.clone();
        let result = run_to_completion(
            async move {
                retry_client
                    .batch_get_with_retry(keys, threshold, &call_context, true, raw_entity(), None)
                    .await
            },
            "batch_get_with_retry",
        )
        .await?;
        // A 429 that left keys unanswered leaves them out of the map, as any failed route does in
        // a request that allows partial success.
        // **Java**: the final future's exception reaches the caller only when a request context
        // did not complete acceptably (lines 479-502), and one that allows partial success does.
        let non_existing_keys: Vec<K> = result.non_existing.into_iter().collect();
        let is_full = result.answered.len() + non_existing_keys.len() == total_keys;
        Ok(VeniceResponseMap {
            value_map: result.answered,
            non_existing_keys,
            is_full_response: is_full,
        })
    }

    /// Streaming batch-get with long-tail retry, returning a receiver for per-key results.
    ///
    /// When retry is configured, this method returns a channel immediately and runs
    /// `batch_get_with_retry` in the returned producer task. Each key arrives on the receiver as
    /// soon as either attempt answers it: the original's keys as its routes complete, and after
    /// the threshold the retry's as its routes complete. A key both attempts answer arrives once,
    /// with the first answer. The receiver closes once every key is settled, or once both attempts
    /// are done.
    ///
    /// **Java**: `retryStreamingMultiKeyRequest` hands each record to the caller's
    /// `onRecordReceived` the moment either attempt removes its key from `pendingKeysFuture`
    /// (`RetriableAvroGenericStoreClient.java` lines 392-393, 531-543).
    ///
    /// When retry is NOT configured, delegates directly to the underlying
    /// `stream_batch_get_with_receiver`, which streams each route's keys as the route completes.
    ///
    /// **Java method**: `RetriableAvroGenericStoreClient.streamingBatchGet(BatchGetRequestContext, Set, StreamingCallback)`
    /// (`RetriableAvroGenericStoreClient.java` lines 303-324)
    pub async fn stream_batch_get_with_receiver<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, EntityResponse>> {
        self.stream_batch_get_with_receiver_read(keys, ctx, raw_entity())
            .await
    }

    /// [`stream_batch_get_with_receiver`](Self::stream_batch_get_with_receiver), with each value
    /// read by `read` inside its route (see [`ValueRead`]).
    pub(crate) async fn stream_batch_get_with_receiver_read<
        K: VeniceKeyBound,
        T: Send + 'static,
    >(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
        read: ValueRead<EntityResponse, T>,
    ) -> VeniceResult<StreamingHandle<K, T>> {
        let call_context = &self.delegate.call_context(ctx);
        let threshold = match self.get_batch_get_retry_threshold(keys.len()) {
            Some(t) => t,
            None => {
                return self
                    .delegate
                    .stream_batch_get_with_receiver_read(keys, call_context, read)
                    .await;
            }
        };
        let chan_size = keys.len().max(1) + 1;
        let (tx, rx) = tokio::sync::mpsc::channel(chan_size);
        let retry_client = self.clone();
        let call_context = call_context.clone();
        let task = tokio::spawn(async move {
            let result = retry_client
                .batch_get_with_retry(keys, threshold, &call_context, true, read, Some(&tx))
                .await;
            send_multi_key_retry_result(&tx, result).await;
        });
        Ok(StreamingHandle::new(rx, task))
    }

    /// Compute operation with long-tail retry: the keys found, as raw Avro result bytes.
    ///
    /// The original request streams each route's results as the route completes, so when the
    /// threshold fires only the keys neither found nor reported missing are retried, as in Java,
    /// where `compute()` goes through the same `retryStreamingMultiKeyRequest` as batch get.
    /// Partial success is not allowed: a key that neither attempt settles fails the call.
    ///
    /// **Java method**: `RetriableAvroGenericStoreClient.compute(...)`
    /// (`RetriableAvroGenericStoreClient.java` lines 326-355)
    /// which delegates to `retryStreamingMultiKeyRequest` (lines 363-503)
    #[doc(hidden)]
    pub async fn compute<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, Vec<u8>>> {
        self.compute_read(
            keys,
            compute_request_bytes,
            value_schema_id,
            body_transcode_time_ns,
            ctx,
            raw_bytes(),
        )
        .await
    }

    /// [`compute`](Self::compute), with each result read by `read` inside its route (see
    /// [`ValueRead`]). A result that does not read fails its route, so its keys are retried when
    /// the threshold fires.
    pub(crate) async fn compute_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
        read: ValueRead<Vec<u8>, T>,
    ) -> VeniceResult<HashMap<K, T>> {
        let call_context = &self.delegate.call_context(ctx);
        // **Java**: `getLongTailRetryThresholdForComputeInMicroSeconds(keys.size())`
        // (RetriableAvroGenericStoreClient.java line 338)
        let threshold = match self.get_compute_retry_threshold(keys.len()) {
            Some(t) => t,
            None => {
                return self
                    .delegate
                    .compute_read(
                        keys,
                        compute_request_bytes,
                        value_schema_id,
                        body_transcode_time_ns,
                        call_context,
                        read,
                    )
                    .await;
            }
        };
        let retry_client = self.clone();
        let call_context = call_context.clone();
        let result = run_to_completion(
            async move {
                retry_client
                    .compute_with_retry(
                        keys,
                        threshold,
                        compute_request_bytes,
                        value_schema_id,
                        body_transcode_time_ns,
                        &call_context,
                        false,
                        read,
                        None,
                    )
                    .await
            },
            "compute_with_retry",
        )
        .await?;
        Ok(result.answered)
    }

    /// Streaming compute with long-tail retry: each key arrives on the receiver with its raw
    /// result bytes, or with `None` when the store does not have it. Partial success is allowed,
    /// so a key neither attempt settles is left out.
    ///
    /// As for [`stream_batch_get_with_receiver`](Self::stream_batch_get_with_receiver), the
    /// receiver is returned at once, the retry flow runs in its producer task, and each key
    /// arrives as soon as either attempt answers it. Without a retry threshold the request goes
    /// straight to the underlying streaming compute.
    #[doc(hidden)]
    pub async fn stream_compute_with_receiver<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, Vec<u8>>> {
        self.stream_compute_with_receiver_read(
            keys,
            compute_request_bytes,
            value_schema_id,
            body_transcode_time_ns,
            ctx,
            raw_bytes(),
        )
        .await
    }

    /// [`stream_compute_with_receiver`](Self::stream_compute_with_receiver), with each result
    /// read by `read` inside its route (see [`ValueRead`]).
    pub(crate) async fn stream_compute_with_receiver_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
        read: ValueRead<Vec<u8>, T>,
    ) -> VeniceResult<StreamingHandle<K, T>> {
        let call_context = &self.delegate.call_context(ctx);
        let threshold = match self.get_compute_retry_threshold(keys.len()) {
            Some(t) => t,
            None => {
                return self
                    .delegate
                    .stream_compute_with_receiver_read(
                        keys,
                        compute_request_bytes,
                        value_schema_id,
                        body_transcode_time_ns,
                        call_context,
                        read,
                    )
                    .await;
            }
        };
        let (tx, rx) = tokio::sync::mpsc::channel(keys.len().max(1) + 1);
        let retry_client = self.clone();
        let call_context = call_context.clone();
        let task = tokio::spawn(async move {
            let result = retry_client
                .compute_with_retry(
                    keys,
                    threshold,
                    compute_request_bytes,
                    value_schema_id,
                    body_transcode_time_ns,
                    &call_context,
                    true,
                    read,
                    Some(&tx),
                )
                .await;
            send_multi_key_retry_result(&tx, result).await;
        });
        Ok(StreamingHandle::new(rx, task))
    }

    /// Run a compute request with long-tail retry and return what it settled: the keys found,
    /// with their raw result bytes, and the keys the store does not have.
    ///
    /// The original request goes through `compute_internal`, which hands back its retry context
    /// as soon as it has routed, so the retry can exclude the replicas the original is waiting
    /// on while the original is still collecting results.
    #[allow(clippy::too_many_arguments)]
    async fn compute_with_retry<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        threshold: Duration,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        call_context: &CallContext,
        is_partial_success_allowed: bool,
        read: ValueRead<Vec<u8>, T>,
        stream: Option<&ResultSender<K, T>>,
    ) -> VeniceResult<MultiKeyRetryResult<K, T>> {
        let num_keys = keys.len();
        // The read is recorded once, here, above its attempts (see `ReadRecorder`), with the
        // progress its caller sees as each key settles.
        let recorder = ReadRecorder::start(
            self.client_metrics(),
            RequestType::ComputeStreaming,
            num_keys,
        );
        let progress = ReadProgress::new(
            self.client_metrics(),
            RequestType::ComputeStreaming,
            num_keys,
        );
        // **Java**: `multiKeyLongTailRetryManager.recordRequests(numKeysInRequest)`
        // (RetriableAvroGenericStoreClient.java lines 475-477)
        if let Some(ref mgr) = self.multi_key_long_tail_retry_manager {
            mgr.record_requests(keys.len() as i64);
        }

        // Clone compute_request_bytes for the original spawn; move the original
        // into the retry closure (1 clone total, not 2).
        let orig_compute = compute_request_bytes.clone();

        // **Java**: `streamingRequestExecutor.trigger(requestContext, keys, originalCallback)`
        // (RetriableAvroGenericStoreClient.java line 465)
        let mut original_ctx = crate::client::request_context::ComputeRequestContext::<K>::new(
            keys.len(),
            is_partial_success_allowed,
        );
        if body_transcode_time_ns > 0 {
            original_ctx
                .inner_mut()
                .base_mut()
                .add_transcode_time_ns(body_transcode_time_ns);
        }
        let compute_retry_metadata = original_ctx.inner_mut().init_retry_context();
        let orig_delegate = Arc::clone(&self.delegate);
        let orig_keys = keys.clone();
        let orig_li = call_context.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(keys.len().max(1) + 1);
        let (retry_ctx_tx, retry_ctx_rx) = tokio::sync::oneshot::channel();
        let (initial_task_tx, initial_task_rx) =
            tokio::sync::oneshot::channel::<Option<tokio::task::JoinHandle<()>>>();
        let original_abandon_signal = recorder.original_signal();
        let original_abandon_signal_inner = original_abandon_signal.clone();
        let orig_read = Arc::clone(&read);

        tokio::spawn(async move {
            match orig_delegate
                .compute_internal(
                    orig_keys,
                    original_ctx,
                    orig_compute,
                    value_schema_id,
                    &orig_li,
                    Some(&original_abandon_signal_inner),
                    orig_read,
                )
                .await
            {
                Ok((mut compute_rx, task, retry_ctx)) => {
                    // Send retry context immediately — before draining results.
                    // This allows the retry to start while the original is still
                    // collecting results.
                    let _ = retry_ctx_tx.send(retry_ctx);
                    let _ = initial_task_tx.send(Some(task));

                    while let Some(item) = compute_rx.recv().await {
                        let _ = tx.send(item).await;
                    }
                }
                Err(e) => {
                    let _ = retry_ctx_tx.send(None);
                    let _ = tx.send(Err(e)).await;
                    let _ = initial_task_tx.send(None);
                }
            }
        });

        // Build retry closure with replica exclusion.
        // **Java**: `requestContextConstructor.construct(pendingKeys.size())`
        // (RetriableAvroGenericStoreClient.java line 411)
        let retry_delegate = Arc::clone(&self.delegate);
        let retry_li = call_context.clone();
        let compute_retry_metadata_for_metrics = Arc::clone(&compute_retry_metadata);
        // Shared counters for metrics (Relaxed safe — .await establishes happens-before).
        let retry_key_count = Arc::new(AtomicU64::new(0));
        let retry_key_count_clone = Arc::clone(&retry_key_count);
        let retry_abandon_signal = AbandonSignal::new();
        let retry_abandon_signal_inner = retry_abandon_signal.clone();

        let result = self
            .retry_streaming_multi_key_request(
                keys,
                threshold,
                rx,
                move |pending_keys, answers| {
                    let delegate = retry_delegate;
                    let li = retry_li;
                    let compute_retry_metadata = compute_retry_metadata;
                    let num_pending = pending_keys.len();
                    let retry_key_count = retry_key_count_clone;
                    async move {
                        compute_retry_metadata.set_retry_request_triggered();
                        retry_key_count.store(num_pending as u64, Ordering::Relaxed);
                        // Use retry context from original for replica exclusion.
                        let retry_ctx = retry_ctx_rx.await.ok().flatten().unwrap_or_else(|| {
                            crate::client::request_context::ComputeRequestContext::<K>::new(
                                pending_keys.len(),
                                is_partial_success_allowed,
                            )
                        });
                        let (rx, task, _) = delegate
                            .compute_internal(
                                pending_keys,
                                retry_ctx,
                                compute_request_bytes,
                                value_schema_id,
                                &li,
                                Some(&retry_abandon_signal_inner),
                                read,
                            )
                            .await?;
                        let outcome = forward_retry_answers(rx, answers).await;
                        AvroGenericStoreClient::surface_orchestrator_panic(
                            task.await,
                            "compute_with_retry retry",
                        )?;
                        outcome
                    }
                },
                &retry_abandon_signal,
                is_partial_success_allowed,
                stream,
                Some(&progress),
            )
            .await;

        let initial_panic = if matches!(result.as_ref(), Ok(r) if r.retry_dispatched && !r.original_drained && !r.retry_abandoned)
        {
            // The retry answered the caller. Detach the original instead of waiting on it: it
            // keeps its RequestTracker, so the routing timeout and the instance's
            // pending-request counter still see the slow route.
            // **Java**: completes as soon as no keys are pending, without joining the original.
            original_abandon_signal.mark();
            Ok(())
        } else {
            match initial_task_rx.await {
                Ok(Some(handle)) => AvroGenericStoreClient::surface_orchestrator_panic(
                    handle.await,
                    "compute_with_retry initial",
                ),
                _ => Ok(()),
            }
        };

        // Record retry metrics.
        let failed = multi_key_request_failed(&result, num_keys) || initial_panic.is_err();
        self.record_multi_key_retry_metrics(
            RequestType::ComputeStreaming,
            compute_retry_metadata_for_metrics.is_retry_request_triggered(),
            retry_key_count.load(Ordering::Relaxed),
            // Only the keys the retry actually resolved: a key the original had already answered
            // is not a retry success, matching Java's `pendingKeysFuture.remove(key) != null`
            // guard around `numKeysCompleted`.
            result.as_ref().map_or(0, |r| r.retry_resolved_keys),
            failed,
        );
        let outcome = multi_key_read_outcome(
            &result,
            failed,
            num_keys,
            is_partial_success_allowed,
            progress.found(),
            recorder.original().first_route_failure_status(),
        );
        recorder.record(outcome);

        initial_panic?;
        result
    }

    /// Drain remaining items from a streaming receiver, settling each key it answers and keeping
    /// the first error.
    ///
    /// **Java equivalent**: each attempt's `getStreamingCallback` keeps settling keys as their
    /// records arrive (`onRecordReceived`), and its `onCompletion` saves the first error in
    /// `savedException` (`RetriableAvroGenericStoreClient.java` lines 520-543, 563).
    async fn drain_receiver<K, V>(
        rx: &mut tokio::sync::mpsc::Receiver<VeniceResult<(K, Option<V>)>>,
        settled: &mut SettledKeys<'_, K, V>,
        original_error: &mut Option<VeniceError>,
        saw_rate_exceeded: &mut bool,
    ) where
        K: VeniceKeyBound,
    {
        while let Some(item) = rx.recv().await {
            match item {
                Ok((key, answer)) => {
                    settled.settle(key, answer).await;
                }
                Err(VeniceError::RateExceeded) => {
                    *saw_rate_exceeded = true;
                }
                Err(e) => {
                    original_error.get_or_insert(e);
                }
            }
        }
    }

    /// Initialize the retry context on the request context with the given retry type.
    ///
    /// **Java equivalent**: `RetryRunnable.run()` which creates a new `RetryContext` and sets
    /// the appropriate trigger flag before executing the retry task.
    fn init_retry_context<K>(
        &self,
        request_context: &mut GetRequestContext<K>,
        retry_type: RetryType,
    ) {
        let retry_ctx = request_context.get_or_create_retry_context();
        match retry_type {
            RetryType::LongTailRetry => retry_ctx.set_long_tail_retry_request_triggered(true),
            RetryType::ErrorRetry => retry_ctx.set_error_retry_request_triggered(true),
        }
    }

    /// Stop the retry budgets' refill loops. Retries go on being allowed or refused by the
    /// budget as it stood.
    ///
    /// **Java**: `RetriableAvroGenericStoreClient.close()` shuts down the executor the retry
    /// managers refill on (`RetriableAvroGenericStoreClient.java:358-359`).
    pub fn close(&self) {
        for mgr in [
            &self.single_key_long_tail_retry_manager,
            &self.multi_key_long_tail_retry_manager,
        ]
        .into_iter()
        .flatten()
        {
            mgr.close();
        }
    }

    /// The token bucket of each retry budget, single-key first.
    #[cfg(test)]
    pub(crate) fn retry_token_buckets_for_test(
        &self,
    ) -> Vec<Option<Arc<crate::meta::token_bucket::TokenBucket>>> {
        [
            &self.single_key_long_tail_retry_manager,
            &self.multi_key_long_tail_retry_manager,
        ]
        .into_iter()
        .map(|mgr| mgr.as_ref().and_then(|mgr| mgr.retry_token_bucket()))
        .collect()
    }

    /// Get a reference to the underlying delegate client.
    pub fn delegate(&self) -> &AvroGenericStoreClient {
        &self.delegate
    }

    /// Convenience accessor for the delegate's client-level metrics.
    fn client_metrics(&self) -> &ClientMetrics {
        self.delegate.client_metrics()
    }

    /// Record retry metrics for a completed single-get request.
    ///
    /// **Java equivalent**: `StatsAvroGenericStoreClient.recordRequestMetrics()`
    /// lines 197-215 — checks `retryContext.longTailRetryRequestTriggered`,
    /// `errorRetryRequestTriggered`, and `retryWin`.
    fn record_single_get_retry_metrics<K>(&self, request_context: &GetRequestContext<K>) {
        let retry_ctx = match request_context.get_retry_context() {
            Some(ctx) => ctx,
            None => return,
        };
        let metrics = self.client_metrics();
        if retry_ctx.is_long_tail_retry_request_triggered() {
            metrics
                .record_retry_call_count(RequestType::SingleGet, RequestRetryType::LongTailRetry);
            metrics.record_retry_request_key_count(RequestType::SingleGet, 1);
        }
        if retry_ctx.is_error_retry_request_triggered() {
            metrics.record_retry_call_count(RequestType::SingleGet, RequestRetryType::ErrorRetry);
            metrics.record_retry_request_key_count(RequestType::SingleGet, 1);
        }
        if retry_ctx.is_retry_win() {
            metrics.record_retry_response_key_count(RequestType::SingleGet, 1);
            // **Java**: `clientStats.recordRetryRequestWin()` (line 211)
            metrics.record_retry_request_win(RequestType::SingleGet);
        }
    }

    /// Record retry metrics for a completed multi-key request.
    ///
    /// **Java equivalent**: `StatsAvroGenericStoreClient.recordRequestMetrics()`
    /// lines 216-233 — checks `retryContext.retryRequestContext != null`,
    /// records `numKeysInRequest` and `numKeysCompleted`.
    fn record_multi_key_retry_metrics(
        &self,
        request_type: RequestType,
        retry_triggered: bool,
        retry_key_count: u64,
        retry_success_key_count: u64,
        had_error: bool,
    ) {
        if !retry_triggered {
            return;
        }
        let metrics = self.client_metrics();
        // Multi-key retry is always long-tail (no error retry variant).
        // **Java**: `clientStats.recordLongTailRetryRequest()` (line 223)
        metrics.record_retry_call_count(request_type, RequestRetryType::LongTailRetry);
        // **Java**: `clientStats.recordRetryRequestKeyCount(retryRequestContext.numKeysInRequest)` (line 224)
        metrics.record_retry_request_key_count(request_type, retry_key_count);
        if !had_error {
            // **Java**: `clientStats.recordRetryRequestSuccessKeyCount(retryRequestContext.numKeysCompleted.get())` (line 227)
            metrics.record_retry_response_key_count(request_type, retry_success_key_count);
            // **Java**: `if (retryRequestContext.numKeysCompleted.get() > 0) { clientStats.recordRetryRequestWin(); }` (lines 228-229)
            if retry_success_key_count > 0 {
                metrics.record_retry_request_win(request_type);
            }
        }
    }
}

#[cfg(test)]
#[path = "retriable_client_tests.rs"]
mod tests;
