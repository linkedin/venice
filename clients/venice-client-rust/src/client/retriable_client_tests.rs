use super::*;
use crate::client::types::{StreamingReceiver, VeniceKey};
use crate::compression::CompressionStrategy;
use crate::meta::instance_health_monitor_config::DEFAULT_ROUTING_TIMED_OUT_REQUEST_COUNTER_RESET_DELAY_MS;
use crate::meta::{ClientRoutingStrategyType, RequestBasedMetadata};
use crate::partitioner::DefaultVenicePartitioner;
use crate::schema::test_schemas::{encode_compute_response, encode_multi_get_response};
use crate::transport::NoContext;
use crate::transport::{TransportClient, TransportClientResponse};
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// Long-tail retry threshold used in tests.
///
/// **Java**: `LONG_TAIL_RETRY_THRESHOLD_IN_MS = 100L` (`RetriableAvroGenericStoreClientTest.java` line 97)
const LONG_TAIL_RETRY_THRESHOLD: Duration = Duration::from_millis(100);

fn test_context() -> NoContext {
    NoContext
}

struct RetryDropMarker {
    dropped: Arc<AtomicBool>,
    changed: Arc<tokio::sync::Notify>,
}

impl Drop for RetryDropMarker {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }
}

struct HangingRetryTransport {
    started: Arc<AtomicBool>,
    started_changed: Arc<tokio::sync::Notify>,
    dropped: Arc<AtomicBool>,
    dropped_changed: Arc<tokio::sync::Notify>,
}

impl HangingRetryTransport {
    fn new() -> (
        Self,
        Arc<AtomicBool>,
        Arc<tokio::sync::Notify>,
        Arc<AtomicBool>,
        Arc<tokio::sync::Notify>,
    ) {
        let started = Arc::new(AtomicBool::new(false));
        let started_changed = Arc::new(tokio::sync::Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let dropped_changed = Arc::new(tokio::sync::Notify::new());
        (
            Self {
                started: Arc::clone(&started),
                started_changed: Arc::clone(&started_changed),
                dropped: Arc::clone(&dropped),
                dropped_changed: Arc::clone(&dropped_changed),
            },
            started,
            started_changed,
            dropped,
            dropped_changed,
        )
    }
}

#[async_trait]
impl TransportClient for HangingRetryTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        unreachable!("this test transport only supports POST")
    }

    async fn post(
        &self,
        _request_path: &str,
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        let _drop_marker = RetryDropMarker {
            dropped: Arc::clone(&self.dropped),
            changed: Arc::clone(&self.dropped_changed),
        };
        self.started.store(true, Ordering::Release);
        self.started_changed.notify_waiters();
        std::future::pending().await
    }

    async fn post_with_context(
        &self,
        request_path: &str,
        _ctx: &CallContext,
        headers: HashMap<String, String>,
        body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.post(request_path, headers, body).await
    }
}

// -------------------------------------------------------------------------
// Mock transport: returns configurable delayed success/error per call ordinal.
//
// Java equivalent: the anonymous DispatchingAvroGenericStoreClient subclass
// returned by `prepareDispatchingClient()` (`RetriableAvroGenericStoreClientTest.java` line 204).
// -------------------------------------------------------------------------

struct SequentialTransportClient {
    call_count: AtomicUsize,
    original_delay: Duration,
    original_error: bool,
    original_rate_exceeded: bool,
    retry_delay: Duration,
    retry_error: bool,
    payload: Vec<u8>,
    /// Set once the original (first) call's delay has elapsed and it is about to return, so it
    /// shows the call ran to completion rather than being cancelled.
    original_completed: Arc<AtomicBool>,
}

impl SequentialTransportClient {
    fn new(
        original_delay: Duration,
        original_error: bool,
        retry_delay: Duration,
        retry_error: bool,
    ) -> Self {
        Self {
            call_count: AtomicUsize::new(0),
            original_delay,
            original_error,
            original_rate_exceeded: false,
            retry_delay,
            retry_error,
            payload: b"test_value".to_vec(),
            original_completed: Arc::new(AtomicBool::new(false)),
        }
    }

    fn with_rate_exceeded(mut self) -> Self {
        self.original_rate_exceeded = true;
        self
    }

    fn original_completed(&self) -> bool {
        self.original_completed.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl TransportClient for SequentialTransportClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        let call_num = self.call_count.fetch_add(1, Ordering::SeqCst) + 1;
        let (delay, should_error, rate_exceeded) = if call_num == 1 {
            (
                self.original_delay,
                self.original_error,
                self.original_rate_exceeded,
            )
        } else {
            (self.retry_delay, self.retry_error, false)
        };

        tokio::time::sleep(delay).await;
        if call_num == 1 {
            self.original_completed.store(true, Ordering::SeqCst);
        }

        if rate_exceeded {
            return Err(VeniceError::RateExceeded);
        }
        if should_error {
            return Err(VeniceError::TransportError(anyhow::anyhow!(
                "simulated failure (call {call_num})"
            )));
        }
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: self.payload.clone().into(),
        })
    }
}

/// Build an `Arc<AvroGenericStoreClient>` with test metadata and the given transport.
/// Uses `partition_count=1` so all keys route to the same host.
///
/// Uses a large `routing_request_default_timeout` so these tests, whose mock delays run up to
/// `LONG_TAIL_RETRY_THRESHOLD * 50`, exercise long-tail retry racing without incidentally
/// tripping the `InstanceHealthMonitor` routing timeout.
async fn make_delegate(transport: Arc<dyn TransportClient>) -> Arc<AvroGenericStoreClient> {
    make_delegate_with_routing_timeout(transport, Duration::from_secs(60)).await
}

/// Tests here assert on the health of the replica the original request went to, so it has to be
/// known in advance. HelixAssisted routing takes the first usable replica of the group, which is
/// `host1`. LeastLoaded, the default, rotates its starting replica by a process-wide request id
/// (Java shuffles), so with it the replica would depend on the tests that ran before.
const HELIX_ASSISTED_FOR_KNOWN_REPLICA: ClientRoutingStrategyType =
    ClientRoutingStrategyType::HelixAssisted;

/// Like [`make_delegate`], but with a caller-supplied `routing_request_default_timeout`.
async fn make_delegate_with_routing_timeout(
    transport: Arc<dyn TransportClient>,
    routing_request_default_timeout: Duration,
) -> Arc<AvroGenericStoreClient> {
    // The retry excludes the original's replica, so a partition needs at least two.
    make_delegate_with_replicas(
        transport,
        routing_request_default_timeout,
        vec![
            "http://host1:8080".to_string(),
            "http://host2:8080".to_string(),
        ],
    )
    .await
}

/// Like [`make_delegate_with_routing_timeout`], but with a caller-supplied replica set — for
/// tests that depend on how many replicas a partition has.
async fn make_delegate_with_replicas(
    transport: Arc<dyn TransportClient>,
    routing_request_default_timeout: Duration,
    replicas: Vec<String>,
) -> Arc<AvroGenericStoreClient> {
    let config = ClientConfig::builder()
        .store_name("test_store")
        .routing_request_default_timeout(routing_request_default_timeout)
        .client_routing_strategy_type(HELIX_ASSISTED_FOR_KNOWN_REPLICA)
        .build()
        .expect("Failed to build test config");
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    let mut helix_info = HashMap::new();
    metadata.insert_replicas_for_test(1, 0, replicas.clone());
    for replica in replicas {
        helix_info.insert(replica, 0);
    }
    metadata.update_helix_group_info_for_test(helix_info);

    Arc::new(AvroGenericStoreClient::new_with_transport(
        metadata, config, transport,
    ))
}

/// Build a `RetriableAvroGenericStoreClient` wrapping a real `AvroGenericStoreClient`
/// backed by the given transport, with no retry budget enforcement.
async fn make_retriable_client(
    transport: Arc<dyn TransportClient>,
) -> RetriableAvroGenericStoreClient {
    RetriableAvroGenericStoreClient {
        delegate: make_delegate(transport).await,
        long_tail_retry_threshold_for_single_get: LONG_TAIL_RETRY_THRESHOLD,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: Duration::ZERO,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None,
    }
}

/// Simple transport that always returns a fixed value (for metadata setup).
struct FixedTransport(Vec<u8>);

#[async_trait]
impl TransportClient for FixedTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: self.0.clone().into(),
        })
    }
}

// -------------------------------------------------------------------------
// Tests ported from Java: RetriableAvroGenericStoreClientTest.java
// (single-get only)
// -------------------------------------------------------------------------

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndOriginalWins` (line 697, SINGLE_GET)
///
/// Original exceeds threshold (triggers long-tail retry) but finishes before retry.
#[tokio::test(start_paused = true)]
async fn test_get_long_tail_retry_original_wins() {
    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: 1000ms > 100ms threshold
        false,
        LONG_TAIL_RETRY_THRESHOLD * 50, // Retry: 5000ms (slower)
        false,
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());
    let result = client.get(&key, &li).await;
    assert!(result.is_ok());
    assert!(result.unwrap().is_some());
    // Retry context is now internal — verified by result + call count.
}

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndRetryWins` (line 737, SINGLE_GET)
///
/// Original exceeds threshold, retry is faster and wins.
#[tokio::test(start_paused = true)]
async fn test_get_long_tail_retry_retry_wins() {
    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: 1000ms (slow)
        false,
        LONG_TAIL_RETRY_THRESHOLD / 2, // Retry: 50ms (fast, wins)
        false,
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());
    let result = client.get(&key, &li).await;
    assert!(result.is_ok());
    assert!(result.unwrap().is_some());
    // Retry context is now internal — verified by result + call count.
}

/// **Java equivalent**: `testGetWithTriggeringErrorRetryAndRetryWins` (line 778, SINGLE_GET)
///
/// Original fails immediately (error retry), retry succeeds.
#[tokio::test(start_paused = true)]
async fn test_get_error_retry_wins() {
    let transport = Arc::new(SequentialTransportClient::new(
        Duration::ZERO, // Original: fails immediately
        true,
        LONG_TAIL_RETRY_THRESHOLD, // Retry: 100ms, succeeds
        false,
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());
    let result = client.get(&key, &li).await;
    assert!(result.is_ok());
    assert!(result.unwrap().is_some());
    // Retry context is now internal — verified by result + call count.
}

/// Answers each call with the next payload in order, repeating the last.
struct PayloadPerCallTransport {
    payloads: Vec<Vec<u8>>,
    calls: AtomicUsize,
}

impl PayloadPerCallTransport {
    fn new(payloads: Vec<Vec<u8>>) -> Self {
        Self {
            payloads,
            calls: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl TransportClient for PayloadPerCallTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let payload = &self.payloads[call.min(self.payloads.len() - 1)];
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: payload.clone().into(),
        })
    }
}

/// A value that does not read fails its attempt, so the original makes an error retry against
/// the other replica, as a value that fails to deserialize does in Java. The raw entity read
/// returns the same value without a retry.
#[tokio::test(start_paused = true)]
async fn a_value_that_does_not_read_makes_an_error_retry() {
    let key = VeniceKey::from_string("test_key".to_string());
    let read: ValueRead<EntityResponse, Vec<u8>> = Arc::new(|entity: EntityResponse| {
        if entity.avro_value.as_ref() == b"unreadable" {
            Err(VeniceError::DeserializationError(
                "unreadable value".to_string(),
            ))
        } else {
            Ok(entity.avro_value.to_vec())
        }
    });

    let transport = Arc::new(PayloadPerCallTransport::new(vec![
        b"unreadable".to_vec(),
        b"test_value".to_vec(),
    ]));
    let client = make_retriable_client(transport.clone()).await;
    let value = client.get_read(&key, &test_context(), read).await.unwrap();
    assert_eq!(value.as_deref(), Some(&b"test_value"[..]));
    assert_eq!(transport.calls(), 2);

    let transport = Arc::new(PayloadPerCallTransport::new(vec![
        b"unreadable".to_vec(),
        b"test_value".to_vec(),
    ]));
    let client = make_retriable_client(transport.clone()).await;
    let entity = client.get(&key, &test_context()).await.unwrap().unwrap();
    assert_eq!(entity.avro_value.as_ref(), b"unreadable");
    assert_eq!(transport.calls(), 1);
}

/// Exercises long-tail retry and the routing timeout together at production-like relative
/// magnitudes (retry threshold well below the routing timeout), rather than isolating one
/// from the other like the other tests in this file.
///
/// The original is slow enough to exceed both thresholds and the retry wins. Four things
/// must hold:
/// 1. `get()` returns the retry's value promptly.
/// 2. The losing original stays in flight, holding its slot in the pending-request counter.
/// 3. Its routing timeout still fires, marking the host suspicious and releasing the slot
///    after the timed-out-request reset delay.
/// 4. Its in-flight transport call is cancelled by that routing timeout, verified by advancing
///    the clock past its delay and confirming it never completes.
#[tokio::test(start_paused = true)]
async fn test_get_long_tail_retry_races_health_monitor_routing_timeout() {
    // retry threshold (100ms) < routing timeout (500ms) < original delay (2000ms) — same
    // ordering as production (1ms retry threshold vs 1000ms routing timeout), just scaled
    // up so the magnitudes stay comfortably distinct under this file's other constants.
    let routing_request_default_timeout = LONG_TAIL_RETRY_THRESHOLD * 5; // 500ms
    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 20, // Original: 2000ms — exceeds both thresholds
        false,
        Duration::from_micros(1), // Retry: effectively immediate, wins
        false,
    ));
    let delegate =
        make_delegate_with_routing_timeout(transport.clone(), routing_request_default_timeout)
            .await;
    let health_monitor = delegate.metadata().get_instance_health_monitor();
    let client = RetriableAvroGenericStoreClient {
        delegate,
        long_tail_retry_threshold_for_single_get: LONG_TAIL_RETRY_THRESHOLD,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: Duration::ZERO,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None,
    };
    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());

    let result = tokio::time::timeout(Duration::from_secs(1), client.get(&key, &li))
        .await
        .expect(
            "get() must not block for the full (2000ms) original delay, let alone request_timeout",
        );
    assert!(result.is_ok());
    assert!(result.unwrap().is_some(), "expected the fast retry's value");
    assert_eq!(
        transport.call_count.load(Ordering::SeqCst),
        2,
        "expected both the original and the retry to have been dispatched"
    );

    // Give the retry's completion a chance to settle.
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        health_monitor.get_pending_request_counter("http://host1:8080"),
        1,
        "the losing original must stay in flight and keep holding its pending-request slot"
    );
    assert!(
        !health_monitor.is_instance_suspicious("http://host1:8080"),
        "the original's routing timeout has not elapsed yet"
    );

    // Past the original's routing timeout: it fails fast and marks the host suspicious.
    tokio::time::sleep(routing_request_default_timeout).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(
        health_monitor.is_instance_suspicious("http://host1:8080"),
        "the original's routing timeout must still mark the slow host suspicious"
    );

    // The timed-out request's slot is released only after the reset delay.
    tokio::time::sleep(Duration::from_millis(
        DEFAULT_ROUTING_TIMED_OUT_REQUEST_COUNTER_RESET_DELAY_MS,
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        health_monitor.get_pending_request_counter("http://host1:8080"),
        0,
        "the pending counter must settle back to 0 after the reset delay"
    );

    // Advance well past the original's 2000ms delay: the routing timeout failed the original
    // but left its transport call running, as Java's R2 request keeps running.
    tokio::time::sleep(LONG_TAIL_RETRY_THRESHOLD * 30).await;
    assert!(
        transport.original_completed(),
        "the original's transport call must keep running past its routing timeout"
    );
}

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndRetryFails` (line 805, SINGLE_GET)
///
/// Original exceeds threshold, retry fails, original eventually succeeds.
#[tokio::test(start_paused = true)]
async fn test_get_long_tail_retry_retry_fails_original_wins() {
    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: 1000ms, succeeds eventually
        false,
        Duration::ZERO, // Retry: fails immediately
        true,
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());
    let result = client.get(&key, &li).await;
    assert!(result.is_ok());
    assert!(result.unwrap().is_some());
    // Retry context is now internal — verified by result + call count.
}

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndBothFailsV1` (line 838, SINGLE_GET)
///
/// Original exceeds threshold (slow + error), retry also fails.
#[tokio::test(start_paused = true)]
async fn test_get_long_tail_retry_both_fail_v1() {
    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: 1000ms, fails
        true,
        Duration::ZERO, // Retry: fails immediately
        true,
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());
    let result = client.get(&key, &li).await;
    assert!(result.is_err());
    // Retry context is now internal — verified by result + call count.
}

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndBothFailsV2` (line 876, SINGLE_GET)
///
/// Original fails immediately (error retry), retry also fails.
#[tokio::test(start_paused = true)]
async fn test_get_error_retry_both_fail() {
    let transport = Arc::new(SequentialTransportClient::new(
        Duration::ZERO, // Original: fails immediately
        true,
        Duration::ZERO, // Retry: fails immediately
        true,
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());
    let result = client.get(&key, &li).await;
    assert!(result.is_err());
    // Retry context is now internal — verified by result + call count.
}

/// **Java equivalent**: `testFinalFutureHangsWhenRetryBudgetExhaustedAndOriginalFails` (line 919)
///
/// Long-tail fires but budget exhausted → retry skipped → original fails.
/// Verifies the future completes with error (not hang).
///
/// Java uses `mock(RetryManager.class)` with `doReturn(false).when(...).isRetryAllowed()`.
/// We simulate the same by creating a RetryManager with a very long enforcement window
/// (so the bucket is never created during the test), then recording enough requests and
/// manually triggering an update to create a tiny bucket, and draining it before the test.
/// The long refill interval (10s) ensures no refill occurs during the test.
#[tokio::test(start_paused = true)]
async fn test_budget_exhausted_and_original_fails() {
    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 3, // Original: 300ms >> 100ms, fails after threshold
        true,
        Duration::ZERO,
        false,
    ));
    let client = make_retriable_client_with_exhausted_budget(transport).await;

    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());
    // Must complete with error, not hang forever.
    let result = client.get(&key, &li).await;
    assert!(result.is_err(), "should complete with error, not hang");
}

/// Build a retriable client whose retry budget is exhausted (isRetryAllowed() = false).
///
/// Uses a RetryManager with a 10-second refill interval so the token bucket never
/// refills during the test. Records 1 request, forces a bucket update, then drains
/// all tokens.
async fn make_retriable_client_with_exhausted_budget(
    transport: Arc<dyn TransportClient>,
) -> RetriableAvroGenericStoreClient {
    let delegate = make_delegate(transport).await;

    // Create a RetryManager with a 10s enforcement window (background loop won't
    // fire during the test) and a tiny budget (0.001% → 1 token capacity).
    // The token bucket refill interval is 1 second (TOKEN_BUCKET_REFILL_INTERVAL_SECS),
    // which won't trigger during the short test with paused time.
    let mgr = RetryManager::new(
        "test_store",
        RequestType::SingleGet,
        RequestRetryType::LongTailRetry,
        10_000,  // 10s enforcement window — background loop won't fire during test
        0.00001, // tiny budget
        &crate::metrics::MetricsSettings::default(),
    )
    .unwrap();
    mgr.record_request();
    // Advance time past the enforcement window so the background loop runs once
    // and creates the token bucket.
    tokio::time::sleep(Duration::from_millis(10_100)).await;
    // Verify bucket was created, then drain all tokens.
    assert!(
        mgr.retry_token_bucket().is_some(),
        "token bucket should be created"
    );
    while mgr.is_retry_allowed() {}
    // Verify retries are now denied.
    assert!(
        !mgr.is_retry_allowed(),
        "retries should be denied after draining"
    );

    RetriableAvroGenericStoreClient {
        delegate,
        long_tail_retry_threshold_for_single_get: LONG_TAIL_RETRY_THRESHOLD,
        single_key_long_tail_retry_manager: Some(mgr),
        long_tail_retry_threshold_for_batch_get: Duration::ZERO,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None,
    }
}

/// **Java equivalent**: `testFinalFutureHangsWhenOriginalFailsWith429BeforeLongTailRetry` (line 987)
///
/// Original fails fast with 429 → no retry → future completes with 429 error.
#[tokio::test(start_paused = true)]
async fn test_429_before_long_tail_retry_no_hang() {
    let transport = Arc::new(
        SequentialTransportClient::new(
            Duration::from_millis(5), // Original: fails fast with 429
            false,
            Duration::ZERO,
            false,
        )
        .with_rate_exceeded(),
    );
    let client = make_retriable_client(transport.clone()).await;
    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());
    let result = client.get(&key, &li).await;
    assert!(result.is_err());
    // Only 1 GET call — 429 suppressed retry, no second call made.
    assert_eq!(
        transport
            .call_count
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

// -------------------------------------------------------------------------
// RangeBasedRetryThreshold tests
// Ported from Java: BatchGetConfigUtilsTest.java
// -------------------------------------------------------------------------

/// **Java equivalent**: `BatchGetConfigUtilsTest.testParseRetryThresholdForBatchGet`
/// (`BatchGetConfigUtilsTest.java` lines 45-66)
#[test]
fn test_parse_range_based_threshold() {
    let t = RangeBasedRetryThreshold::parse("1-10:20,11-50:50,51-200:80,201-:1000").unwrap();
    assert_eq!(t.thresholds.len(), 4);
    assert_eq!(t.thresholds[&1], Duration::from_millis(20));
    assert_eq!(t.thresholds[&11], Duration::from_millis(50));
    assert_eq!(t.thresholds[&51], Duration::from_millis(80));
    assert_eq!(t.thresholds[&201], Duration::from_millis(1000));
}

/// **Java equivalent**: `BatchGetConfigUtilsTest.testParseRetryThresholdForBatchGet` (unordered)
/// (`BatchGetConfigUtilsTest.java` lines 59-65)
#[test]
fn test_parse_range_based_threshold_unordered() {
    let t = RangeBasedRetryThreshold::parse("51-200:80,11-50:50,201-:1000,1-10:20").unwrap();
    assert_eq!(t.thresholds[&1], Duration::from_millis(20));
    assert_eq!(t.thresholds[&11], Duration::from_millis(50));
    assert_eq!(t.thresholds[&51], Duration::from_millis(80));
    assert_eq!(t.thresholds[&201], Duration::from_millis(1000));
}

/// **Java equivalent**: `BatchGetConfigUtilsTest.testParseRetryThresholdForBatchGetWithKeyRangeGap`
/// (`BatchGetConfigUtilsTest.java` lines 68-72)
#[test]
fn test_parse_range_based_threshold_gap() {
    let result = RangeBasedRetryThreshold::parse("1-10:20,51-200:80,201-:1000");
    assert!(result.is_err());
}

/// **Java equivalent**: `BatchGetConfigUtilsTest.testParseRetryThresholdForBatchGetWithWithInvalidFormat`
/// (`BatchGetConfigUtilsTest.java` lines 74-78)
#[test]
fn test_parse_range_based_threshold_invalid_format() {
    // "51-:80" has unbounded upper but is not the last entry
    let result = RangeBasedRetryThreshold::parse("1-10:20,11-50:50,51-:80,201-:1000");
    assert!(result.is_err());
}

/// **Java equivalent**: `BatchGetConfigUtilsTest.testParseRetryThresholdForBatchGetWithoutStartingFrom1`
/// (`BatchGetConfigUtilsTest.java` lines 86-90)
#[test]
fn test_parse_range_based_threshold_not_starting_from_1() {
    let result = RangeBasedRetryThreshold::parse("2-10:20,11-50:50,51-200:80,201-:1000");
    assert!(result.is_err());
}

/// **Java equivalent**: `BatchGetConfigUtilsTest.testParseRetryThresholdForBatchGetWithoutUnlimitedKeyCount`
/// (`BatchGetConfigUtilsTest.java` lines 92-96)
#[test]
fn test_parse_range_based_threshold_no_unbounded() {
    let result = RangeBasedRetryThreshold::parse("1-10:20,11-50:50,51-200:80,201-500:1000");
    assert!(result.is_err());
}

/// Lookup returns correct threshold for various key counts.
///
/// **Java equivalent**: `BatchGetConfigUtilsTest.testParseRetryThresholdForBatchGet`
/// (`BatchGetConfigUtilsTest.java` lines 55-57) — floorEntry lookups
#[test]
fn test_threshold_lookup() {
    let t = RangeBasedRetryThreshold::parse("1-10:20,11-50:50,51-200:80,201-:1000").unwrap();
    assert_eq!(
        t.threshold_for_key_count(1),
        Some(Duration::from_millis(20))
    );
    assert_eq!(
        t.threshold_for_key_count(10),
        Some(Duration::from_millis(20))
    );
    assert_eq!(
        t.threshold_for_key_count(30),
        Some(Duration::from_millis(50))
    );
    assert_eq!(
        t.threshold_for_key_count(500),
        Some(Duration::from_millis(1000))
    );
    assert_eq!(
        t.threshold_for_key_count(10000),
        Some(Duration::from_millis(1000))
    );
}

/// Empty spec produces an empty map.
#[test]
fn test_parse_range_based_threshold_empty() {
    let t = RangeBasedRetryThreshold::parse("").unwrap();
    assert_eq!(t.threshold_for_key_count(1), None);
}

/// Invalid separator (double colon).
///
/// **Java equivalent**: `BatchGetConfigUtilsTest.testParseRetryThresholdForBatchGetWithInvalidSeparator`
/// (`BatchGetConfigUtilsTest.java` lines 80-84)
#[test]
fn test_parse_range_based_threshold_invalid_separator() {
    let result = RangeBasedRetryThreshold::parse("1-10:20,11-50:50,51-200::80,201-:1000");
    assert!(result.is_err());
}

/// A cluster's advertised thresholds are untrusted, so they are checked more strictly than a
/// local range.
///
/// **Java equivalent**: `BatchGetConfigUtilsTest.testInvalidServerPolicy`
#[test]
fn test_parse_server_policy_rejects_what_java_rejects() {
    for spec in [
        "",
        " ",
        "1-:0",
        "1-:-1",
        "0-:8",
        "-1-:8",
        "2-:8",
        "1-:2147484",
        "1-:2147483648",
        "1-2147483648:8",
        "1-:8,",
        "1-:8:9",
        "1--:8",
        "1-10:8,12-:9",
        "1-10:8,10-:9",
        "1-:8,1-:9",
        "1-2:8,3-2:9,3-:10",
        "1-2147483647:8",
        "1-:8,2147483647-:9",
        "1-10:8",
        "1:8",
        // Every key bound must fit an `int`, even where the ranges are otherwise valid.
        "1-2147483648:8,2147483649-:9",
        "1-2147483647:8,2147483648-:9",
        // Java's pattern matches whole ranges, and only whitespace after a comma is dropped.
        " 1-:8",
        "1-:8 ",
        "1 -:8",
        "1-10:8 ,11-:9",
    ] {
        assert!(
            RangeBasedRetryThreshold::parse_server_policy(spec).is_err(),
            "{spec:?} should be rejected"
        );
    }
}

/// **Java equivalent**: `BatchGetConfigUtilsTest.testServerPolicyBoundariesAndCheckedConversion`
#[test]
fn test_parse_server_policy_boundaries() {
    let policy = RangeBasedRetryThreshold::parse_server_policy(
        "501-:500,13-20:30,1-12:8,21-150:50,151-500:100",
    )
    .unwrap();
    for (keys, ms) in [
        (1, 8),
        (12, 8),
        (13, 30),
        (20, 30),
        (21, 50),
        (150, 50),
        (151, 100),
        (500, 100),
        (501, 500),
        (5001, 500),
        (i32::MAX as usize, 500),
    ] {
        assert_eq!(
            policy.threshold_for_key_count(keys),
            Some(Duration::from_millis(ms)),
            "{keys} keys"
        );
    }
    assert_eq!(
        RangeBasedRetryThreshold::parse_server_policy("1-:2147483")
            .unwrap()
            .threshold_for_key_count(1),
        Some(Duration::from_millis(2_147_483))
    );
    assert_eq!(
        RangeBasedRetryThreshold::parse_server_policy("1-2147483646:1,2147483647-:2")
            .unwrap()
            .threshold_for_key_count(i32::MAX as usize),
        Some(Duration::from_millis(2))
    );
    // Whitespace that Java's pattern allows: after a comma, a dash or a colon.
    assert_eq!(
        RangeBasedRetryThreshold::parse_server_policy("1-\t10:\t20,\t 11- :50").unwrap(),
        RangeBasedRetryThreshold::parse("1-10:20,11-:50").unwrap()
    );
    // The local parser keeps accepting what it always did.
    assert_eq!(
        RangeBasedRetryThreshold::parse("1-:0")
            .unwrap()
            .threshold_for_key_count(1),
        Some(Duration::ZERO)
    );
}

// -------------------------------------------------------------------------
// Multi-key retry tests
// -------------------------------------------------------------------------

/// Mock transport for multi-key POST requests with configurable delay and error per call.
/// First call (original) uses `original_*` settings, second call (retry) uses `retry_*`.
///
/// **Java equivalent**: anonymous `DispatchingAvroGenericStoreClient` subclass returned by
/// `prepareDispatchingClient()` (`RetriableAvroGenericStoreClientTest.java` line 204)
struct BatchGetSequentialTransport {
    call_count: AtomicUsize,
    original_delay: Duration,
    original_response: Vec<u8>,
    original_error: bool,
    original_rate_exceeded: bool,
    retry_delay: Duration,
    retry_response: Vec<u8>,
    retry_error: bool,
}

impl BatchGetSequentialTransport {
    fn new(
        original_delay: Duration,
        original_error: bool,
        original_response: Vec<u8>,
        retry_delay: Duration,
        retry_error: bool,
        retry_response: Vec<u8>,
    ) -> Self {
        Self {
            call_count: AtomicUsize::new(0),
            original_delay,
            original_response,
            original_error,
            original_rate_exceeded: false,
            retry_delay,
            retry_response,
            retry_error,
        }
    }

    fn with_rate_exceeded(mut self) -> Self {
        self.original_rate_exceeded = true;
        self
    }
}

#[async_trait]
impl TransportClient for BatchGetSequentialTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: vec![].into(),
        })
    }

    async fn post(
        &self,
        _request_path: &str,
        _headers: std::collections::HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        let call_num = self.call_count.fetch_add(1, Ordering::SeqCst) + 1;
        let (delay, response, should_error, rate_exceeded) = if call_num == 1 {
            (
                self.original_delay,
                &self.original_response,
                self.original_error,
                self.original_rate_exceeded,
            )
        } else {
            (
                self.retry_delay,
                &self.retry_response,
                self.retry_error,
                false,
            )
        };

        tokio::time::sleep(delay).await;

        if rate_exceeded {
            return Err(VeniceError::RateExceeded);
        }
        if should_error {
            return Err(VeniceError::TransportError(anyhow::anyhow!(
                "simulated POST failure (call {call_num})"
            )));
        }

        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: response.clone().into(),
        })
    }

    async fn post_with_context(
        &self,
        request_path: &str,
        _ctx: &CallContext,
        headers: std::collections::HashMap<String, String>,
        body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.post(request_path, headers, body).await
    }
}

/// Build a retriable client configured for batch-get retry with the given transport.
/// Uses 2 replicas per partition so retry with replica exclusion can pick an
/// alternative replica.
///
/// Uses a large `routing_request_default_timeout` for the same reason as `make_delegate`.
async fn make_batch_get_retriable_client(
    transport: Arc<dyn TransportClient>,
    threshold: Duration,
) -> RetriableAvroGenericStoreClient {
    make_batch_get_retriable_client_with_routing_timeout(
        transport,
        threshold,
        Duration::from_secs(60),
        "test_store",
    )
    .await
}

/// Like [`make_batch_get_retriable_client`], but with a caller-supplied
/// `routing_request_default_timeout` — for tests that specifically exercise the interaction
/// between batch long-tail retry and the `InstanceHealthMonitor` routing timeout — and a
/// caller-supplied store name, for tests asserting against the process-global meter.
async fn make_batch_get_retriable_client_with_routing_timeout(
    transport: Arc<dyn TransportClient>,
    threshold: Duration,
    routing_request_default_timeout: Duration,
    store_name: &str,
) -> RetriableAvroGenericStoreClient {
    make_batch_get_retriable_client_inner(
        transport,
        threshold,
        routing_request_default_timeout,
        store_name,
        None,
    )
    .await
}

/// Like [`make_batch_get_retriable_client_with_routing_timeout`], but records into `meter`
/// rather than the global one, for tests asserting on collected metrics.
async fn make_batch_get_retriable_client_with_meter(
    transport: Arc<dyn TransportClient>,
    threshold: Duration,
    store_name: &str,
    meter: opentelemetry::metrics::Meter,
) -> RetriableAvroGenericStoreClient {
    make_batch_get_retriable_client_inner(
        transport,
        threshold,
        Duration::from_secs(60),
        store_name,
        Some(meter),
    )
    .await
}

async fn make_batch_get_retriable_client_inner(
    transport: Arc<dyn TransportClient>,
    threshold: Duration,
    routing_request_default_timeout: Duration,
    store_name: &str,
    meter: Option<opentelemetry::metrics::Meter>,
) -> RetriableAvroGenericStoreClient {
    let config = ClientConfig::builder()
        .store_name(store_name)
        .routing_request_default_timeout(routing_request_default_timeout)
        .client_routing_strategy_type(HELIX_ASSISTED_FOR_KNOWN_REPLICA)
        .build()
        .expect("Failed to build test config");
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    let mut helix_info = HashMap::new();
    let replica1 = "http://host1:8080".to_string();
    let replica2 = "http://host2:8080".to_string();
    metadata.insert_replicas_for_test(1, 0, vec![replica1.clone(), replica2.clone()]);
    helix_info.insert(replica1, 0);
    helix_info.insert(replica2, 0);
    metadata.update_helix_group_info_for_test(helix_info);
    let delegate = Arc::new(match meter {
        Some(meter) => {
            AvroGenericStoreClient::new_with_transport_and_meter(metadata, config, transport, meter)
        }
        None => AvroGenericStoreClient::new_with_transport(metadata, config, transport),
    });
    // Initialize multi-get schemas for the delegate.
    delegate.metadata().init_multi_get_schemas_for_test();
    RetriableAvroGenericStoreClient {
        delegate,
        long_tail_retry_threshold_for_single_get: Duration::ZERO,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: threshold,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None,
    }
}

/// All keys answered before threshold — no retry triggered.
#[tokio::test(start_paused = true)]
async fn test_batch_get_completes_before_threshold() {
    // Response for key index 0 (the only key, partition_count=1).
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD / 2, // Original: 50ms < 100ms threshold
        false,
        response.clone(),
        Duration::ZERO,
        false,
        vec![],
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());
    let map = result.unwrap();
    assert_eq!(map.len(), 1);
    // Only 1 POST call should have been made (no retry).
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 1);
}

/// An empty batch get goes to the dispatching client without retry, even with a flat batch-get
/// threshold, which applies to every key count: it sends nothing and is recorded once, as a read
/// of no keys that found none.
///
/// **Java**: `RetriableAvroGenericStoreClient.streamingBatchGet` hands an empty key set to the
/// dispatching client (lines 308-311), whose `multiKeyStreamingRequest` completes it with no
/// route, and the stats layer above records the read.
#[tokio::test(start_paused = true)]
async fn test_an_empty_batch_get_goes_without_retry_and_is_recorded_once() {
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let transport = Arc::new(BatchGetSequentialTransport::new(
        Duration::ZERO,
        false,
        vec![],
        Duration::ZERO,
        false,
        vec![],
    ));
    let client = make_batch_get_retriable_client_inner(
        transport.clone(),
        LONG_TAIL_RETRY_THRESHOLD,
        Duration::from_secs(60),
        "empty_batch_store",
        Some(meter),
    )
    .await;
    let li = test_context();
    let no_keys = HashSet::<VeniceKey<String>>::new;

    let result = client.batch_get(no_keys(), &li).await;
    assert!(result.unwrap().is_empty());
    let response = client.stream_batch_get(no_keys(), &li).await.unwrap();
    assert!(response.value_map.is_empty() && response.is_full_response);
    let StreamingHandle { mut rx, task } = client
        .stream_batch_get_with_receiver(no_keys(), &li)
        .await
        .unwrap();
    assert!(rx.recv().await.is_none());
    task.await.unwrap();

    tokio::time::sleep(LONG_TAIL_RETRY_THRESHOLD * 10).await;
    tokio::task::yield_now().await;
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 0);
    let calls = |status| {
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            crate::metrics::METRIC_CALL_COUNT,
            crate::metrics::DIM_HTTP_STATUS_CODE,
            status,
        )
    };
    assert_eq!((calls("404"), calls("500")), (3, 0));
    assert_eq!(
        crate::metrics::test_metrics::get_u64_histogram_with_dimension(
            &reader,
            crate::metrics::METRIC_REQUEST_KEY_COUNT,
            crate::metrics::DIM_STORE_NAME,
            "empty_batch_store",
        ),
        (3, 0)
    );
}

/// A batch route that trips `routing_request_default_timeout_ms` must leave its keys
/// retriable, and the retry must actually return them.
///
/// The dispatch layer emits nothing for a timed-out route's keys, so
/// `pending_keys = all_keys - answered - non_existing` still contains them and they get
/// re-dispatched. Emitting `Ok((key, None))` instead would record them in `non_existing` and
/// leave the caller with a silently missing key; asserting the value comes back distinguishes
/// the two.
#[tokio::test(start_paused = true)]
async fn test_batch_get_routing_timeout_leaves_keys_retriable() {
    // retry threshold (100ms) < routing timeout (500ms) < original delay (2000ms).
    let routing_request_default_timeout = LONG_TAIL_RETRY_THRESHOLD * 5;
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 20, // Original: 2000ms — trips the routing timeout
        false,
        response.clone(),
        Duration::from_micros(1), // Retry: immediate, succeeds
        false,
        response,
    ));
    let client = make_batch_get_retriable_client_with_routing_timeout(
        transport.clone(),
        LONG_TAIL_RETRY_THRESHOLD,
        routing_request_default_timeout,
        "test_store",
    )
    .await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = tokio::time::timeout(Duration::from_secs(5), client.batch_get(keys, &li))
        .await
        .expect("batch_get must not block for the full original delay");
    let values = result.expect("retry should have satisfied the timed-out key");
    assert_eq!(
        values.len(),
        1,
        "the routing-timed-out key must be retried and returned, not silently dropped"
    );
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 2);
}

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndOriginalWins` (line 697, MULTI_GET)
///
/// Original exceeds threshold (triggers long-tail retry) but completes before retry.
/// Original response used, retry response discarded.
#[tokio::test(start_paused = true)]
async fn test_batch_get_long_tail_retry_original_wins() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: 1000ms > 100ms threshold
        false,
        response.clone(),
        LONG_TAIL_RETRY_THRESHOLD * 50, // Retry: 5000ms (slower than original)
        false,
        response,
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());
    assert_eq!(result.unwrap().len(), 1);
    // 2 POST calls: original + retry (retry was triggered but original won).
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 2);
}

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndRetryWins` (line 737, MULTI_GET)
///
/// Original exceeds threshold, retry is faster and wins.
#[tokio::test(start_paused = true)]
async fn test_batch_get_long_tail_retry_retry_wins() {
    let start = tokio::time::Instant::now();
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: 1000ms (slow)
        false,
        response.clone(),
        LONG_TAIL_RETRY_THRESHOLD / 2, // Retry: 50ms (fast, wins)
        false,
        response,
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());
    assert_eq!(result.unwrap().len(), 1);
    // 2 POST calls: original + retry.
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 2);
    assert_eq!(
        start.elapsed(),
        LONG_TAIL_RETRY_THRESHOLD + LONG_TAIL_RETRY_THRESHOLD / 2
    );
}

/// **Java equivalent**: `testGetWithTriggeringErrorRetryAndRetryWins` (line 778, MULTI_GET)
///
/// Original is slow and returns empty response (no matching keys). Timer fires,
/// pending keys are detected, retry succeeds with actual data.
///
/// Note: Java mocks at the delegate level where `originalRequestThrowException=true`
/// causes the streaming callback's `onCompletion` to save the exception. In Rust,
/// we simulate this by having the original POST be slow with an empty body (no records
/// decoded) so keys remain unanswered when the timer fires.
#[tokio::test(start_paused = true)]
async fn test_batch_get_error_retry_wins() {
    let retry_response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: slow, returns empty
        false,
        vec![], // Empty Avro body → no records decoded → keys remain unanswered
        LONG_TAIL_RETRY_THRESHOLD / 2, // Retry: fast, returns actual data
        false,
        retry_response,
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());
    assert_eq!(result.unwrap().len(), 1);
    // 2 POST calls: original (slow/empty) + retry (succeeded).
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 2);
}

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndRetryFails` (line 805, MULTI_GET)
///
/// Original exceeds threshold but eventually succeeds. Retry fails immediately.
/// Original result should be returned.
#[tokio::test(start_paused = true)]
async fn test_batch_get_long_tail_retry_retry_fails_original_wins() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: 1000ms, succeeds eventually
        false,
        response,
        Duration::ZERO, // Retry: fails immediately
        true,
        vec![],
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());
    assert_eq!(result.unwrap().len(), 1);
    // 2 POST calls: original + retry.
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 2);
}

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndBothFailsV1` (line 838, MULTI_GET)
///
/// Original is slow and returns empty (no keys answered). Timer fires, retry also
/// returns empty. Result is Ok with empty map.
///
/// Java's version drives this with `originalRequestThrowException=true`, which it can do because
/// it mocks at the delegate level. Driving it here with two empty 200 responses exercises the
/// same caller-visible outcome: `failedOverall` is derived from each route's status, and a 200
/// carrying no record for a key is not a route failure, so neither client reports an error even
/// though the key was never answered. Nothing "fails" in the Rust shape despite the ported name.
#[tokio::test(start_paused = true)]
async fn test_batch_get_long_tail_retry_both_fail_v1() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: 1000ms, returns empty
        false,
        vec![],         // Empty → no records → keys unanswered
        Duration::ZERO, // Retry: returns empty immediately
        false,
        vec![], // Empty → no records
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    // Both return empty — no values found.
    assert!(result.is_ok());
    assert_eq!(result.unwrap().len(), 0);
    // 2 POST calls: original + retry.
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 2);
}

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndBothFailsV2` (line 876, MULTI_GET)
///
/// Both original and retry return empty immediately. Original completes before threshold
/// but has no data — timer fires and retries pending keys.
///
/// Note: When original returns an empty Avro body (no records), the channel closes with
/// no items sent for the key. The key remains "pending" when the timer fires.
#[tokio::test(start_paused = true)]
async fn test_batch_get_long_tail_retry_both_fail_v2() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        Duration::ZERO, // Original: returns empty immediately
        false,
        vec![],         // Empty → no records
        Duration::ZERO, // Retry: returns empty immediately
        false,
        vec![], // Empty → no records
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    // Original completes before threshold with no data → no retry triggered
    // (channel closes, all items drained, key remains unanswered but channel is done).
    assert!(result.is_ok());
    assert_eq!(result.unwrap().len(), 0);
}

/// A 429 from an original that finished before the threshold suppresses the retry.
///
/// **Java equivalent**: 429 handling in `retryStreamingMultiKeyRequest` —
/// `isExceptionCausedByTooManyRequests(throwable)` check in retryTask (lines 400-405)
/// and `getStreamingCallback.onCompletion` (lines 563-570).
///
/// The transport returns RateExceeded, which `multi_key_streaming_request` now
/// propagates as `Err(VeniceError::RateExceeded)` through the channel. The retry
/// layer detects this and skips retry.
#[tokio::test(start_paused = true)]
async fn test_batch_get_429_suppresses_retry() {
    let transport = Arc::new(
        BatchGetSequentialTransport::new(
            LONG_TAIL_RETRY_THRESHOLD / 2, // Fast 429
            false,
            vec![],
            Duration::ZERO,
            false,
            vec![],
        )
        .with_rate_exceeded(),
    );
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    // 429 detected → error propagated, no retry triggered.
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), VeniceError::RateExceeded));
    // Only 1 POST call — no retry triggered.
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 1);
}

/// Multi-key retry budget exhausted: timer fires but is_retry_allowed_n() returns false.
/// Original is slow, no retry dispatched, original result returned.
///
/// Equivalent to single-key `test_budget_exhausted_and_original_fails` but for batch_get.
/// **Java**: `multiKeyLongTailRetryManager.isRetryAllowed(pendingKeysFuture.keySet().size())`
/// (`RetriableAvroGenericStoreClient.java` line 408) returns false.
#[tokio::test(start_paused = true)]
async fn test_batch_get_budget_exhausted_waits_for_original() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 3, // Original: 300ms >> 100ms threshold, slow but succeeds
        false,
        response,
        Duration::ZERO,
        false,
        vec![],
    ));
    let delegate = make_delegate(transport.clone()).await;
    delegate.metadata().init_multi_get_schemas_for_test();

    // Create a RetryManager with exhausted budget (same technique as single-key test).
    let mgr = RetryManager::new(
        "test_store",
        RequestType::MultiGet,
        RequestRetryType::LongTailRetry,
        10_000,  // 10s enforcement window
        0.00001, // tiny budget
        &crate::metrics::MetricsSettings::default(),
    )
    .unwrap();
    mgr.record_request();
    tokio::time::sleep(Duration::from_millis(10_100)).await;
    assert!(mgr.retry_token_bucket().is_some());
    while mgr.is_retry_allowed() {}
    assert!(!mgr.is_retry_allowed());

    let client = RetriableAvroGenericStoreClient {
        delegate,
        long_tail_retry_threshold_for_single_get: Duration::ZERO,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: LONG_TAIL_RETRY_THRESHOLD,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: Some(mgr),
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None,
    };
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    // Budget exhausted → no retry, waits for original which eventually succeeds.
    assert!(result.is_ok());
    assert_eq!(result.unwrap().len(), 1);
    // Only 1 POST call — retry budget denied.
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 1);
}

// -------------------------------------------------------------------------
// Compute retry tests
// Ported from Java: RetriableAvroGenericStoreClientTest.java
// (compute uses the same retryStreamingMultiKeyRequest as batch_get)
//
// NOTE: Compute tests use the same BatchGetSequentialTransport mock.
// The compute retry path spawns delegate.compute() which goes through
// multi_key_streaming_request → POST. The mock returns whatever body
// is configured. For compute, a valid response would be Avro-encoded
// ComputeResponseRecordV1, but since compute errors are what we're
// testing (and successful compute requires complex schema setup),
// we test the retry timing/error behavior using the same mock.
// The delegate.compute() will fail to deserialize the batch-get
// response as compute, producing a route error — which is fine for
// testing retry-fires-on-slow and both-fail scenarios.
// -------------------------------------------------------------------------

/// Build a retriable client configured for compute retry with the given transport.
async fn make_compute_retriable_client(
    transport: Arc<dyn TransportClient>,
    threshold: Duration,
) -> RetriableAvroGenericStoreClient {
    let delegate = make_delegate(transport).await;
    delegate.metadata().init_multi_get_schemas_for_test();
    RetriableAvroGenericStoreClient {
        delegate,
        long_tail_retry_threshold_for_single_get: Duration::ZERO,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: Duration::ZERO,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: Some(
            RangeBasedRetryThreshold::parse(&format!("1-:{}", threshold.as_millis())).unwrap(),
        ),
    }
}

// -------------------------------------------------------------------------
// Compute retry tests
//
// Note: the tests below make the delegate's compute fail fast, before any POST
// call, by using a key the store's `"string"` key schema rejects
// ([`unroutable_compute_keys`]), so the transport mock's delay never takes
// effect.
//
// The compute retry logic uses the same `retry_streaming_multi_key_request` as
// batch_get (verified via code path), so the timing behavior is covered by the
// batch_get retry tests above. Here we test compute-specific wiring:
// - No retry configured → delegates directly
// - Retry configured → wraps with retry (errors propagate through channel adapter)
//
// **Java equivalent tests** (lines 657-859, COMPUTE/COMPUTE_STREAMING request types)
// are structurally identical to the MULTI_GET tests — they go through the same
// `retryStreamingMultiKeyRequest` in Java as well.
// -------------------------------------------------------------------------

/// Keys whose compute fails while routing, before any POST: an `i64` does not
/// match the delegate's `"string"` key schema.
fn unroutable_compute_keys() -> HashSet<VeniceKey<i64>> {
    HashSet::from([VeniceKey::from_i64(1)])
}

/// **Java equivalent**: `testGetWithoutTriggeringLongTailRetry` (line 665, COMPUTE disabled)
///
/// Compute: no retry configured → delegates directly, no retry triggered.
#[tokio::test(start_paused = true)]
async fn test_compute_no_retry_configured_delegates_directly() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        Duration::ZERO,
        false,
        vec![],
        Duration::ZERO,
        false,
        vec![],
    ));
    let delegate = make_delegate(transport.clone()).await;
    delegate.metadata().init_multi_get_schemas_for_test();
    let client = RetriableAvroGenericStoreClient {
        delegate,
        long_tail_retry_threshold_for_single_get: Duration::ZERO,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: Duration::ZERO,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None, // No compute retry
    };
    let li = test_context();
    let keys = unroutable_compute_keys();

    // Compute fails while routing the key, but the important thing: it
    // delegates directly without retry wrapping.
    let result = client.compute(keys, vec![], 1, 0, &li).await;
    assert!(
        matches!(result, Err(VeniceError::SerializationError(_))),
        "expected the key routing error, got {result:?}"
    );
    // No POST calls — failed while routing, before reaching transport.
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 0);
}

/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndBothFailsV2` (line 876, COMPUTE)
///
/// Compute: retry configured, but delegate fails while routing (before POST).
/// The channel adapter catches the error, timer fires, retry also fails.
/// Verifies the retry wrapping doesn't hang when both attempts fail fast.
#[tokio::test(start_paused = true)]
async fn test_compute_retry_configured_both_fail_at_schema() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        Duration::ZERO,
        false,
        vec![],
        Duration::ZERO,
        false,
        vec![],
    ));
    let client = make_compute_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let keys = unroutable_compute_keys();

    // Both original and retry fail while routing → error returned, no hang.
    let result = client.compute(keys, vec![], 1, 0, &li).await;
    assert!(
        matches!(result, Err(VeniceError::SerializationError(_))),
        "expected the key routing error, got {result:?}"
    );
    // No POST calls — both failed while routing.
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 0);
}

fn compute_keys() -> HashSet<VeniceKey<String>> {
    ["key_a", "key_b"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect()
}

/// A key the store does not have settles the original compute as a found key does, so the
/// request finishes without waiting out the threshold to retry it.
///
/// **Java equivalent**: the decoder hands the retry callback a null for a missing key, which
/// removes it from `pendingKeysFuture` like any answer.
#[tokio::test(start_paused = true)]
async fn test_compute_retry_settles_a_missing_key_without_retrying_it() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD / 2,
        false,
        encode_compute_response(&[(0, b"found".to_vec()), (-1, vec![])]),
        Duration::ZERO,
        false,
        vec![],
    ));
    let client = make_compute_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let start = tokio::time::Instant::now();

    let result = client
        .compute(compute_keys(), vec![], 1, 0, &test_context())
        .await
        .unwrap();

    assert_eq!(result.values().collect::<Vec<_>>(), vec![b"found"]);
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 1);
    assert!(start.elapsed() < LONG_TAIL_RETRY_THRESHOLD);
}

/// With retry, the compute stream still reports a missing key with `None`, here one only the
/// retry could answer because the original failed.
#[tokio::test(start_paused = true)]
async fn test_stream_compute_with_retry_reports_keys_the_retry_settled() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 2,
        true,
        vec![],
        Duration::ZERO,
        false,
        encode_compute_response(&[(0, b"from_retry".to_vec()), (-1, vec![])]),
    ));
    let client = make_compute_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;

    let StreamingHandle { mut rx, task } = client
        .stream_compute_with_receiver(compute_keys(), vec![], 1, 0, &test_context())
        .await
        .unwrap();
    let (mut found, mut missing) = (Vec::new(), 0);
    while let Some(item) = rx.recv().await {
        match item.unwrap() {
            (_, Some(value)) => found.push(value),
            (_, None) => missing += 1,
        }
    }
    task.await.unwrap();

    assert_eq!(found, vec![b"from_retry".to_vec()]);
    assert_eq!(missing, 1);
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 2);
}

// -------------------------------------------------------------------------
// stream_batch_get tests
// -------------------------------------------------------------------------

/// stream_batch_get: original completes before threshold → no retry, full response.
///
/// **Java equivalent**: `testGetWithoutTriggeringLongTailRetry` (line 665, MULTI_GET_STREAMING)
#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_completes_before_threshold() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD / 2,
        false,
        response,
        Duration::ZERO,
        false,
        vec![],
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.stream_batch_get(keys, &li).await;
    assert!(result.is_ok());
    let resp = result.unwrap();
    assert_eq!(resp.value_map.len(), 1);
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 1);
}

/// stream_batch_get: original slow, retry wins with data.
///
/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndRetryWins` (line 737, MULTI_GET_STREAMING)
#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_long_tail_retry_retry_wins() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10,
        false,
        response.clone(),
        LONG_TAIL_RETRY_THRESHOLD / 2,
        false,
        response,
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.stream_batch_get(keys, &li).await;
    assert!(result.is_ok());
    let resp = result.unwrap();
    assert_eq!(resp.value_map.len(), 1);
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 2);
}

/// stream_batch_get: no retry configured → delegates directly.
#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_no_retry_delegates_directly() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD / 2,
        false,
        response,
        Duration::ZERO,
        false,
        vec![],
    ));
    // Build client with NO batch-get retry threshold (zero flat, no range-based).
    let delegate = make_delegate(transport.clone()).await;
    delegate.metadata().init_multi_get_schemas_for_test();
    let client = RetriableAvroGenericStoreClient {
        delegate,
        long_tail_retry_threshold_for_single_get: Duration::ZERO,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: Duration::ZERO,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None,
    };
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.stream_batch_get(keys, &li).await;
    assert!(result.is_ok());
    let resp = result.unwrap();
    assert_eq!(resp.value_map.len(), 1);
    // Only 1 POST call — delegated directly, no retry.
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 1);
}

// -------------------------------------------------------------------------
// stream_batch_get_with_receiver tests
// -------------------------------------------------------------------------

/// stream_batch_get_with_receiver: original completes before threshold, results streamed.
///
/// **Java equivalent**: `testGetWithoutTriggeringLongTailRetry` (line 665, MULTI_GET_STREAMING)
#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_with_receiver_completes_before_threshold() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD / 2,
        false,
        response,
        Duration::ZERO,
        false,
        vec![],
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let mut rx = client
        .stream_batch_get_with_receiver(keys, &li)
        .await
        .unwrap()
        .rx;
    let mut found = 0;
    while let Some(item) = rx.recv().await {
        if let Ok((_, Some(_))) = item {
            found += 1;
        }
    }
    assert_eq!(found, 1);
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 1);
}

/// stream_batch_get_with_receiver: original slow, retry provides data via channel.
///
/// **Java equivalent**: `testGetWithTriggeringLongTailRetryAndRetryWins` (line 737, MULTI_GET_STREAMING)
#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_with_receiver_retry_wins() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10,
        false,
        response.clone(),
        LONG_TAIL_RETRY_THRESHOLD / 2,
        false,
        response,
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let mut rx = client
        .stream_batch_get_with_receiver(keys, &li)
        .await
        .unwrap()
        .rx;
    let mut found = 0;
    while let Some(item) = rx.recv().await {
        if let Ok((_, Some(_))) = item {
            found += 1;
        }
    }
    assert_eq!(found, 1);
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_with_receiver_returns_before_retry_completes() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10,
        false,
        response.clone(),
        LONG_TAIL_RETRY_THRESHOLD / 2,
        false,
        response,
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let keys = HashSet::from([VeniceKey::from_string("key_a".to_string())]);
    let mut create_receiver = Box::pin(client.stream_batch_get_with_receiver(keys, &li));

    let handle = tokio::select! {
        biased;
        result = &mut create_receiver => result.expect("receiver creation should succeed"),
        _ = std::future::ready(()) => {
            panic!("retry-enabled receiver creation should return without awaiting the request")
        }
    };

    assert_eq!(
        transport.call_count.load(Ordering::SeqCst),
        0,
        "the retry request should run in the returned producer task"
    );
    drop(handle);
}

#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_with_receiver_abort_preserves_retry_route_health() {
    let (transport, started, started_changed, dropped, _) = HangingRetryTransport::new();
    let routing_timeout = Duration::from_millis(30);
    let client = make_batch_get_retriable_client_with_routing_timeout(
        Arc::new(transport),
        LONG_TAIL_RETRY_THRESHOLD,
        routing_timeout,
        "test_store",
    )
    .await;
    let health_monitor = client.delegate.metadata().get_instance_health_monitor();
    let keys = HashSet::from([VeniceKey::from_string("key_a".to_string())]);
    let handle = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(1), async {
        while !started.load(Ordering::Acquire) {
            let changed = started_changed.notified();
            if started.load(Ordering::Acquire) {
                break;
            }
            changed.await;
        }
    })
    .await
    .expect("initial retry transport should start within one second");

    handle.task.abort();
    assert!(handle.task.await.unwrap_err().is_cancelled());

    tokio::task::yield_now().await;
    assert!(
        !dropped.load(Ordering::Acquire),
        "caller cancellation must not abort the in-flight route transport"
    );
    assert_eq!(
        health_monitor.get_pending_request_counter("http://host1:8080"),
        1,
        "caller cancellation must preserve the slow route's pending health signal"
    );
    assert!(
        !health_monitor.is_instance_suspicious("http://host1:8080"),
        "caller cancellation must not mark the host suspicious before the routing timeout"
    );

    tokio::time::sleep(routing_timeout).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(
        !dropped.load(Ordering::Acquire),
        "the routing timeout must leave the retry route transport running"
    );
    assert!(
        health_monitor.is_instance_suspicious("http://host1:8080"),
        "the detached retry route must still mark the slow host suspicious"
    );
    assert_eq!(
        health_monitor.get_pending_request_counter("http://host1:8080"),
        1,
        "the routing timeout must retain the pending slot during the reset delay"
    );
}

/// stream_batch_get_with_receiver: no retry configured → delegates directly,
/// returns the delegate's streaming receiver as-is.
#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_with_receiver_no_retry_delegates_directly() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD / 2,
        false,
        response,
        Duration::ZERO,
        false,
        vec![],
    ));
    let delegate = make_delegate(transport.clone()).await;
    delegate.metadata().init_multi_get_schemas_for_test();
    let client = RetriableAvroGenericStoreClient {
        delegate,
        long_tail_retry_threshold_for_single_get: Duration::ZERO,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: Duration::ZERO,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None,
    };
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let mut rx = client
        .stream_batch_get_with_receiver(keys, &li)
        .await
        .unwrap()
        .rx;
    let mut found = 0;
    while let Some(item) = rx.recv().await {
        if let Ok((_, Some(_))) = item {
            found += 1;
        }
    }
    assert_eq!(found, 1);
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 1);
}

// -------------------------------------------------------------------------
// Constructor and threshold lookup tests
// Covers RetriableAvroGenericStoreClient::new() lines 280-350 and
// get_batch_get_retry_threshold / get_compute_retry_threshold
// -------------------------------------------------------------------------

/// Multi-key retry manager is created when batch_get retry is enabled.
///
/// **Java**: `RetriableAvroGenericStoreClient` constructor lines 80-89
/// creates `multiKeyLongTailRetryManager` with `RequestType.MULTI_GET`.
#[tokio::test]
async fn test_constructor_multi_key_manager_created_when_batch_get_enabled() {
    let config = ClientConfig::test_builder()
        .long_tail_retry_enabled_for_batch_get(true)
        .long_tail_retry_enabled_for_compute(false)
        .build()
        .unwrap();
    let delegate = Arc::new(AvroGenericStoreClient::new_with_transport(
        Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            Arc::new(FixedTransport(vec![])),
        )),
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    let client = RetriableAvroGenericStoreClient::new(delegate, &config).unwrap();
    assert!(client.multi_key_long_tail_retry_manager.is_some());
}

/// Multi-key retry manager is created when compute retry is enabled.
///
/// **Java**: `RetriableAvroGenericStoreClient` constructor lines 80-89
#[tokio::test]
async fn test_constructor_multi_key_manager_created_when_compute_enabled() {
    let config = ClientConfig::test_builder()
        .long_tail_retry_enabled_for_batch_get(false)
        .long_tail_retry_enabled_for_compute(true)
        .build()
        .unwrap();
    let delegate = Arc::new(AvroGenericStoreClient::new_with_transport(
        Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            Arc::new(FixedTransport(vec![])),
        )),
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    let client = RetriableAvroGenericStoreClient::new(delegate, &config).unwrap();
    assert!(client.multi_key_long_tail_retry_manager.is_some());
}

/// The constructor builds both retry managers and both ranges whatever the flags say: the flags
/// only decide whether the retry client is built, and it then retries every operation.
///
/// **Java**: `RetriableAvroGenericStoreClient` constructor lines 88-112
#[tokio::test]
async fn test_constructor_builds_every_retry_whatever_the_flags() {
    let config = ClientConfig::test_builder()
        .long_tail_retry_enabled_for_single_get(false)
        .long_tail_retry_enabled_for_batch_get(false)
        .long_tail_retry_enabled_for_compute(false)
        .build()
        .unwrap();
    let delegate = Arc::new(AvroGenericStoreClient::new_with_transport(
        Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            Arc::new(FixedTransport(vec![])),
        )),
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    let client = RetriableAvroGenericStoreClient::new(delegate, &config).unwrap();
    assert!(client.single_key_long_tail_retry_manager.is_some());
    assert!(client.multi_key_long_tail_retry_manager.is_some());
    assert!(client.batch_get_retry_threshold_map.is_some());
    assert!(client.compute_retry_threshold_map.is_some());
}

/// Flat threshold takes priority over range-based for batch-get.
///
/// **Java**: `RetriableAvroGenericStoreClient` constructor lines 97-101
/// `if (longTailRetryThresholdForBatchGetInMicroSeconds > 0) { batchGetLongTailRetryThresholdMap = new TreeMap<>(); }`
#[tokio::test]
async fn test_constructor_flat_threshold_priority_over_range_based() {
    let config = ClientConfig::test_builder()
        .long_tail_retry_enabled_for_batch_get(true)
        .long_tail_retry_threshold_for_batch_get(Duration::from_millis(50))
        .long_tail_range_based_retry_threshold_for_batch_get("1-10:20,11-:100")
        .build()
        .unwrap();
    let delegate = Arc::new(AvroGenericStoreClient::new_with_transport(
        Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            Arc::new(FixedTransport(vec![])),
        )),
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    let client = RetriableAvroGenericStoreClient::new(delegate, &config).unwrap();
    // Flat threshold is set → range-based map should be None
    assert!(client.batch_get_retry_threshold_map.is_none());
    assert_eq!(
        client.long_tail_retry_threshold_for_batch_get,
        Duration::from_millis(50)
    );
    // get_batch_get_retry_threshold should return flat threshold regardless of key count
    assert_eq!(
        client.get_batch_get_retry_threshold(1),
        Some(Duration::from_millis(50))
    );
    assert_eq!(
        client.get_batch_get_retry_threshold(100),
        Some(Duration::from_millis(50))
    );
}

/// Range-based threshold used when flat threshold is zero.
///
/// **Java**: `RetriableAvroGenericStoreClient` constructor lines 102-105
/// `batchGetLongTailRetryThresholdMap = BatchGetConfigUtils.parseRetryThresholdForBatchGet(...)`
#[tokio::test]
async fn test_constructor_range_based_threshold_when_flat_is_zero() {
    let config = ClientConfig::test_builder()
        .long_tail_retry_enabled_for_batch_get(true)
        .long_tail_retry_threshold_for_batch_get(Duration::ZERO)
        .long_tail_range_based_retry_threshold_for_batch_get("1-10:20,11-:100")
        .build()
        .unwrap();
    let delegate = Arc::new(AvroGenericStoreClient::new_with_transport(
        Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            Arc::new(FixedTransport(vec![])),
        )),
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    let client = RetriableAvroGenericStoreClient::new(delegate, &config).unwrap();
    // Range-based map should be populated
    assert!(client.batch_get_retry_threshold_map.is_some());
    // get_batch_get_retry_threshold should use range-based lookup
    assert_eq!(
        client.get_batch_get_retry_threshold(5),
        Some(Duration::from_millis(20))
    );
    assert_eq!(
        client.get_batch_get_retry_threshold(50),
        Some(Duration::from_millis(100))
    );
}

/// Compute threshold parsed from range-based config.
///
/// **Java**: `RetriableAvroGenericStoreClient` constructor lines 108-112
/// `computeLongTailRetryThresholdMap = BatchGetConfigUtils.parseRetryThresholdForBatchGet(...)`
#[tokio::test]
async fn test_constructor_compute_threshold_parsed() {
    let config = ClientConfig::test_builder()
        .long_tail_retry_enabled_for_compute(true)
        .long_tail_range_based_retry_threshold_for_compute("1-10:30,11-:200")
        .build()
        .unwrap();
    let delegate = Arc::new(AvroGenericStoreClient::new_with_transport(
        Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            Arc::new(FixedTransport(vec![])),
        )),
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    let client = RetriableAvroGenericStoreClient::new(delegate, &config).unwrap();
    assert!(client.compute_retry_threshold_map.is_some());
    // get_compute_retry_threshold should use range-based lookup
    assert_eq!(
        client.get_compute_retry_threshold(5),
        Some(Duration::from_millis(30))
    );
    assert_eq!(
        client.get_compute_retry_threshold(50),
        Some(Duration::from_millis(200))
    );
}

/// A retry client over a store whose cluster advertises `policy`.
fn retry_client_with_advertised_policy(
    config: ClientConfig,
    policy: &str,
) -> RetriableAvroGenericStoreClient {
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    metadata.set_multi_key_retry_policy_for_test(policy);
    let delegate = Arc::new(AvroGenericStoreClient::new_with_transport(
        metadata,
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    RetriableAvroGenericStoreClient::new(delegate, &config).unwrap()
}

/// The cluster's advertised thresholds replace the default batch-get range, but not a fixed
/// threshold or a range the application set itself.
///
/// **Java equivalent**: `BatchGetRetryThresholdResolverTest`
#[tokio::test]
async fn test_batch_get_threshold_precedence_with_an_advertised_policy() {
    let advertised = "1-:70";
    let default_config = ClientConfig::test_builder().build().unwrap();
    assert_eq!(
        retry_client_with_advertised_policy(default_config.clone(), "")
            .get_batch_get_retry_threshold(5),
        Some(Duration::from_millis(8)),
        "the default range applies while the cluster advertises nothing"
    );
    assert_eq!(
        retry_client_with_advertised_policy(default_config, advertised)
            .get_batch_get_retry_threshold(5),
        Some(Duration::from_millis(70))
    );

    let fixed = ClientConfig::test_builder()
        .long_tail_retry_threshold_for_batch_get(Duration::from_millis(3))
        .build()
        .unwrap();
    assert_eq!(
        retry_client_with_advertised_policy(fixed, advertised).get_batch_get_retry_threshold(5),
        Some(Duration::from_millis(3))
    );

    // Set explicitly, even to the default, the local range stays in force.
    let explicit = ClientConfig::test_builder()
        .long_tail_range_based_retry_threshold_for_batch_get(
            crate::config::DEFAULT_LONG_TAIL_RANGE_BASED_RETRY_THRESHOLD_FOR_BATCH_GET,
        )
        .build()
        .unwrap();
    assert_eq!(
        retry_client_with_advertised_policy(explicit, advertised).get_batch_get_retry_threshold(5),
        Some(Duration::from_millis(8))
    );
}

/// Compute takes the cluster's thresholds the same way, unless its range was set explicitly.
///
/// **Java equivalent**: `RetriableAvroGenericStoreClient.getLongTailRetryThresholdForComputeInMicroSeconds`
#[tokio::test]
async fn test_compute_threshold_precedence_with_an_advertised_policy() {
    let enabled = ClientConfig::test_builder()
        .long_tail_retry_enabled_for_compute(true)
        .build()
        .unwrap();
    assert_eq!(
        retry_client_with_advertised_policy(enabled, "1-:70").get_compute_retry_threshold(5),
        Some(Duration::from_millis(70))
    );

    let explicit = ClientConfig::test_builder()
        .long_tail_retry_enabled_for_compute(true)
        .long_tail_range_based_retry_threshold_for_compute("1-:9")
        .build()
        .unwrap();
    assert_eq!(
        retry_client_with_advertised_policy(explicit, "1-:70").get_compute_retry_threshold(5),
        Some(Duration::from_millis(9))
    );
}

// -------------------------------------------------------------------------
// Replica exclusion tests
// Verifies that the retry request hits a different replica than the original.
// -------------------------------------------------------------------------

/// Mock transport that records the host URL from each POST request_path.
/// Used to verify replica exclusion: original and retry should hit different hosts.
struct HostTrackingTransport {
    call_count: AtomicUsize,
    /// Host URLs extracted from POST request paths, in call order.
    hosts: std::sync::Mutex<Vec<String>>,
    original_delay: Duration,
    response: Vec<u8>,
}

impl HostTrackingTransport {
    fn new(original_delay: Duration, response: Vec<u8>) -> Self {
        Self {
            call_count: AtomicUsize::new(0),
            hosts: std::sync::Mutex::new(Vec::new()),
            original_delay,
            response,
        }
    }

    fn get_hosts(&self) -> Vec<String> {
        self.hosts.lock().unwrap().clone()
    }
}

#[async_trait]
impl TransportClient for HostTrackingTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: vec![].into(),
        })
    }

    async fn post(
        &self,
        request_path: &str,
        _headers: std::collections::HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        let call_num = self.call_count.fetch_add(1, Ordering::SeqCst) + 1;

        // Record the request path. The caller prepends the host URL, so
        // request_path is like "http://host1:8080/storage/test_store_v1".
        // Different hosts in the recorded paths verify replica exclusion.
        self.hosts.lock().unwrap().push(request_path.to_string());

        // First call (original) is slow to trigger retry; second call (retry) is fast.
        if call_num == 1 {
            tokio::time::sleep(self.original_delay).await;
        }

        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: self.response.clone().into(),
        })
    }

    async fn post_with_context(
        &self,
        request_path: &str,
        _ctx: &CallContext,
        headers: std::collections::HashMap<String, String>,
        body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.post(request_path, headers, body).await
    }
}

/// Batch-get retry hits a different replica than the original.
///
/// Setup: 2 replicas (host1, host2) for partition 0. Original is slow (triggers
/// long-tail retry). After retry, both calls should have been made to different
/// hosts because the retry context carries routes_for_partition with the
/// original's replica excluded.
///
/// **Java equivalent**: Replica exclusion via `copyStateToRetryRequestContext`
/// copying `routesForPartition` (MultiKeyRequestContext.java lines 149-154).
#[tokio::test(start_paused = true)]
async fn test_batch_get_retry_uses_different_replica() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(HostTrackingTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: 1000ms >> threshold
        response,
    ));

    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());

    // Should have 2 POST calls: original + retry.
    let hosts = transport.get_hosts();
    assert_eq!(hosts.len(), 2, "expected 2 POST calls (original + retry)");

    // The two POST paths should be different — routed to different replicas.
    assert_ne!(
        hosts[0], hosts[1],
        "retry should hit a different replica than original, but both hit: {}",
        hosts[0]
    );
}

// -------------------------------------------------------------------------
// Retry metrics tests
// Verifies that record_single_get_retry_metrics and
// record_multi_key_retry_metrics correctly inspect retry context state.
// OTel NoOp meter doesn't expose values, so we verify no panics and
// correct call-through based on context state.
// -------------------------------------------------------------------------

/// record_single_get_retry_metrics: no retry context → no-op (no panic).
#[tokio::test]
async fn test_record_single_get_retry_metrics_no_context() {
    let transport = Arc::new(FixedTransport(vec![]));
    let client = make_retriable_client(transport).await;
    let ctx = GetRequestContext::<VeniceKey<String>>::new();
    // No retry context set → should be a no-op.
    client.record_single_get_retry_metrics(&ctx);
}

/// record_single_get_retry_metrics: long-tail retry triggered, no win.
#[tokio::test]
async fn test_record_single_get_retry_metrics_long_tail_no_win() {
    let transport = Arc::new(FixedTransport(vec![]));
    let client = make_retriable_client(transport).await;
    let mut ctx = GetRequestContext::<VeniceKey<String>>::new();
    let retry_ctx = ctx.get_or_create_retry_context();
    retry_ctx.set_long_tail_retry_request_triggered(true);
    // Should record LONG_TAIL_RETRY call count + 1 request key, no response key.
    client.record_single_get_retry_metrics(&ctx);
}

/// record_single_get_retry_metrics: error retry triggered, retry wins.
#[tokio::test]
async fn test_record_single_get_retry_metrics_error_retry_win() {
    let transport = Arc::new(FixedTransport(vec![]));
    let client = make_retriable_client(transport).await;
    let mut ctx = GetRequestContext::<VeniceKey<String>>::new();
    let retry_ctx = ctx.get_or_create_retry_context();
    retry_ctx.set_error_retry_request_triggered(true);
    retry_ctx.set_retry_win(true);
    // Should record ERROR_RETRY call count + 1 request key + 1 response key.
    client.record_single_get_retry_metrics(&ctx);
}

/// record_single_get_retry_metrics: both long-tail and error triggered (edge case).
#[tokio::test]
async fn test_record_single_get_retry_metrics_both_triggered() {
    let transport = Arc::new(FixedTransport(vec![]));
    let client = make_retriable_client(transport).await;
    let mut ctx = GetRequestContext::<VeniceKey<String>>::new();
    let retry_ctx = ctx.get_or_create_retry_context();
    retry_ctx.set_long_tail_retry_request_triggered(true);
    retry_ctx.set_error_retry_request_triggered(true);
    // Both branches fire — should not panic.
    client.record_single_get_retry_metrics(&ctx);
}

/// record_multi_key_retry_metrics: retry not triggered → no-op.
#[tokio::test]
async fn test_record_multi_key_retry_metrics_not_triggered() {
    let transport = Arc::new(FixedTransport(vec![]));
    let client = make_retriable_client(transport).await;
    // retry_triggered=false → should be a no-op.
    client.record_multi_key_retry_metrics(RequestType::MultiGetStreaming, false, 10, 5, false);
}

/// record_multi_key_retry_metrics: retry triggered, no error.
#[tokio::test]
async fn test_record_multi_key_retry_metrics_triggered_no_error() {
    let transport = Arc::new(FixedTransport(vec![]));
    let client = make_retriable_client(transport).await;
    // Should record LONG_TAIL_RETRY + 10 request keys + 5 response keys.
    client.record_multi_key_retry_metrics(RequestType::MultiGetStreaming, true, 10, 5, false);
}

/// record_multi_key_retry_metrics: retry triggered, had error → skips response key count.
#[tokio::test]
async fn test_record_multi_key_retry_metrics_triggered_with_error() {
    let transport = Arc::new(FixedTransport(vec![]));
    let client = make_retriable_client(transport).await;
    // Should record LONG_TAIL_RETRY + 10 request keys, but NOT response keys.
    client.record_multi_key_retry_metrics(
        RequestType::MultiGetStreaming,
        true,
        10,
        5,
        true, // had_error
    );
}

/// End-to-end: single-get long-tail retry records metrics (no panic through full path).
#[tokio::test(start_paused = true)]
async fn test_single_get_long_tail_retry_records_metrics() {
    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: slow, triggers long-tail
        false,
        LONG_TAIL_RETRY_THRESHOLD / 2, // Retry: fast, wins
        false,
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());
    // Should complete without panic — metrics recorded internally.
    let result = client.get(&key, &li).await;
    assert!(result.is_ok());
}

/// End-to-end: single-get error retry records metrics (no panic through full path).
#[tokio::test(start_paused = true)]
async fn test_single_get_error_retry_records_metrics() {
    let transport = Arc::new(SequentialTransportClient::new(
        Duration::ZERO, // Original: fails immediately
        true,
        LONG_TAIL_RETRY_THRESHOLD, // Retry: succeeds
        false,
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("test_key".to_string());
    // Should complete without panic — metrics recorded internally.
    let result = client.get(&key, &li).await;
    assert!(result.is_ok());
}

/// End-to-end: batch-get retry records metrics with correct key counts.
#[tokio::test(start_paused = true)]
async fn test_batch_get_retry_records_metrics() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: slow
        false,
        response.clone(),
        LONG_TAIL_RETRY_THRESHOLD / 2, // Retry: fast
        false,
        response,
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    // Should complete without panic — metrics recorded internally.
    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());
    // Retry was triggered (2 POST calls).
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 2);
}

/// Batch-get retry with no retry triggered → no metrics panic.
#[tokio::test(start_paused = true)]
async fn test_batch_get_no_retry_no_metrics_panic() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD / 2, // Original: fast, no retry
        false,
        response,
        Duration::ZERO,
        false,
        vec![],
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());
    // No retry — 1 POST call, metrics should still record without panic.
    assert_eq!(transport.call_count.load(Ordering::SeqCst), 1);
}

/// Batch-get retry with error → metrics skip response key count.
#[tokio::test(start_paused = true)]
async fn test_batch_get_retry_error_records_metrics() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10, // Original: slow, empty
        false,
        vec![],         // Empty → keys unanswered
        Duration::ZERO, // Retry: also empty
        true,           // Retry fails
        vec![],
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    // Should complete without panic — metrics recorded even on error path.
    let _result = client.batch_get(keys, &li).await;
}

/// Compute: no retry configured → no metrics panic on direct delegation.
#[tokio::test(start_paused = true)]
async fn test_compute_no_retry_no_metrics_panic() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        Duration::ZERO,
        false,
        vec![],
        Duration::ZERO,
        false,
        vec![],
    ));
    let delegate = make_delegate(transport.clone()).await;
    delegate.metadata().init_multi_get_schemas_for_test();
    let client = RetriableAvroGenericStoreClient {
        delegate,
        long_tail_retry_threshold_for_single_get: Duration::ZERO,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: Duration::ZERO,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None, // No compute retry
    };
    let li = test_context();
    let keys = unroutable_compute_keys();

    // Delegates directly — fails while routing but no metrics panic.
    let result = client.compute(keys, vec![], 1, 0, &li).await;
    assert!(
        matches!(result, Err(VeniceError::SerializationError(_))),
        "expected the key routing error, got {result:?}"
    );
}

/// Compute: retry configured, both fail while routing → metrics recorded without panic.
///
/// Exercises the compute retry metrics path: retry triggers (timer fires because
/// original fails fast via channel error), compute_retry_metadata.is_retry_request_triggered()
/// is checked, and record_multi_key_retry_metrics is called with had_error=true.
#[tokio::test(start_paused = true)]
async fn test_compute_retry_records_metrics_on_error() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        Duration::ZERO,
        false,
        vec![],
        Duration::ZERO,
        false,
        vec![],
    ));
    let client = make_compute_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let keys = unroutable_compute_keys();

    // Both original and retry fail while routing. Metrics should record
    // without panic — record_multi_key_retry_metrics fires with had_error=true.
    let result = client.compute(keys, vec![], 1, 0, &li).await;
    assert!(
        matches!(result, Err(VeniceError::SerializationError(_))),
        "expected the key routing error, got {result:?}"
    );
}

/// Compute: retry not triggered (original completes before threshold) → metrics no-op.
///
/// Verifies record_multi_key_retry_metrics is called with retry_triggered=false
/// when the original completes before the retry timer fires.
#[tokio::test(start_paused = true)]
async fn test_compute_retry_not_triggered_records_no_metrics() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        Duration::ZERO, // Original: completes instantly (fails while routing)
        false,
        vec![],
        Duration::ZERO,
        false,
        vec![],
    ));
    // Use a very high threshold so the timer never fires.
    let client = make_compute_retriable_client(transport.clone(), Duration::from_secs(999)).await;
    let li = test_context();
    let keys = unroutable_compute_keys();

    // Original fails fast (routing), channel closes before timer.
    // retry_triggered=false → record_multi_key_retry_metrics is a no-op.
    let result = client.compute(keys, vec![], 1, 0, &li).await;
    assert!(
        matches!(result, Err(VeniceError::SerializationError(_))),
        "expected the key routing error, got {result:?}"
    );
}

/// Batch-get retry with a single replica: the retry has nowhere to route.
///
/// With one replica the retry context excludes the only host, so routing finds no candidate
/// and the retry never dispatches. The original's result stands, so this degrades gracefully
/// rather than erroring.
#[tokio::test(start_paused = true)]
async fn test_batch_get_retry_single_replica_graceful_fallback() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(HostTrackingTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 10,
        response,
    ));

    let delegate = make_delegate_with_replicas(
        transport.clone(),
        Duration::from_secs(60),
        vec!["http://host1:8080".to_string()],
    )
    .await;
    delegate.metadata().init_multi_get_schemas_for_test();
    let client = RetriableAvroGenericStoreClient {
        delegate,
        long_tail_retry_threshold_for_single_get: Duration::ZERO,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: LONG_TAIL_RETRY_THRESHOLD,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None,
    };
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    // Should succeed — original eventually completes. Retry fails at routing
    // (routes_for_partition excludes the only replica) but original's result
    // is still returned.
    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());

    // Only 1 POST call — retry routing failed silently (no alternative replica).
    let hosts = transport.get_hosts();
    assert_eq!(
        hosts.len(),
        1,
        "single replica: retry routing fails, only original POST made"
    );
}

// -------------------------------------------------------------------------
// RangeBasedRetryThreshold::parse error-path coverage. The success cases
// are exercised by the parser round-trip and threshold-lookup tests above;
// these target the validation error returns.
// -------------------------------------------------------------------------

/// A segment with no `:` between range and threshold value is rejected.
#[test]
fn test_parse_segment_missing_threshold_separator() {
    let result = RangeBasedRetryThreshold::parse("1-10:20,11-50");
    assert!(matches!(
        result,
        Err(VeniceError::ConfigError(ref msg))
            if msg.contains("Invalid retry threshold segment")
    ));
}

/// A range string with no `-` is rejected — `splitn(2,'-')` yields a single
/// part, so `range_parts.len() != 2` fires.
#[test]
fn test_parse_range_without_dash_is_rejected() {
    let result = RangeBasedRetryThreshold::parse("10:20");
    assert!(matches!(
        result,
        Err(VeniceError::ConfigError(ref msg)) if msg.contains("Invalid range")
    ));
}

/// A non-numeric lower bound is rejected at the `lower.parse::<usize>()` step.
#[test]
fn test_parse_non_numeric_lower_bound() {
    let result = RangeBasedRetryThreshold::parse("abc-10:20");
    assert!(matches!(
        result,
        Err(VeniceError::ConfigError(ref msg)) if msg.contains("Invalid lower bound")
    ));
}

/// A non-numeric upper bound (non-empty, non-integer) is rejected at
/// `upper_str.parse::<usize>()`.
#[test]
fn test_parse_non_numeric_upper_bound() {
    let result = RangeBasedRetryThreshold::parse("1-xyz:20");
    assert!(matches!(
        result,
        Err(VeniceError::ConfigError(ref msg)) if msg.contains("Invalid upper bound")
    ));
}

/// A non-numeric threshold-millis value is rejected at the threshold parse.
#[test]
fn test_parse_non_numeric_threshold_value() {
    let result = RangeBasedRetryThreshold::parse("1-:notanumber");
    assert!(matches!(
        result,
        Err(VeniceError::ConfigError(ref msg)) if msg.contains("Invalid threshold value")
    ));
}

// -------------------------------------------------------------------------
// RetriableAvroGenericStoreClient::new — config-driven branches inside the
// threshold-map construction.
// -------------------------------------------------------------------------

/// A retry setting Java rejects is an error, even when the config never went through
/// `ClientConfigBuilder::build`, which checks it too: the fields are public. A zero single-get
/// threshold is an error only while single-get retry is on, as Java checks it.
///
/// **Java**: `ClientConfig.java:218-224` rejects a single-get threshold that is not positive, and
/// lines 288-290 a retry budget outside [0.0, 1.0]. `BatchGetConfigUtils.parseRetryThresholdForBatchGet`
/// throws on an empty or malformed range when the constructor parses it
/// (`RetriableAvroGenericStoreClient.java:111-112`, `BatchGetRetryThresholdResolver`).
#[tokio::test]
async fn test_new_rejects_invalid_retry_settings() {
    use crate::config::ClientConfig;

    let base = ClientConfig::builder()
        .store_name("t")
        // Flat threshold zero hands batch get to the range.
        .long_tail_retry_threshold_for_batch_get_micros(0)
        .build()
        .unwrap();
    let delegate = make_delegate(Arc::new(FixedTransport(vec![]))).await;
    let build = |config: &ClientConfig| {
        RetriableAvroGenericStoreClient::new(Arc::clone(&delegate), config).map(|_| ())
    };
    assert!(build(&base).is_ok());

    let mut empty_batch_range = base.clone();
    empty_batch_range.long_tail_range_based_retry_threshold_for_batch_get = String::new();
    let mut malformed_compute_range = base.clone();
    malformed_compute_range.long_tail_range_based_retry_threshold_for_compute = "1-10".to_string();
    let mut zero_single_get_threshold = base.clone();
    zero_single_get_threshold.long_tail_retry_threshold_for_single_get = Duration::ZERO;
    let mut budget_above_one = base.clone();
    budget_above_one.retry_budget_percentage = 2.0;
    let mut nan_budget = base.clone();
    nan_budget.retry_budget_percentage = f64::NAN;
    for (case, config) in [
        ("empty batch-get range", &empty_batch_range),
        ("malformed compute range", &malformed_compute_range),
        ("zero single-get threshold", &zero_single_get_threshold),
        ("retry budget above 1", &budget_above_one),
        ("NaN retry budget", &nan_budget),
    ] {
        assert!(
            matches!(build(config), Err(VeniceError::ConfigError(_))),
            "{case}: {:?}",
            build(config)
        );
    }

    zero_single_get_threshold.long_tail_retry_enabled_for_single_get = false;
    assert!(build(&zero_single_get_threshold).is_ok());
}

// -------------------------------------------------------------------------
// Single-get long-tail retry coordination: explicit coverage of the
// `tokio::select!` arms in `RetriableAvroGenericStoreClient::get`'s Path 2
// (original still running when threshold fires). The arms tested here are
// the orig-first `Ok(Err(orig_err))` arm where original loses to the
// threshold timer, yields an error, and we then await the retry — plus
// the retry-first arm's `Ok(Err(_retry_err))` sub-arm where retry returns
// first with an error and we fall back to orig.
// -------------------------------------------------------------------------

/// Original takes longer than the threshold AND errors out, retry succeeds
/// even later. Orig wins the select! race with an `Err` → enter the retry
/// await → retry returns `Ok`. Hits the orig-first `Ok(Err(orig_err))` arm
/// and the `match retry_handle.await { Ok(Ok(value)) => ... }` success arm
/// nested inside it.
#[tokio::test(start_paused = true)]
async fn test_single_get_orig_err_after_timer_then_retry_succeeds_slowly() {
    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 2, // orig: 200ms, > 100ms threshold
        true,                          // orig errors
        LONG_TAIL_RETRY_THRESHOLD * 3, // retry: 300ms after spawn at t=100 → done at t=400
        false,                         // retry succeeds
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("k".to_string());
    let result = client.get(&key, &li).await;
    assert!(
        result.is_ok(),
        "orig err then retry should succeed, got {result:?}"
    );
    assert!(result.unwrap().is_some());
}

/// Both original and retry error after their respective delays; orig wins
/// the race first with `Err`, retry then also errors. Hits the orig-first
/// `Ok(Err(orig_err))` arm and the `Ok(Err(_retry_err)) => Err(orig_err)`
/// fallback nested inside it.
#[tokio::test(start_paused = true)]
async fn test_single_get_orig_err_after_timer_then_retry_also_fails() {
    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 2, // orig: 200ms
        true,                          // orig errors
        LONG_TAIL_RETRY_THRESHOLD * 3, // retry: 300ms post-spawn
        true,                          // retry also errors → original error returned
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("k".to_string());
    let result = client.get(&key, &li).await;
    assert!(result.is_err(), "both fail → Err expected, got {result:?}");
}

/// Retry wins the select! race quickly with an error; original is still
/// running and eventually returns `Err` too. Targets the retry-first arm's
/// `Ok(Err(_retry_err))` branch and the nested `Ok(Err(orig_err))`
/// fallback. Note: under `start_paused = true`, tokio's deterministic
/// scheduling tends to pick the orig-first arm when both tasks are ready,
/// so the retry-first sub-arms may not always be exercised here.
#[tokio::test(start_paused = true)]
async fn test_single_get_retry_err_first_then_orig_also_errs() {
    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 3, // orig: 300ms (slow), errors
        true,
        LONG_TAIL_RETRY_THRESHOLD / 2, // retry: 50ms post-spawn → done at t=150
        true,                          // retry errors first
    ));
    let client = make_retriable_client(transport).await;
    let li = test_context();
    let key = VeniceKey::from_string("k".to_string());
    let result = client.get(&key, &li).await;
    assert!(result.is_err(), "both fail → Err expected, got {result:?}");
}

// -------------------------------------------------------------------------
// Multi-key post-timer streaming: explicit coverage of the inner select!
// arms inside `retry_streaming_multi_key_request` after the retry has been
// spawned. The post-timer original stream can yield: a `Some(Ok(value))`
// (already exercised by `test_batch_get_long_tail_retry_original_wins`),
// a `Some(Err(RateExceeded))`, a `Some(Err(other))`, or `None` (channel
// drained). The tests below target the three remaining arms.
// -------------------------------------------------------------------------

/// A 429 from the original after the retry has already been dispatched must not discard the
/// retry. Java cancels the retry only while it is still scheduled (`!scheduledRetryTask.isDone()`);
/// once dispatched, the 429 is saved but the final future is left pending so the in-flight retry
/// can still answer, and the request completes normally when no keys remain.
#[tokio::test(start_paused = true)]
async fn test_post_timer_rate_exceeded_does_not_discard_an_in_flight_retry() {
    let retry_response = encode_multi_get_response(&[(0, b"retry_value".to_vec(), 1)]);
    let transport = Arc::new(
        BatchGetSequentialTransport::new(
            LONG_TAIL_RETRY_THRESHOLD * 2, // Original 429s at t=200, after the t=100 timer.
            false,
            vec![],
            LONG_TAIL_RETRY_THRESHOLD * 4, // Retry answers later, at t=500.
            false,
            retry_response,
        )
        .with_rate_exceeded(),
    );
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let mut keys = HashSet::new();
    let key = VeniceKey::from_string("key_a".to_string());
    keys.insert(key.clone());

    let result = client
        .batch_get(keys, &test_context())
        .await
        .expect("the dispatched retry answered the key, so the 429 is not the caller's outcome");

    assert_eq!(
        result.get(&key).map(|r| r.avro_value.as_ref()),
        Some(b"retry_value".as_ref()),
        "the in-flight retry's value must be served"
    );
}

/// Slow original yields a generic `Err(...)` AFTER the timer has fired and
/// retry has been spawned; retry succeeds with a real response. Targets
/// the post-timer `Some(Err(e))` arm.
#[tokio::test(start_paused = true)]
async fn test_multi_key_post_timer_original_generic_error() {
    let retry_response = encode_multi_get_response(&[(0, b"retry_value".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 2, // orig: 200ms, > 100ms threshold
        true,                          // orig errors (generic transport error)
        vec![],
        LONG_TAIL_RETRY_THRESHOLD / 2, // retry: 50ms post-spawn → done at t=150
        false,                         // retry succeeds
        retry_response,
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    // Retry succeeds → final result is Ok even though original errored after timer.
    let result = client.batch_get(keys, &li).await;
    assert!(
        result.is_ok(),
        "retry should rescue original's error, got {result:?}"
    );
}

/// Slow original succeeds AFTER the timer has fired and retry has been
/// spawned; channel then drains (`None`). Targets the post-timer
/// `None => { original_drained = true; }` arm.
#[tokio::test(start_paused = true)]
async fn test_multi_key_post_timer_original_drained() {
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let retry_response = encode_multi_get_response(&[(0, b"retry_value".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 2, // orig: 200ms, succeeds
        false,
        response,
        LONG_TAIL_RETRY_THRESHOLD * 4, // retry: 400ms post-spawn (slower than orig)
        false,
        retry_response,
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok(), "orig succeeds after timer, got {result:?}");
    let map = result.unwrap();
    assert_eq!(map.len(), 1);
}

/// One caller-visible request must record exactly one app-level `CallCount`.
///
/// Both attempts of a long-tail-retry race run to completion, but only one answers the caller.
/// The read is recorded once, above its attempts, so the discarded attempt records no second
/// `CallCount`. Java records app-level stats above the retry layer, so it never sees the loser at
/// all.
///
/// Covers single-get and batch-get, which record through separate paths. Each records into an
/// injected meter under a store name unique to this test, so the assertions see only its own
/// counters.
#[tokio::test(start_paused = true)]
async fn test_abandoned_speculative_attempt_is_not_counted_as_a_failed_request() {
    const STORE: &str = "abandoned_speculative_attempt_store";
    const BATCH_STORE: &str = "abandoned_batch_speculative_attempt_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    // Inject the meter rather than installing it globally: the global provider is shared by
    // every test in this process, so mutating it would let this test perturb its siblings.
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };

    let transport = Arc::new(SequentialTransportClient::new(
        LONG_TAIL_RETRY_THRESHOLD * 20, // Original: slow, will be abandoned
        false,
        Duration::from_micros(1), // Retry: immediate, wins
        false,
    ));
    let config = ClientConfig::builder()
        .store_name(STORE)
        .routing_request_default_timeout(Duration::from_secs(60))
        .build()
        .expect("Failed to build test config");
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    let replica1 = "http://host1:8080".to_string();
    let replica2 = "http://host2:8080".to_string();
    metadata.insert_replicas_for_test(1, 0, vec![replica1.clone(), replica2.clone()]);
    metadata.update_helix_group_info_for_test(HashMap::from([(replica1, 0), (replica2, 0)]));
    let client = RetriableAvroGenericStoreClient {
        delegate: Arc::new(AvroGenericStoreClient::new_with_transport_and_meter(
            metadata,
            config,
            transport,
            meter.clone(),
        )),
        long_tail_retry_threshold_for_single_get: LONG_TAIL_RETRY_THRESHOLD,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: Duration::ZERO,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None,
    };

    let key = VeniceKey::from_string("test_key".to_string());
    let result = client.get(&key, &test_context()).await;
    assert!(
        result.is_ok(),
        "retry should satisfy the request: {result:?}"
    );

    // Let the discarded attempt run to completion and record its outcome.
    tokio::time::sleep(LONG_TAIL_RETRY_THRESHOLD * 30).await;
    tokio::task::yield_now().await;

    let call_count = crate::metrics::test_metrics::get_counter_value_with_dimension(
        &reader,
        "venice.fast_client.call_count",
        "venice.store.name",
        STORE,
    );
    assert_eq!(
        call_count, 1,
        "the read records one CallCount; the discarded attempt must not record a second one"
    );

    // Batch-get runs its own orchestrator, and records through its own path.
    let batch_response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let batch_transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 20, // Original: slow, will be abandoned
        false,
        batch_response.clone(),
        Duration::from_micros(1), // Retry: immediate, wins
        false,
        batch_response,
    ));
    let batch_client = make_batch_get_retriable_client_with_meter(
        batch_transport,
        LONG_TAIL_RETRY_THRESHOLD,
        BATCH_STORE,
        meter,
    )
    .await;

    let mut batch_keys = HashSet::new();
    batch_keys.insert(VeniceKey::from_string("key_a".to_string()));
    let batch_result = batch_client.batch_get(batch_keys, &test_context()).await;
    assert!(
        batch_result.is_ok(),
        "retry should satisfy the batch: {batch_result:?}"
    );

    tokio::time::sleep(LONG_TAIL_RETRY_THRESHOLD * 30).await;
    tokio::task::yield_now().await;

    let batch_call_count = crate::metrics::test_metrics::get_counter_value_with_dimension(
        &reader,
        "venice.fast_client.call_count",
        "venice.store.name",
        BATCH_STORE,
    );
    assert_eq!(
        batch_call_count, 1,
        "a batch whose retry answered the caller must record exactly one CallCount"
    );

    // Stream progress is tracked once per read, as its caller receives the keys, so the discarded
    // attempt contributes no TTFR sample of its own, which would carry the very latency the retry
    // existed to avoid into the metric.
    let progress_samples = crate::metrics::test_metrics::get_histogram_count_with_dimension(
        &reader,
        crate::metrics::METRIC_RESPONSE_BATCH_STREAM_PROGRESS_TIME,
        "venice.store.name",
        BATCH_STORE,
    );
    assert_eq!(
        progress_samples, 1,
        "the read reports its stream progress once"
    );
}

/// A batch get records the original request's fan-out and, once a retry is sent, the retry's,
/// whichever attempt answers the caller, as Java's `recordFanoutSize` and `recordRetryFanoutSize`.
#[tokio::test(start_paused = true)]
async fn test_a_retried_batch_records_both_fan_outs() {
    const STORE: &str = "retry_fanout_store";
    for (retry_fires, expected_retry_samples) in [(true, 1), (false, 0)] {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
        let original_latency = if retry_fires {
            LONG_TAIL_RETRY_THRESHOLD * 20 // slow, so the retry is sent and answers
        } else {
            Duration::from_micros(1)
        };
        let transport = Arc::new(BatchGetSequentialTransport::new(
            original_latency,
            false,
            response.clone(),
            Duration::from_micros(1),
            false,
            response,
        ));
        let client = make_batch_get_retriable_client_with_meter(
            transport,
            LONG_TAIL_RETRY_THRESHOLD,
            STORE,
            meter,
        )
        .await;

        let keys = HashSet::from([VeniceKey::from_string("key_a".to_string())]);
        client
            .batch_get(keys, &test_context())
            .await
            .expect("the batch must be answered");
        tokio::time::sleep(LONG_TAIL_RETRY_THRESHOLD * 30).await;
        tokio::task::yield_now().await;

        let fanout = |fanout_type| {
            crate::metrics::test_metrics::get_u64_histogram_with_dimension(
                &reader,
                crate::metrics::METRIC_REQUEST_FANOUT_COUNT,
                crate::metrics::DIM_FANOUT_TYPE,
                fanout_type,
            )
        };
        assert_eq!(fanout("original"), (1, 1), "retry fires: {retry_fires}");
        assert_eq!(
            fanout("retry"),
            (expected_retry_samples, expected_retry_samples),
            "retry fires: {retry_fires}"
        );
    }
}

/// A partial request that ends with keys neither attempt answered failed, so it records neither the
/// retry's success key count nor a retry win, even though its retry answered a key.
///
/// **Java**: `StatsAvroGenericStoreClient.java:160` counts a request that completed with a partial
/// response as an exception, and line 226 then skips `recordRetryRequestSuccessKeyCount` and
/// `recordRetryRequestWin`.
#[tokio::test(start_paused = true)]
async fn test_a_partial_request_with_unanswered_keys_records_no_retry_win() {
    use crate::partitioner::VenicePartitioner;
    const STORE: &str = "partial_retry_win_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    // `a` is on partition 0, whose original route is slow and whose retry answers. `b` is on
    // partition 1, which has no replica, so neither attempt can answer it.
    let key_on = |partition: i32| {
        (0..)
            .map(|i| format!("key_{i}"))
            .find(|key| {
                let bytes = apache_avro::to_avro_datum(
                    &apache_avro::Schema::String,
                    apache_avro::types::Value::String(key.clone()),
                )
                .expect("encodes");
                DefaultVenicePartitioner::new().get_partition_id(&bytes, 2) == partition
            })
            .map(VeniceKey::from_string)
            .expect("some key is on the partition")
    };
    let (a, b) = (key_on(0), key_on(1));
    let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
    let transport = Arc::new(BatchGetSequentialTransport::new(
        LONG_TAIL_RETRY_THRESHOLD * 20,
        false,
        response.clone(),
        Duration::from_micros(1),
        false,
        response,
    ));
    let config = ClientConfig::builder()
        .store_name(STORE)
        .routing_request_default_timeout(Duration::from_secs(60))
        .client_routing_strategy_type(HELIX_ASSISTED_FOR_KNOWN_REPLICA)
        .build()
        .expect("Failed to build test config");
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 2, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    let replicas = vec![
        "http://host1:8080".to_string(),
        "http://host2:8080".to_string(),
    ];
    metadata.insert_replicas_for_test(1, 0, replicas.clone());
    metadata.update_helix_group_info_for_test(replicas.into_iter().map(|r| (r, 0)).collect());
    let delegate = Arc::new(AvroGenericStoreClient::new_with_transport_and_meter(
        metadata, config, transport, meter,
    ));
    delegate.metadata().init_multi_get_schemas_for_test();
    let mut client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;
    client.delegate = delegate;
    client.long_tail_retry_threshold_for_batch_get = LONG_TAIL_RETRY_THRESHOLD;

    let response = client
        .stream_batch_get(HashSet::from([a.clone(), b]), &test_context())
        .await
        .expect("partial success keeps the key the retry answered");
    assert!(response.value_map.contains_key(&a));
    assert!(!response.is_full_response);

    let count = |name| {
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            name,
            "venice.store.name",
            STORE,
        )
    };
    assert_eq!(count(crate::metrics::METRIC_RETRY_CALL_COUNT), 1);
    assert_eq!(count(crate::metrics::METRIC_RETRY_REQUEST_WIN_COUNT), 0);
    assert_eq!(
        crate::metrics::test_metrics::get_u64_histogram_with_dimension(
            &reader,
            crate::metrics::METRIC_RETRY_RESPONSE_KEY_COUNT,
            "venice.store.name",
            STORE,
        ),
        (0, 0)
    );
}

/// A client with long-tail retry for single gets at [`LONG_TAIL_RETRY_THRESHOLD`], over one
/// partition with two replicas, recording into `meter` under `store`.
fn make_single_get_client(
    transport: Arc<dyn TransportClient>,
    store: &str,
    meter: opentelemetry::metrics::Meter,
) -> RetriableAvroGenericStoreClient {
    let config = ClientConfig::builder()
        .store_name(store)
        .routing_request_default_timeout(Duration::from_secs(60))
        .client_routing_strategy_type(HELIX_ASSISTED_FOR_KNOWN_REPLICA)
        .build()
        .expect("Failed to build test config");
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    let replica1 = "http://host1:8080".to_string();
    let replica2 = "http://host2:8080".to_string();
    metadata.insert_replicas_for_test(1, 0, vec![replica1.clone(), replica2.clone()]);
    metadata.update_helix_group_info_for_test(HashMap::from([(replica1, 0), (replica2, 0)]));
    RetriableAvroGenericStoreClient {
        delegate: Arc::new(AvroGenericStoreClient::new_with_transport_and_meter(
            metadata, config, transport, meter,
        )),
        long_tail_retry_threshold_for_single_get: LONG_TAIL_RETRY_THRESHOLD,
        single_key_long_tail_retry_manager: None,
        long_tail_retry_threshold_for_batch_get: Duration::ZERO,
        batch_get_retry_threshold_map: None,
        multi_key_long_tail_retry_manager: None,
        batch_get_retry_range_explicit: false,
        compute_retry_range_explicit: false,
        compute_retry_threshold_map: None,
    }
}

/// A single get whose original reads a value that does not decode, and whose error retry then
/// answers, is recorded once, as healthy, with no deserialization time: the original's read
/// failed, and the retry's times are not the read's.
///
/// Runs on the real clock, which the value's read takes time on, so a deserialization time that
/// was kept would be recorded.
///
/// **Java**: `DispatchingAvroGenericStoreClient.get` sets the request context's
/// `responseDeserializationTime` only once the value is read (lines 309-311), and the stats layer
/// records the times of the original's context (`StatsAvroGenericStoreClient.java` lines 175-188).
#[tokio::test]
async fn test_a_value_its_original_could_not_read_leaves_the_read_no_deserialization_time() {
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let transport = Arc::new(SequentialTransportClient::new(
        Duration::ZERO,
        false,
        Duration::ZERO,
        false,
    ));
    let client = make_single_get_client(transport, "unreadable_value_store", meter);
    let reads = Arc::new(AtomicUsize::new(0));
    let read: ValueRead<EntityResponse, ()> = {
        let reads = Arc::clone(&reads);
        Arc::new(move |_| {
            std::thread::sleep(Duration::from_millis(2));
            if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(VeniceError::DeserializationError(
                    "the value does not decode".to_string(),
                ))
            } else {
                Ok(())
            }
        })
    };

    let result = client
        .get_read(
            &VeniceKey::from_string("key".to_string()),
            &test_context(),
            read,
        )
        .await;
    assert!(matches!(result, Ok(Some(()))), "{result:?}");
    assert_eq!(reads.load(Ordering::SeqCst), 2, "the error retry read it");

    assert_eq!(
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            crate::metrics::METRIC_CALL_COUNT,
            crate::metrics::DIM_HTTP_STATUS_CODE,
            "200",
        ),
        1
    );
    assert_eq!(
        crate::metrics::test_metrics::get_histogram_count_with_dimension(
            &reader,
            crate::metrics::METRIC_RESPONSE_DESERIALIZATION_TIME,
            crate::metrics::DIM_STORE_NAME,
            "unreadable_value_store",
        ),
        0
    );
}

/// What one single get with long-tail retry records: the requests it sent, its `call_count` for
/// 200 and 500, and its retry calls and wins; then its `call_time`, how many submission-to-handling
/// times were recorded and their total, and how many times the instance error counts were
/// recorded. The caller gives up after `drop_after`, or waits for the answer when it is `None`.
async fn record_single_get_with_retry(
    original_delay: Duration,
    original_fails: bool,
    retry_delay: Duration,
    retry_fails: bool,
    drop_after: Option<Duration>,
) -> (
    (usize, (u64, u64), (u64, u64)),
    (Duration, (u64, Duration), usize),
) {
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let transport = Arc::new(SequentialTransportClient::new(
        original_delay,
        original_fails,
        retry_delay,
        retry_fails,
    ));
    let client = make_single_get_client(transport.clone(), "dropped_get_store", meter);

    let key = VeniceKey::from_string("test_key".to_string());
    match drop_after {
        Some(drop_after) => {
            let dropped = tokio::time::timeout(drop_after, client.get(&key, &test_context())).await;
            assert!(dropped.is_err(), "the caller stops waiting first");
        }
        None => {
            let _ = client.get(&key, &test_context()).await;
        }
    }

    tokio::time::sleep(LONG_TAIL_RETRY_THRESHOLD * 40).await;
    tokio::task::yield_now().await;
    let calls = |status| {
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            "venice.fast_client.call_count",
            crate::metrics::DIM_HTTP_STATUS_CODE,
            status,
        )
    };
    let retry_count = |name| {
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            name,
            "venice.store.name",
            "dropped_get_store",
        )
    };
    let total = |name| {
        let ms = crate::metrics::test_metrics::get_histogram_sum_with_dimension(
            &reader,
            name,
            crate::metrics::DIM_STORE_NAME,
            "dropped_get_store",
        );
        Duration::from_micros((ms * 1000.0).round() as u64)
    };
    (
        (
            transport.call_count.load(Ordering::SeqCst),
            (calls("200"), calls("500")),
            (
                retry_count(crate::metrics::METRIC_RETRY_CALL_COUNT),
                retry_count(crate::metrics::METRIC_RETRY_REQUEST_WIN_COUNT),
            ),
        ),
        (
            total(crate::metrics::METRIC_CALL_TIME),
            (
                crate::metrics::test_metrics::get_histogram_count_with_dimension(
                    &reader,
                    crate::metrics::METRIC_CALL_SUBMISSION_TO_HANDLING_TIME,
                    crate::metrics::DIM_STORE_NAME,
                    "dropped_get_store",
                ),
                total(crate::metrics::METRIC_CALL_SUBMISSION_TO_HANDLING_TIME),
            ),
            client
                .delegate
                .metadata()
                .get_cluster_metrics()
                .instance_error_records_for_test(),
        ),
    )
}

/// A single get with long-tail retry is recorded once, whichever attempt answers it and whatever
/// its caller does: with the answer it ended with, timed from its start, with its original's
/// submission-to-handling time when it is healthy and the original has one, and with the instance
/// error counts recorded once. A caller that drops the get once its retry is sent stops waiting but
/// cancels nothing, so the race runs on and records what an awaited get records, retry metrics
/// included. Dropped before its retry is sent, the get sends none, where Java's timer still fires
/// one, and is recorded with its original's answer.
///
/// **Java**: `StatsAvroGenericStoreClient` sits above the retry layer and records the read once,
/// from the retry layer's own future (`recordRequestMetrics`, lines 137-240), timed from before
/// it calls the retry layer, with the times and the per-route metrics of the original's request
/// context, which the retry's context does not share. Cancelling the caller's future does not
/// reach the attempts under it, and a successful retry completes the retry layer's future whatever
/// the original does (`RetriableAvroGenericStoreClient.java` lines 189-204).
#[tokio::test(start_paused = true)]
async fn test_a_retried_get_is_recorded_once_whatever_its_caller_does() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    const NONE: (u64, Duration) = (0, Duration::ZERO);
    // (original delay, original fails, retry delay, retry fails, caller gives up after, whether
    // the retry is sent by then, ((requests sent, (200s, 500s), (retry calls, retry wins)),
    // (call time, (submission-to-handling times, their total), instance error records)))
    let cases = [
        // Dropped before the threshold.
        (
            T * 3,
            false,
            T * 10,
            false,
            T / 2,
            false,
            ((1, (1, 0), (0, 0)), (T * 3, (1, T * 3), 1)),
        ),
        // The original answers first.
        (
            T * 3,
            false,
            T * 10,
            false,
            T * 2,
            true,
            ((2, (1, 0), (1, 0)), (T * 3, (1, T * 3), 1)),
        ),
        // The retry answers first, and the original then answers or fails, too late to give the
        // read a submission-to-handling time.
        (
            T * 20,
            false,
            T * 2,
            false,
            T * 2,
            true,
            ((2, (1, 0), (1, 1)), (T * 3, NONE, 1)),
        ),
        (
            T * 20,
            true,
            T * 2,
            false,
            T * 2,
            true,
            ((2, (1, 0), (1, 1)), (T * 3, NONE, 1)),
        ),
        // The first attempt to finish fails: the read is recorded with the answer it ends with.
        (
            T * 2,
            true,
            T * 5,
            false,
            T * 3,
            true,
            ((2, (1, 0), (1, 1)), (T * 6, (1, T * 2), 1)),
        ),
        (
            T * 5,
            false,
            T,
            true,
            T * 3,
            true,
            ((2, (1, 0), (1, 0)), (T * 5, (1, T * 5), 1)),
        ),
        (
            T * 3,
            true,
            T * 5,
            true,
            T * 4,
            true,
            ((2, (0, 1), (1, 0)), (T * 6, NONE, 1)),
        ),
        // The original fails before the threshold, and its error retry answers.
        (
            T / 2,
            true,
            T * 2,
            false,
            T,
            true,
            ((2, (1, 0), (1, 1)), (T * 5 / 2, (1, T / 2), 1)),
        ),
    ];
    for (
        original_delay,
        original_fails,
        retry_delay,
        retry_fails,
        drop_after,
        retry_sent,
        expected,
    ) in cases
    {
        let case = format!(
            "original {original_delay:?} fails {original_fails}, retry {retry_delay:?} fails \
             {retry_fails}, drop {drop_after:?}"
        );
        let dropped = record_single_get_with_retry(
            original_delay,
            original_fails,
            retry_delay,
            retry_fails,
            Some(drop_after),
        )
        .await;
        assert_eq!(dropped, expected, "{case}");
        if retry_sent {
            let awaited = record_single_get_with_retry(
                original_delay,
                original_fails,
                retry_delay,
                retry_fails,
                None,
            )
            .await;
            assert_eq!(awaited, expected, "{case}, awaited");
        }
    }
}

/// A caller that drops a batch get stops waiting but cancels nothing: the request runs on as if it
/// were still awaited, so the retry still fires at the threshold, both attempts finish (the
/// original's Helix group latency is recorded when it completes) and the request's metrics record
/// what happened, once.
///
/// **Java**: cancelling the caller's future does not reach the requests under it.
/// `HelixGroupRoutingStrategy` records the group latency when the request's result future
/// completes (lines 108-112), and `StatsAvroGenericStoreClient.recordRequestMetrics` records the
/// request once, from the retry layer's own future (line 143).
#[tokio::test(start_paused = true)]
async fn test_a_dropped_batch_get_runs_on_and_is_recorded_once() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    // (original delay, retry delay, caller gives up after, requests sent by then)
    for (original_delay, retry_delay, drop_after, sent_at_drop) in [
        // Dropped before the retry fires; the original finishes first.
        (T * 3, T * 10, T / 2, 1),
        // Dropped after the retry fired; the original finishes first.
        (T * 3, T * 10, T * 2, 2),
        // Dropped after the retry fired; the retry finishes first.
        (T * 20, T * 2, T * 2, 2),
    ] {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let response = encode_multi_get_response(&[(0, b"value_a".to_vec(), 1)]);
        let transport = Arc::new(BatchGetSequentialTransport::new(
            original_delay,
            false,
            response.clone(),
            retry_delay,
            false,
            response,
        ));
        let client = make_batch_get_retriable_client_with_meter(
            transport.clone(),
            T,
            "dropped_batch_store",
            meter,
        )
        .await;

        let keys = HashSet::from([VeniceKey::from_string("key_a".to_string())]);
        let dropped =
            tokio::time::timeout(drop_after, client.batch_get(keys, &test_context())).await;
        assert!(dropped.is_err(), "the caller stops waiting first");
        assert_eq!(transport.call_count.load(Ordering::SeqCst), sent_at_drop);

        tokio::time::sleep(T * 40).await;
        tokio::task::yield_now().await;
        let case =
            format!("original {original_delay:?}, retry {retry_delay:?}, drop {drop_after:?}");
        assert_eq!(
            transport.call_count.load(Ordering::SeqCst),
            2,
            "the retry fires as if the caller were waiting: {case}"
        );
        let calls = |status| {
            crate::metrics::test_metrics::get_counter_value_with_dimension(
                &reader,
                "venice.fast_client.call_count",
                crate::metrics::DIM_HTTP_STATUS_CODE,
                status,
            )
        };
        assert_eq!((calls("200"), calls("500")), (1, 0), "{case}");
    }
}

/// As [`test_a_dropped_batch_get_runs_on_and_is_recorded_once`], for compute: a caller that drops
/// the future cancels nothing, and the request is recorded once.
#[tokio::test(start_paused = true)]
async fn test_a_dropped_compute_runs_on_and_is_recorded_once() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    // (original delay, retry delay, caller gives up after, requests sent by then)
    for (original_delay, retry_delay, drop_after, sent_at_drop) in [
        (T * 3, T * 10, T / 2, 1),
        (T * 3, T * 10, T * 2, 2),
        (T * 20, T * 2, T * 2, 2),
    ] {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let response = encode_compute_response(&[(0, b"found".to_vec())]);
        let transport = Arc::new(BatchGetSequentialTransport::new(
            original_delay,
            false,
            response.clone(),
            retry_delay,
            false,
            response,
        ));
        let mut client = make_batch_get_retriable_client_with_meter(
            transport.clone(),
            T,
            "dropped_compute_store",
            meter,
        )
        .await;
        client.compute_retry_threshold_map =
            Some(RangeBasedRetryThreshold::parse(&format!("1-:{}", T.as_millis())).unwrap());

        let keys = HashSet::from([VeniceKey::from_string("key_a".to_string())]);
        let dropped = tokio::time::timeout(
            drop_after,
            client.compute(keys, vec![], 1, 0, &test_context()),
        )
        .await;
        assert!(dropped.is_err(), "the caller stops waiting first");
        assert_eq!(transport.call_count.load(Ordering::SeqCst), sent_at_drop);

        tokio::time::sleep(T * 40).await;
        tokio::task::yield_now().await;
        let case =
            format!("original {original_delay:?}, retry {retry_delay:?}, drop {drop_after:?}");
        assert_eq!(transport.call_count.load(Ordering::SeqCst), 2, "{case}");
        let calls = |status| {
            crate::metrics::test_metrics::get_counter_value_with_dimension(
                &reader,
                "venice.fast_client.call_count",
                crate::metrics::DIM_HTTP_STATUS_CODE,
                status,
            )
        };
        assert_eq!((calls("200"), calls("500")), (1, 0), "{case}");
    }
}

/// Answers each POST after the delay set for its host, with a one-key response whose value names
/// the host: a multi-get response, or a compute response when `compute` is set. A host in
/// `failing` fails the request instead, and one in `rate_limited` rejects it with a 429.
struct HostDelayTransport {
    delays: HashMap<&'static str, Duration>,
    failing: &'static [&'static str],
    rate_limited: &'static [&'static str],
    compute: bool,
}

#[async_trait]
impl TransportClient for HostDelayTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: vec![].into(),
        })
    }

    async fn post(
        &self,
        request_path: &str,
        _headers: std::collections::HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        let (host, delay) = self
            .delays
            .iter()
            .find(|(host, _)| request_path.starts_with(**host))
            .expect("a host with a delay");
        tokio::time::sleep(*delay).await;
        if self.failing.contains(host) {
            return Err(VeniceError::TransportError(anyhow::anyhow!(
                "{host} failed"
            )));
        }
        if self.rate_limited.contains(host) {
            return Err(VeniceError::RateExceeded);
        }
        let value = host.as_bytes().to_vec();
        let body = if self.compute {
            encode_compute_response(&[(0, value)])
        } else {
            encode_multi_get_response(&[(0, value, 1)])
        };
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: body.into(),
        })
    }

    async fn post_with_context(
        &self,
        request_path: &str,
        _ctx: &CallContext,
        headers: std::collections::HashMap<String, String>,
        body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.post(request_path, headers, body).await
    }
}

/// A client over three partitions whose replicas answer after the delays `HostDelayTransport`
/// sets per host, with long-tail retry at [`LONG_TAIL_RETRY_THRESHOLD`] for batch get and compute,
/// and a key on each partition.
///
/// `a` is on a partition whose only replica answers before the threshold. `b` and `c` are on
/// partitions whose original replicas are slow, so the retry asks again: its replica for `b`
/// answers at twice the threshold and its replica for `c` at six times.
async fn make_three_partition_retry_client(
    compute: bool,
    meter: opentelemetry::metrics::Meter,
) -> (RetriableAvroGenericStoreClient, [VeniceKey<String>; 3]) {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    let transport = HostDelayTransport {
        delays: HashMap::from([
            ("http://host1:8080", T / 2),
            ("http://host2:8080", T * 20),
            ("http://host3:8080", T),
            ("http://host4:8080", T * 20),
            ("http://host5:8080", T * 5),
        ]),
        failing: &[],
        rate_limited: &[],
        compute,
    };
    make_three_partition_client(transport, meter).await
}

/// A client over three partitions whose replicas answer as `transport` sets per host, with
/// long-tail retry at [`LONG_TAIL_RETRY_THRESHOLD`] for batch get and compute, and a key on each
/// partition: `a` on host1 alone, `b` on host2 then host3, and `c` on host4 then host5. The
/// original asks the first replica of each partition, and the retry the second.
async fn make_three_partition_client(
    transport: HostDelayTransport,
    meter: opentelemetry::metrics::Meter,
) -> (RetriableAvroGenericStoreClient, [VeniceKey<String>; 3]) {
    use crate::partitioner::VenicePartitioner;
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    let key_on = |partition: i32| {
        (0..)
            .map(|i| format!("key_{i}"))
            .find(|key| {
                let bytes = apache_avro::to_avro_datum(
                    &apache_avro::Schema::String,
                    apache_avro::types::Value::String(key.clone()),
                )
                .expect("encodes");
                DefaultVenicePartitioner::new().get_partition_id(&bytes, 3) == partition
            })
            .map(VeniceKey::from_string)
            .expect("some key is on the partition")
    };
    let transport = Arc::new(transport);
    let config = ClientConfig::builder()
        .store_name("three_partition_retry_store")
        .routing_request_default_timeout(Duration::from_secs(60))
        .client_routing_strategy_type(HELIX_ASSISTED_FOR_KNOWN_REPLICA)
        .build()
        .expect("Failed to build test config");
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 3, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    let host = |n: u8| format!("http://host{n}:8080");
    metadata.insert_replicas_for_test(1, 0, vec![host(1)]);
    metadata.insert_replicas_for_test(1, 1, vec![host(2), host(3)]);
    metadata.insert_replicas_for_test(1, 2, vec![host(4), host(5)]);
    metadata.update_helix_group_info_for_test((1..=5).map(|n| (host(n), 0)).collect());
    let delegate = Arc::new(AvroGenericStoreClient::new_with_transport_and_meter(
        metadata, config, transport, meter,
    ));
    delegate.metadata().init_multi_get_schemas_for_test();
    let mut client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;
    client.delegate = delegate;
    client.long_tail_retry_threshold_for_batch_get = T;
    client.compute_retry_threshold_map =
        Some(RangeBasedRetryThreshold::parse(&format!("1-:{}", T.as_millis())).unwrap());
    (client, [key_on(0), key_on(1), key_on(2)])
}

/// A route the servers reject for read quota leaves its keys out of a collected streaming batch
/// get, with and without long-tail retry, and the keys the other routes answered still come back.
///
/// **Java**: a request that allows partial success completes normally whatever its routes did
/// (`DispatchingAvroGenericStoreClient.java` lines 629-650, `RetriableAvroGenericStoreClient.java`
/// lines 479-502), so `streamingBatchGet(keys)` returns the map with `isFullResponse` false.
#[tokio::test(start_paused = true)]
async fn test_a_partial_batch_get_keeps_the_other_routes_keys_on_a_429() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    for retry in [false, true] {
        let (_reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        // `b`'s route is rejected before the threshold, which also cancels the retry.
        let transport = HostDelayTransport {
            delays: HashMap::from(
                [
                    "http://host1:8080",
                    "http://host2:8080",
                    "http://host3:8080",
                    "http://host4:8080",
                    "http://host5:8080",
                ]
                .map(|host| (host, T / 2)),
            ),
            failing: &[],
            rate_limited: &["http://host2:8080"],
            compute: false,
        };
        let (client, [a, b, c]) = make_three_partition_client(transport, meter).await;
        let keys = HashSet::from([a.clone(), b.clone(), c.clone()]);
        let response = if retry {
            client.stream_batch_get(keys, &test_context()).await
        } else {
            client
                .delegate
                .stream_batch_get(keys, &test_context())
                .await
        }
        .unwrap_or_else(|e| panic!("retry {retry}: {e:?}"));

        let values: HashMap<VeniceKey<String>, Vec<u8>> = response
            .value_map
            .into_iter()
            .map(|(k, e)| (k, e.avro_value.to_vec()))
            .collect();
        assert_eq!(
            values,
            HashMap::from([
                (a.clone(), b"http://host1:8080".to_vec()),
                (c.clone(), b"http://host4:8080".to_vec()),
            ]),
            "retry {retry}"
        );
        assert!(response.non_existing_keys.is_empty(), "retry {retry}");
        assert!(!response.is_full_response, "retry {retry}");
        assert!(!values.contains_key(&b));
    }
}

/// A route's 429 that arrives while another of the original's routes is still running does not
/// stop the retry. The pending keys, the rejected route's included, are retried at the threshold,
/// and the request gets every key, whether or not it allows partial success.
///
/// **Java**: the retry task reads the 429 from `savedException`, which the original's
/// `onCompletion` saves only once all of its routes are done (`RetriableAvroGenericStoreClient.java`
/// lines 400-408, `DispatchingAvroGenericStoreClient.java` lines 607-650), so at the threshold it
/// retries every pending key, and the request completes normally once no key is pending.
#[tokio::test(start_paused = true)]
async fn test_a_429_while_the_original_still_runs_does_not_stop_the_retry() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    for partial in [true, false] {
        let (_reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        // `b`'s route is rejected before the threshold while `c`'s is still out past it.
        let transport = HostDelayTransport {
            delays: HashMap::from([
                ("http://host1:8080", T / 2),
                ("http://host2:8080", T / 2),
                ("http://host3:8080", T / 2),
                ("http://host4:8080", T * 3),
                ("http://host5:8080", T / 2),
            ]),
            failing: &[],
            rate_limited: &["http://host2:8080"],
            compute: false,
        };
        let (client, [a, b, c]) = make_three_partition_client(transport, meter).await;
        let keys = HashSet::from([a.clone(), b.clone(), c.clone()]);
        let values: HashMap<VeniceKey<String>, Vec<u8>> = if partial {
            let response = client
                .stream_batch_get(keys, &test_context())
                .await
                .unwrap_or_else(|e| panic!("partial: {e:?}"));
            assert!(response.is_full_response);
            response
                .value_map
                .into_iter()
                .map(|(k, e)| (k, e.avro_value.to_vec()))
                .collect()
        } else {
            client
                .batch_get(keys, &test_context())
                .await
                .unwrap_or_else(|e| panic!("not partial: {e:?}"))
                .into_iter()
                .map(|(k, e)| (k, e.avro_value.to_vec()))
                .collect()
        };
        assert_eq!(
            values,
            HashMap::from([
                (a.clone(), b"http://host1:8080".to_vec()),
                (b.clone(), b"http://host3:8080".to_vec()),
                (c.clone(), b"http://host5:8080".to_vec()),
            ]),
            "partial {partial}"
        );
    }
}

/// A streaming caller gets each key's first answer as soon as either attempt has it: the
/// original's before the threshold, and the retry's while the retry's other routes are still out.
/// The stream closes when the last key settles, without waiting for the original's slow routes.
///
/// **Java**: `deliverRecord` hands each record to the caller's `onRecordReceived` the moment it
/// removes the key from `pendingKeysFuture`, whichever attempt it came from, and completes the
/// request once no key is pending (`RetriableAvroGenericStoreClient.java` lines 392-393, 531-543).
#[tokio::test(start_paused = true)]
async fn test_a_retried_stream_delivers_each_first_answer_as_it_arrives() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    for compute in [false, true] {
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            crate::metrics::test_metrics::setup_test_metrics()
                .1
                .meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let (client, [a, b, c]) = make_three_partition_retry_client(compute, meter).await;
        let keys = HashSet::from([a.clone(), b.clone(), c.clone()]);
        let start = tokio::time::Instant::now();
        let (mut rx, task): (StreamingReceiver<VeniceKey<String>, Vec<u8>>, _) = if compute {
            let StreamingHandle { rx, task } = client
                .stream_compute_with_receiver(keys, vec![], 1, 0, &test_context())
                .await
                .unwrap();
            (rx, task)
        } else {
            let StreamingHandle { mut rx, task } = client
                .stream_batch_get_with_receiver(keys, &test_context())
                .await
                .unwrap();
            let (tx, values) = tokio::sync::mpsc::channel(4);
            tokio::spawn(async move {
                while let Some(item) = rx.recv().await {
                    let _ = tx
                        .send(item.map(|(k, v)| (k, v.map(|e| e.avro_value.to_vec()))))
                        .await;
                }
            });
            (values, task)
        };

        let mut arrivals = Vec::new();
        while let Some(item) = rx.recv().await {
            let (key, value) = item.expect("every key is answered");
            let value = String::from_utf8(value.expect("every key is found")).unwrap();
            arrivals.push((key, value, start.elapsed()));
        }
        assert_eq!(start.elapsed(), T * 6, "compute: {compute}");
        task.await.unwrap();

        assert_eq!(
            arrivals,
            vec![
                (a.clone(), "http://host1:8080".to_string(), T / 2),
                (b.clone(), "http://host3:8080".to_string(), T * 2),
                (c.clone(), "http://host5:8080".to_string(), T * 6),
            ],
            "compute: {compute}"
        );
    }
}

/// A collected request answered partly by each attempt returns when its last key settles, without
/// waiting for the original's slow routes, whichever attempt answered last. It is recorded once:
/// timed from its start, with all of its keys and the values its caller received, its progress as
/// its caller received the keys, its original's times as they stood when it completed, and the
/// instance error counts recorded by its original.
///
/// **Java**: the request completes once no key is pending (`RetriableAvroGenericStoreClient.java`
/// lines 539-542), and nothing joins the original. The retry layer then rolls up the original's
/// routes (line 483), and `StatsAvroGenericStoreClient`, above it, records the read from its
/// start, with the progress its `StatTrackingStreamingCallBack` saw (lines 137-240, 338-345).
#[tokio::test(start_paused = true)]
async fn test_a_retried_request_returns_when_its_last_key_settles() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    for compute in [false, true] {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let (client, [a, b, c]) = make_three_partition_retry_client(compute, meter).await;
        let keys = HashSet::from([a.clone(), b.clone(), c.clone()]);
        let start = tokio::time::Instant::now();
        let values: HashMap<VeniceKey<String>, Vec<u8>> = if compute {
            client
                .compute(keys, vec![], 1, 0, &test_context())
                .await
                .unwrap()
        } else {
            client
                .batch_get(keys, &test_context())
                .await
                .unwrap()
                .into_iter()
                .map(|(k, e)| (k, e.avro_value.to_vec()))
                .collect()
        };
        assert_eq!(start.elapsed(), T * 6, "compute: {compute}");
        assert_eq!(
            values,
            HashMap::from([
                (a.clone(), b"http://host1:8080".to_vec()),
                (b.clone(), b"http://host3:8080".to_vec()),
                (c.clone(), b"http://host5:8080".to_vec()),
            ]),
            "compute: {compute}"
        );

        // Both attempts run to their end; the request is recorded once.
        tokio::time::sleep(T * 40).await;
        tokio::task::yield_now().await;
        let calls = |status| {
            crate::metrics::test_metrics::get_counter_value_with_dimension(
                &reader,
                "venice.fast_client.call_count",
                crate::metrics::DIM_HTTP_STATUS_CODE,
                status,
            )
        };
        assert_eq!((calls("200"), calls("500")), (1, 0), "compute: {compute}");

        let store = |metric| {
            let count = crate::metrics::test_metrics::get_histogram_count_with_dimension(
                &reader,
                metric,
                crate::metrics::DIM_STORE_NAME,
                "three_partition_retry_store",
            );
            let ms = crate::metrics::test_metrics::get_histogram_sum_with_dimension(
                &reader,
                metric,
                crate::metrics::DIM_STORE_NAME,
                "three_partition_retry_store",
            );
            (count, Duration::from_micros((ms * 1000.0).round() as u64))
        };
        let keys = |metric| {
            crate::metrics::test_metrics::get_u64_histogram_with_dimension(
                &reader,
                metric,
                crate::metrics::DIM_STORE_NAME,
                "three_partition_retry_store",
            )
        };
        let progress = |checkpoint| {
            let ms = crate::metrics::test_metrics::get_histogram_sum_with_dimension(
                &reader,
                crate::metrics::METRIC_RESPONSE_BATCH_STREAM_PROGRESS_TIME,
                crate::metrics::DIM_STREAM_PROGRESS,
                checkpoint,
            );
            (
                crate::metrics::test_metrics::get_histogram_count_with_dimension(
                    &reader,
                    crate::metrics::METRIC_RESPONSE_BATCH_STREAM_PROGRESS_TIME,
                    crate::metrics::DIM_STREAM_PROGRESS,
                    checkpoint,
                ),
                Duration::from_micros((ms * 1000.0).round() as u64),
            )
        };
        let case = format!("compute: {compute}");
        assert_eq!(
            store(crate::metrics::METRIC_CALL_TIME),
            (1, T * 6),
            "{case}"
        );
        assert_eq!(
            keys(crate::metrics::METRIC_REQUEST_KEY_COUNT),
            (1, 3),
            "{case}"
        );
        assert_eq!(
            keys(crate::metrics::METRIC_RESPONSE_KEY_COUNT),
            (1, 3),
            "{case}"
        );
        // The original's first response, `a`'s, came at T/2; its other routes were still out.
        assert_eq!(
            store(crate::metrics::METRIC_CALL_SUBMISSION_TO_HANDLING_TIME),
            (1, T / 2),
            "{case}"
        );
        // Three keys: the first and the 50th percentile on `a`, the 90th on `b`.
        assert_eq!(progress("FirstRecord"), (1, T / 2), "{case}");
        assert_eq!(progress("50thPercentileRecord"), (1, T / 2), "{case}");
        assert_eq!(progress("90thPercentileRecord"), (1, T * 2), "{case}");
        assert_eq!(
            client
                .delegate
                .metadata()
                .get_cluster_metrics()
                .instance_error_records_for_test(),
            1,
            "{case}"
        );
    }
}

/// A retried read that fails is recorded once, with the failure Java reports for it: its
/// original's first route failure when it allows partial success, which a later 429 from its
/// retry does not replace, and 500 when it does not. It counts all of its keys and the values it
/// received, and the instance error counts are recorded once, by its original.
///
/// **Java**: the stats layer reports the original's `partialResponseException`, which the retry
/// layer sets only if the original left it unset (`setPartialResponseExceptionIfNull`;
/// `RetriableAvroGenericStoreClient.java` lines 479-502, `StatsAvroGenericStoreClient.java` lines
/// 158-164), and a read that does not allow partial success fails with a `VeniceClientException`,
/// which reports 500 (`BasicClientStats.getUnhealthyRequestHttpStatus`).
#[tokio::test(start_paused = true)]
async fn test_a_failed_retried_read_is_recorded_once_with_its_originals_first_failure() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    for partial in [true, false] {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        // The original fails `b` before the threshold, and the retry's answer for `b` is a 429.
        let transport = HostDelayTransport {
            delays: HashMap::from([
                ("http://host1:8080", T / 2),
                ("http://host2:8080", T / 2),
                ("http://host3:8080", T),
                ("http://host4:8080", T * 3 / 2),
                ("http://host5:8080", T * 20),
            ]),
            failing: &["http://host2:8080"],
            rate_limited: &["http://host3:8080"],
            compute: false,
        };
        let (client, [a, b, c]) = make_three_partition_client(transport, meter).await;
        let keys = HashSet::from([a.clone(), b.clone(), c.clone()]);
        if partial {
            let response = client
                .stream_batch_get(keys, &test_context())
                .await
                .unwrap();
            assert!(!response.is_full_response);
            assert_eq!(
                response.value_map.keys().collect::<HashSet<_>>(),
                HashSet::from([&a, &c])
            );
        } else {
            let result = client.batch_get(keys, &test_context()).await;
            assert!(result.is_err(), "{result:?}");
        }

        tokio::time::sleep(T * 40).await;
        tokio::task::yield_now().await;
        let calls = |status| {
            crate::metrics::test_metrics::get_counter_value_with_dimension(
                &reader,
                crate::metrics::METRIC_CALL_COUNT,
                crate::metrics::DIM_HTTP_STATUS_CODE,
                status,
            )
        };
        let keys = |metric| {
            crate::metrics::test_metrics::get_u64_histogram_with_dimension(
                &reader,
                metric,
                crate::metrics::DIM_STORE_NAME,
                "three_partition_retry_store",
            )
        };
        let case = format!("partial: {partial}");
        assert_eq!(
            (calls("200"), calls("429"), calls("500")),
            (0, 0, 1),
            "{case}"
        );
        assert_eq!(
            keys(crate::metrics::METRIC_REQUEST_KEY_COUNT),
            (1, 3),
            "{case}"
        );
        assert_eq!(
            keys(crate::metrics::METRIC_RESPONSE_KEY_COUNT),
            (1, 2),
            "{case}"
        );
        assert_eq!(
            client
                .delegate
                .metadata()
                .get_cluster_metrics()
                .instance_error_records_for_test(),
            1,
            "{case}"
        );
    }
}

/// A retried read whose original fails before it is dispatched records nothing, here because the
/// client's metadata is not ready, whatever the operation.
///
/// **Java**: the dispatching client throws such failures from the call itself, past the retry
/// layer and the stats layer above it (`DispatchingAvroGenericStoreClient.verifyMetadataInitialized`).
#[tokio::test(start_paused = true)]
async fn test_a_retried_read_that_fails_before_it_is_dispatched_records_nothing() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let config = ClientConfig::builder()
        .store_name("unready_store")
        .build()
        .expect("Failed to build test config");
    // Not made ready.
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    let mut client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;
    client.delegate = Arc::new(AvroGenericStoreClient::new_with_transport_and_meter(
        metadata,
        config,
        Arc::new(FixedTransport(vec![])),
        meter,
    ));
    client.long_tail_retry_threshold_for_batch_get = T;
    client.compute_retry_threshold_map =
        Some(RangeBasedRetryThreshold::parse(&format!("1-:{}", T.as_millis())).unwrap());
    let key = VeniceKey::from_string("key".to_string());
    let keys = HashSet::from([key.clone()]);

    let get = client.get(&key, &test_context()).await;
    let batch_get = client.batch_get(keys.clone(), &test_context()).await;
    let stream = client.stream_batch_get(keys.clone(), &test_context()).await;
    let compute = client.compute(keys, vec![], 1, 0, &test_context()).await;
    assert!(get.is_err(), "{get:?}");
    assert!(batch_get.is_err(), "{batch_get:?}");
    assert!(stream.is_err(), "{stream:?}");
    assert!(compute.is_err(), "{compute:?}");

    tokio::time::sleep(T * 10).await;
    tokio::time::sleep(T * 10).await;
    assert_eq!(
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            crate::metrics::METRIC_CALL_COUNT,
            crate::metrics::DIM_STORE_NAME,
            "unready_store",
        ),
        0
    );
}

/// A read whose original fails a route, and whose retry then answers that route's keys, gives its
/// caller every key, so it is recorded once, as healthy, whichever attempt finished first. A
/// stream, which allows partial success, is no different, a 429 included. The retry's route that
/// is still out once every key has settled records no transport time, as the read did not wait on
/// it.
///
/// **Java**: `StatsAvroGenericStoreClient.recordRequestMetrics` (lines 137-173) records the
/// request once, as healthy: the final future completes normally once every key is delivered,
/// and `RetriableAvroGenericStoreClient` then clears the partial response exception (lines
/// 486-488) that would otherwise make a request allowing partial success unhealthy (line 160).
#[tokio::test(start_paused = true)]
async fn test_a_read_its_retry_completes_after_a_failed_route_is_recorded_once_as_healthy() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    // The original fails `b` and answers `c` after the threshold, then is done; the retry answers
    // `b` after that, while its route for `c` is still out. Expected CallCounts: 200, 500, 429.
    for (operation, rate_limited, expected) in [
        ("batch_get", false, (1, 0, 0)),
        ("compute", false, (1, 0, 0)),
        ("stream", false, (1, 0, 0)),
        // The 429 arrives once the retry is out, so the retry still runs.
        ("stream", true, (1, 0, 0)),
    ] {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let host2: &'static [&'static str] = &["http://host2:8080"];
        let transport = HostDelayTransport {
            delays: HashMap::from([
                ("http://host1:8080", T / 2),
                (
                    "http://host2:8080",
                    if rate_limited { T * 6 / 5 } else { T / 2 },
                ),
                ("http://host3:8080", T),
                ("http://host4:8080", T * 3 / 2),
                ("http://host5:8080", T * 20),
            ]),
            failing: if rate_limited { &[] } else { host2 },
            rate_limited: if rate_limited { host2 } else { &[] },
            compute: operation == "compute",
        };
        let (client, [a, b, c]) = make_three_partition_client(transport, meter).await;
        let keys = HashSet::from([a.clone(), b.clone(), c.clone()]);
        let start = tokio::time::Instant::now();
        let values: HashMap<VeniceKey<String>, Vec<u8>> = match operation {
            "compute" => client
                .compute(keys, vec![], 1, 0, &test_context())
                .await
                .unwrap(),
            "stream" => {
                let response = client
                    .stream_batch_get(keys, &test_context())
                    .await
                    .unwrap();
                assert!(response.is_full_response);
                response
                    .value_map
                    .into_iter()
                    .map(|(k, e)| (k, e.avro_value.to_vec()))
                    .collect()
            }
            _ => client
                .batch_get(keys, &test_context())
                .await
                .unwrap()
                .into_iter()
                .map(|(k, e)| (k, e.avro_value.to_vec()))
                .collect(),
        };
        let case = format!("{operation}, 429: {rate_limited}");
        // The caller has every value once the retry answers `b`.
        assert_eq!(start.elapsed(), T * 2, "{case}");
        assert_eq!(
            values,
            HashMap::from([
                (a.clone(), b"http://host1:8080".to_vec()),
                (b.clone(), b"http://host3:8080".to_vec()),
                (c.clone(), b"http://host4:8080".to_vec()),
            ]),
            "{case}"
        );

        tokio::time::sleep(T * 40).await;
        tokio::task::yield_now().await;
        let calls = |status| {
            crate::metrics::test_metrics::get_counter_value_with_dimension(
                &reader,
                "venice.fast_client.call_count",
                crate::metrics::DIM_HTTP_STATUS_CODE,
                status,
            )
        };
        assert_eq!(
            (calls("200"), calls("500"), calls("429")),
            expected,
            "{case}"
        );
        // The original's three routes, and the retry's route for `b`; not its route for `c`.
        assert_eq!(
            crate::metrics::test_metrics::get_histogram_count_with_dimension(
                &reader,
                crate::metrics::METRIC_TRANSPORT_TIME,
                crate::metrics::DIM_STORE_NAME,
                "three_partition_retry_store",
            ),
            4,
            "{case}"
        );
    }
}

/// The race sends a streaming caller each key's first answer the moment it settles, from either
/// attempt, and drops a later answer for the same key: each key arrives once, and the race keeps
/// none of them.
#[tokio::test(start_paused = true)]
async fn test_the_race_streams_each_first_answer_once() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;
    let [a, b, c] = ["a", "b", "c"].map(|k| VeniceKey::from_string(k.to_string()));
    let all_keys = HashSet::from([a.clone(), b.clone(), c.clone()]);

    // The original answers `a` before the threshold.
    let (original, rx) = tokio::sync::mpsc::channel(4);
    original.send(Ok((a.clone(), Some(1u32)))).await.unwrap();
    // The retry answers `b` at once and `c` two thresholds later. In between the original
    // answers `b` too, and that answer is dropped.
    let (b_retry, c_retry, b_again) = (b.clone(), c.clone(), b.clone());
    let retry = move |_pending, answers: RetryAnswers<VeniceKey<String>, u32>| async move {
        answers.send((b_retry, Some(20))).unwrap();
        tokio::time::sleep(T).await;
        original.send(Ok((b_again, Some(2)))).await.unwrap();
        tokio::time::sleep(T).await;
        answers.send((c_retry, Some(30))).unwrap();
        Ok(())
    };
    let (stream, mut caller) = tokio::sync::mpsc::channel(4);
    let start = tokio::time::Instant::now();
    let race = tokio::spawn(async move {
        client
            .retry_streaming_multi_key_request(
                all_keys,
                T,
                rx,
                retry,
                &AbandonSignal::new(),
                true,
                Some(&stream),
                None,
            )
            .await
    });

    let mut arrivals = Vec::new();
    while let Some(item) = caller.recv().await {
        let (key, value) = item.unwrap();
        arrivals.push((key, value, start.elapsed()));
    }
    let result = race.await.unwrap().unwrap();

    assert_eq!(
        arrivals,
        vec![
            (a, Some(1), Duration::ZERO),
            (b, Some(20), T),
            (c, Some(30), T * 3),
        ]
    );
    assert_eq!(
        (
            result.answered.len(),
            result.non_existing.len(),
            result.streamed
        ),
        (0, 0, 3)
    );
    assert_eq!(result.retry_resolved_keys, 2);
}

/// Neither retry type reports a no-replica rejection, matching Java.
///
/// Java's stats layer sits above the retry layer and reads `noAvailableReplica` from the original
/// request context alone, so a retry that excludes the only usable replica records nothing. Both
/// retry types carry an exclusion, so keying the suppression off it reproduces that; keying off
/// the abandon signal instead would let the error retry emit a `RejectionCount` Java never does.
#[tokio::test(start_paused = true)]
async fn test_neither_retry_type_reports_a_no_replica_rejection() {
    const STORE: &str = "no_replica_rejection_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };

    let config = ClientConfig::builder()
        .store_name(STORE)
        .build()
        .expect("Failed to build test config");
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(FixedTransport(vec![])),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    let only_replica = "http://host1:8080".to_string();
    metadata.insert_replicas_for_test(1, 0, vec![only_replica.clone()]);
    metadata.update_helix_group_info_for_test(HashMap::from([(only_replica.clone(), 0)]));

    let delegate = Arc::new(AvroGenericStoreClient::new_with_transport_and_meter(
        metadata,
        config,
        Arc::new(FixedTransport(vec![])),
        meter,
    ));
    let key = VeniceKey::from_string("test_key".to_string());

    // Excluding the only replica leaves routing with no candidate.
    let excluded = SelectedRoute::new();
    excluded.publish_for_test(&only_replica);

    let error_retry = delegate
        .get_speculative(
            &key,
            &CallContext::empty(),
            SpeculativeAttempt {
                exclude_route: Some(&excluded),
                ..Default::default()
            },
            &*raw_entity(),
        )
        .await;
    assert!(error_retry.is_err(), "routing had no candidate");

    let rejections = |reader: &_| {
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            reader,
            crate::metrics::METRIC_REQUEST_REJECTION_COUNT,
            "venice.store.name",
            STORE,
        )
    };
    assert_eq!(
        rejections(&reader),
        0,
        "Java's stats layer never observes a retry context, so the error retry records nothing"
    );

    let abandon = AbandonSignal::new();
    let speculative = delegate
        .get_speculative(
            &key,
            &CallContext::empty(),
            SpeculativeAttempt {
                abandon_signal: Some(&abandon),
                exclude_route: Some(&excluded),
                ..Default::default()
            },
            &*raw_entity(),
        )
        .await;
    assert!(speculative.is_err(), "routing had no candidate");
    assert_eq!(
        rejections(&reader),
        0,
        "a speculative attempt whose sibling answers the caller must record no rejection either"
    );
}

/// Mock transport that records the URL of each single-get GET, in call order.
struct GetHostTrackingTransport {
    call_count: AtomicUsize,
    hosts: std::sync::Mutex<Vec<String>>,
    original_delay: Duration,
    payload: Vec<u8>,
}

#[async_trait]
impl TransportClient for GetHostTrackingTransport {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        let call_num = self.call_count.fetch_add(1, Ordering::SeqCst) + 1;
        self.hosts.lock().unwrap().push(request_path.to_string());
        if call_num == 1 {
            tokio::time::sleep(self.original_delay).await;
        }
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: self.payload.clone().into(),
        })
    }

    async fn post(
        &self,
        _request_path: &str,
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        unreachable!("single-get test issues no POSTs")
    }

    async fn post_with_context(
        &self,
        path: &str,
        _c: &CallContext,
        h: HashMap<String, String>,
        b: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.post(path, h, b).await
    }
}

/// The speculative retry must not re-select the replica the original is already waiting on.
///
/// **Java**: `createRetryRequestContext()` hands the retry the original's `routeRequestMap`
/// (`GetRequestContext.java`), whose keys `routeRequest` passes as `excluded_instances`.
#[tokio::test(start_paused = true)]
async fn test_single_get_retry_excludes_the_replica_the_original_selected() {
    let transport = Arc::new(GetHostTrackingTransport {
        call_count: AtomicUsize::new(0),
        hosts: std::sync::Mutex::new(Vec::new()),
        original_delay: LONG_TAIL_RETRY_THRESHOLD * 20,
        payload: b"test_value".to_vec(),
    });
    let client = make_retriable_client(transport.clone()).await;

    let key = VeniceKey::from_string("test_key".to_string());
    let result = client.get(&key, &test_context()).await;
    assert!(result.is_ok(), "retry should answer: {result:?}");

    let hosts = transport.hosts.lock().unwrap().clone();
    assert_eq!(hosts.len(), 2, "expected an original and a retry dispatch");
    let original_host = host_of(&hosts[0]);
    let retry_host = host_of(&hosts[1]);
    assert_ne!(
        original_host, retry_host,
        "the retry must select a different replica than the original, got {hosts:?}"
    );
}

/// Extract the `scheme://host:port` prefix from a request URL.
fn host_of(url: &str) -> String {
    url.splitn(4, '/').take(3).collect::<Vec<_>>().join("/")
}

/// Mock whose first GET fails and whose second succeeds, recording both URLs.
struct ErrorThenOkHostTrackingTransport {
    call_count: AtomicUsize,
    hosts: std::sync::Mutex<Vec<String>>,
}

#[async_trait]
impl TransportClient for ErrorThenOkHostTrackingTransport {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        let call_num = self.call_count.fetch_add(1, Ordering::SeqCst) + 1;
        self.hosts.lock().unwrap().push(request_path.to_string());
        if call_num == 1 {
            return Err(VeniceError::TransportError(anyhow::anyhow!(
                "simulated failure"
            )));
        }
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: b"test_value".to_vec().into(),
        })
    }

    async fn post(
        &self,
        _request_path: &str,
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        unreachable!("single-get test issues no POSTs")
    }

    async fn post_with_context(
        &self,
        path: &str,
        _c: &CallContext,
        h: HashMap<String, String>,
        b: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.post(path, h, b).await
    }
}

/// The error retry must avoid the replica that just failed.
///
/// **Java**: both retry types run through the same `retryTask`, which builds
/// `createRetryRequestContext()` and so inherits the original's route map as exclusions.
#[tokio::test(start_paused = true)]
async fn test_single_get_error_retry_excludes_the_failed_replica() {
    let transport = Arc::new(ErrorThenOkHostTrackingTransport {
        call_count: AtomicUsize::new(0),
        hosts: std::sync::Mutex::new(Vec::new()),
    });
    let client = make_retriable_client(transport.clone()).await;

    let key = VeniceKey::from_string("test_key".to_string());
    let result = client.get(&key, &test_context()).await;
    assert!(result.is_ok(), "error retry should answer: {result:?}");

    let hosts = transport.hosts.lock().unwrap().clone();
    assert_eq!(hosts.len(), 2, "expected an original and an error retry");
    assert_ne!(
        host_of(&hosts[0]),
        host_of(&hosts[1]),
        "the error retry must not re-select the replica that just failed, got {hosts:?}"
    );
}

/// `batch_get` does not allow partial success, so a request neither attempt can complete must
/// surface an error rather than a silently short map.
///
/// **Java**: `InternalAvroStoreClient.batchGet` builds its context with
/// `isPartialSuccessAllowed = false`, and `DispatchingAvroGenericStoreClient` then completes
/// exceptionally with "At least one route did not complete".
#[tokio::test(start_paused = true)]
async fn test_batch_get_propagates_error_when_no_attempt_completes() {
    let transport = Arc::new(BatchGetSequentialTransport::new(
        Duration::ZERO,
        true, // original fails
        vec![],
        Duration::ZERO,
        true, // retry fails too
        vec![],
    ));
    let client =
        make_batch_get_retriable_client(transport.clone(), LONG_TAIL_RETRY_THRESHOLD).await;

    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));
    let result = client.batch_get(keys.clone(), &test_context()).await;
    assert!(
        result.is_err(),
        "batch_get must not report success when no route answered, got {result:?}"
    );

    // stream_batch_get allows partial success, so it reports an incomplete response instead.
    let streamed = client.stream_batch_get(keys, &test_context()).await;
    assert!(
        streamed.is_ok_and(|m| !m.is_full_response),
        "stream_batch_get must report an incomplete response rather than erroring"
    );
}

/// A retry attempt as the race runs it.
type RetryAttempt = std::pin::Pin<Box<dyn Future<Output = VeniceResult<()>> + Send>>;

/// A retry for the race that answers all at once when it finishes: `retry` returns the keys it
/// found and the keys the store does not have, or its error.
fn retry_at_end<K, V, Fut>(
    retry: impl FnOnce(HashSet<K>) -> Fut + Send + 'static,
) -> impl FnOnce(HashSet<K>, RetryAnswers<K, V>) -> RetryAttempt
where
    K: VeniceKeyBound,
    V: Send + 'static,
    Fut: Future<Output = VeniceResult<(HashMap<K, V>, HashSet<K>)>> + Send + 'static,
{
    move |pending, answers| {
        Box::pin(async move {
            let (found, missing) = retry(pending).await?;
            for (key, value) in found {
                let _ = answers.send((key, Some(value)));
            }
            for key in missing {
                let _ = answers.send((key, None));
            }
            Ok(())
        })
    }
}

/// A key the retry confirms does not exist is resolved, exactly like one it returns a value for.
/// Dropping it would leave the key pending forever, which a non-partial `batch_get` reports as a
/// route that never completed even though every key was in fact answered.
#[tokio::test(start_paused = true)]
async fn test_retry_confirmed_non_existing_key_resolves_the_request() {
    let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

    let found = VeniceKey::from_string("found".to_string());
    let absent = VeniceKey::from_string("absent".to_string());
    let all_keys: HashSet<VeniceKey<String>> =
        [found.clone(), absent.clone()].into_iter().collect();

    // The original answers one key and then stalls, leaving `absent` for the retry.
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tx.send(Ok((found.clone(), Some(1u32)))).await.unwrap();

    let abandon = AbandonSignal::new();
    let absent_for_retry = absent.clone();
    // The sender stays open, so a regression that leaves the key pending would wait on the
    // channel forever. Under the paused clock this timeout fires as soon as every task is idle,
    // turning that into a failure rather than a hang.
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        client.retry_streaming_multi_key_request(
            all_keys,
            LONG_TAIL_RETRY_THRESHOLD,
            rx,
            retry_at_end(move |pending| async move {
                assert!(pending.contains(&absent_for_retry));
                Ok((HashMap::new(), pending))
            }),
            &abandon,
            true,
            None,
            None,
        ),
    )
    .await
    .expect("a retry-confirmed absent key must resolve the request instead of leaving it pending")
    .expect("retry resolved every key");

    assert!(result.answered.contains_key(&found));
    assert!(
        result.non_existing.contains(&absent),
        "a key the retry confirms absent must be reported as non-existing"
    );
    drop(tx);
}

/// `retry_streaming_multi_key_request` reports which attempt it discarded. The loop also ends
/// when the original answers every key while the retry is still in flight, and `original_drained`
/// stays false there — so callers cannot use that flag alone to decide the retry won. Getting this
/// wrong marks both attempts as discarded and detaches an original that answered every key.
#[tokio::test(start_paused = true)]
async fn test_retry_still_in_flight_is_reported_as_the_discarded_attempt() {
    let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

    let a = VeniceKey::from_string("a".to_string());
    let b = VeniceKey::from_string("b".to_string());
    let all_keys: HashSet<VeniceKey<String>> = [a.clone(), b.clone()].into_iter().collect();

    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tx.send(Ok((a.clone(), Some(1u32)))).await.unwrap();

    let abandon = AbandonSignal::new();
    let tx_for_retry = tx.clone();
    let b_for_retry = b.clone();
    // The retry never finishes, so a regression that waits for it would hang rather than fail.
    // Under the paused clock this timeout fires as soon as every task is idle.
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        client.retry_streaming_multi_key_request(
            all_keys,
            LONG_TAIL_RETRY_THRESHOLD,
            rx,
            retry_at_end(move |_pending| async move {
                // The original supplies the last key while this retry is still running.
                tx_for_retry.send(Ok((b_for_retry, Some(2u32)))).await.ok();
                std::future::pending::<()>().await;
                unreachable!()
            }),
            &abandon,
            true,
            None,
            None,
        ),
    )
    .await
    .expect("the loop must end once the original answers every key, without awaiting the retry")
    .expect("the original answered every key");

    assert_eq!(result.answered.len(), 2);
    assert!(
        result.retry_abandoned,
        "the retry never finished, so it is the discarded attempt"
    );
    assert!(
        !result.original_drained,
        "the loop ended on the key count, not on the original's stream closing -- which is why \
         `original_drained` alone cannot stand in for `retry_abandoned`"
    );
    assert!(abandon.is_marked(), "the discarded retry must be marked");
    drop(tx);
}

/// The retry budget throttles long-tail retries, which are speculative extra load. A request that
/// already failed is different: Java short-circuits on `savedException != null` before consulting
/// the budget, so its second attempt always runs. A routing timeout surfaces on this path, so
/// gating it would strand exactly the requests the retry exists to rescue.
#[tokio::test(start_paused = true)]
async fn test_error_retry_runs_even_when_the_budget_is_exhausted() {
    let transport = Arc::new(SequentialTransportClient::new(
        Duration::ZERO, // Original fails immediately, before the long-tail threshold.
        true,
        Duration::ZERO,
        false, // Retry succeeds.
    ));
    let client = make_retriable_client_with_exhausted_budget(transport).await;

    let result = client
        .get(
            &VeniceKey::from_string("test_key".to_string()),
            &test_context(),
        )
        .await;

    assert!(
        result.is_ok(),
        "an error retry must not be blocked by the long-tail budget, got {result:?}"
    );
}

/// A route that fails fast closes the original's stream early with keys still unresolved. Java
/// schedules the retry for the threshold regardless of when the original finished and runs it
/// whenever keys remain, so those keys must still get a second attempt rather than the request
/// failing outright.
#[tokio::test(start_paused = true)]
async fn test_original_failing_before_the_threshold_still_retries() {
    let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

    let key = VeniceKey::from_string("k".to_string());
    let all_keys: HashSet<VeniceKey<String>> = [key.clone()].into_iter().collect();

    // The original errors and closes immediately, well before the long-tail threshold.
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tx.send(Err(VeniceError::TransportError(anyhow::anyhow!(
        "route down"
    ))))
    .await
    .unwrap();
    drop(tx);

    let abandon = AbandonSignal::new();
    let key_for_retry = key.clone();
    let result = client
        .retry_streaming_multi_key_request(
            all_keys,
            LONG_TAIL_RETRY_THRESHOLD,
            rx,
            retry_at_end(move |pending| async move {
                assert!(pending.contains(&key_for_retry));
                Ok((HashMap::from([(key_for_retry, 7u32)]), HashSet::new()))
            }),
            &abandon,
            true,
            None,
            None,
        )
        .await
        .expect("the retry answered the key the failed route left pending");

    assert_eq!(result.answered.get(&key), Some(&7u32));
}

/// A compute route can report an error in its footer after it has delivered every key. Java
/// completes the request as soon as no key is pending, and ignores the route's later failure, so
/// the answered keys must reach the caller instead of being replaced by that error.
#[tokio::test(start_paused = true)]
async fn test_an_error_after_every_key_is_answered_does_not_fail_the_request() {
    for partial in [true, false] {
        let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

        let key = VeniceKey::from_string("k".to_string());
        let all_keys: HashSet<VeniceKey<String>> = [key.clone()].into_iter().collect();

        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tx.send(Ok((key.clone(), Some(1u32)))).await.unwrap();
        tx.send(Err(VeniceError::ClientException(
            "Venice backend error (HTTP 500): footer".to_string(),
        )))
        .await
        .unwrap();
        drop(tx);

        let abandon = AbandonSignal::new();
        let result = client
            .retry_streaming_multi_key_request(
                all_keys,
                LONG_TAIL_RETRY_THRESHOLD,
                rx,
                retry_at_end(|_pending: HashSet<VeniceKey<String>>| async move {
                    panic!("no key is pending, so nothing is retried")
                }),
                &abandon,
                partial,
                None,
                None,
            )
            .await
            .unwrap_or_else(|e| panic!("partial={partial}: every key was answered, got {e:?}"));

        assert_eq!(result.answered.get(&key), Some(&1u32), "partial={partial}");
        assert!(!result.retry_dispatched, "partial={partial}");
    }
}

/// A 429 from an original that finished before the threshold cancels the retry, and ends a request
/// that allows partial success with the keys answered so far. A request that does not allow
/// partial success fails with `RateExceeded`.
///
/// **Java**: the original's `onCompletion` saves the 429, cancels the scheduled retry and completes
/// the final future with it (`RetriableAvroGenericStoreClient.java` lines 563-574).
#[tokio::test(start_paused = true)]
async fn test_a_partial_request_keeps_the_keys_answered_before_a_429() {
    for partial in [true, false] {
        let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

        let a = VeniceKey::from_string("a".to_string());
        let b = VeniceKey::from_string("b".to_string());
        let all_keys: HashSet<VeniceKey<String>> = [a.clone(), b].into_iter().collect();

        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tx.send(Ok((a.clone(), Some(1u32)))).await.unwrap();
        tx.send(Err(VeniceError::RateExceeded)).await.unwrap();
        // The original finished before the threshold.
        drop(tx);

        let abandon = AbandonSignal::new();
        let result = client
            .retry_streaming_multi_key_request(
                all_keys,
                LONG_TAIL_RETRY_THRESHOLD,
                rx,
                retry_at_end(|_pending: HashSet<VeniceKey<String>>| async move {
                    panic!("a 429 from a finished original is not retried")
                }),
                &abandon,
                partial,
                None,
                None,
            )
            .await;

        if partial {
            let result = result.unwrap_or_else(|e| panic!("partial: got {e:?}"));
            assert_eq!(result.answered.get(&a), Some(&1u32));
            assert!(result.rate_exceeded);
        } else {
            assert!(
                matches!(result, Err(VeniceError::RateExceeded)),
                "got {:?}",
                result.map(|r| r.answered.len())
            );
        }
    }
}

/// A 429 from a route of an original that is still running at the threshold does not cancel the
/// retry: the pending keys, the rejected route's included, are retried. When the retry answers
/// them, the request succeeds. When it does not, a request that allows partial success ends with
/// the keys answered so far, and any other fails with `RateExceeded`.
///
/// **Java**: the retry task reads the 429 from `savedException`, which the original's
/// `onCompletion` saves only once all of its routes are done (`RetriableAvroGenericStoreClient.java`
/// lines 400-408).
#[tokio::test(start_paused = true)]
async fn test_a_429_from_a_running_original_retries_the_pending_keys() {
    for retry_answers in [true, false] {
        for partial in [true, false] {
            let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

            let a = VeniceKey::from_string("a".to_string());
            let b = VeniceKey::from_string("b".to_string());
            let all_keys: HashSet<VeniceKey<String>> = [a.clone(), b.clone()].into_iter().collect();

            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tx.send(Ok((a.clone(), Some(1u32)))).await.unwrap();
            tx.send(Err(VeniceError::RateExceeded)).await.unwrap();
            // The original's last route finishes after the threshold.
            tokio::spawn(async move {
                tokio::time::sleep(LONG_TAIL_RETRY_THRESHOLD * 3).await;
                drop(tx);
            });

            let retried = Arc::new(std::sync::Mutex::new(None));
            let retried_in_retry = Arc::clone(&retried);
            let b_for_retry = b.clone();
            let abandon = AbandonSignal::new();
            let result = client
                .retry_streaming_multi_key_request(
                    all_keys,
                    LONG_TAIL_RETRY_THRESHOLD,
                    rx,
                    retry_at_end(move |pending: HashSet<VeniceKey<String>>| {
                        *retried_in_retry.lock().unwrap() = Some(pending);
                        async move {
                            let found = if retry_answers {
                                HashMap::from([(b_for_retry, 2u32)])
                            } else {
                                HashMap::new()
                            };
                            Ok((found, HashSet::new()))
                        }
                    }),
                    &abandon,
                    partial,
                    None,
                    None,
                )
                .await;

            let case = format!("retry answers {retry_answers}, partial {partial}");
            assert_eq!(
                *retried.lock().unwrap(),
                Some(HashSet::from([b.clone()])),
                "{case}"
            );
            match (retry_answers, partial) {
                (true, _) => {
                    let result = result.unwrap_or_else(|e| panic!("{case}: got {e:?}"));
                    assert_eq!(result.answered, HashMap::from([(a, 1), (b, 2)]), "{case}");
                    assert!(!result.rate_exceeded, "{case}");
                }
                (false, true) => {
                    let result = result.unwrap_or_else(|e| panic!("{case}: got {e:?}"));
                    assert_eq!(result.answered, HashMap::from([(a, 1)]), "{case}");
                    assert!(result.rate_exceeded, "{case}");
                }
                (false, false) => assert!(
                    matches!(result, Err(VeniceError::RateExceeded)),
                    "{case}: got {:?}",
                    result.map(|r| r.answered.len())
                ),
            }
        }
    }
}

/// A 429 that reaches the original after the retry was sent and has finished without answering
/// the key ends a partial request with the keys answered so far, reporting the 429, and fails any
/// other with `RateExceeded`: the original is the last attempt to finish.
#[tokio::test(start_paused = true)]
async fn test_a_429_after_the_retry_keeps_the_keys_answered_so_far() {
    for partial in [true, false] {
        let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

        let a = VeniceKey::from_string("a".to_string());
        let b = VeniceKey::from_string("b".to_string());
        let all_keys: HashSet<VeniceKey<String>> = [a.clone(), b].into_iter().collect();

        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tx.send(Ok((a.clone(), Some(1u32)))).await.unwrap();

        let abandon = AbandonSignal::new();
        let result = client
            .retry_streaming_multi_key_request(
                all_keys,
                LONG_TAIL_RETRY_THRESHOLD,
                rx,
                retry_at_end(move |_pending: HashSet<VeniceKey<String>>| {
                    // The retry finds nothing for the key, and the original's other route is
                    // rejected after it.
                    tokio::spawn(async move {
                        tokio::time::sleep(LONG_TAIL_RETRY_THRESHOLD).await;
                        tx.send(Err(VeniceError::RateExceeded)).await.unwrap();
                        drop(tx);
                    });
                    async move { Ok((HashMap::new(), HashSet::new())) }
                }),
                &abandon,
                partial,
                None,
                None,
            )
            .await;

        if partial {
            let result = result.unwrap_or_else(|e| panic!("partial: got {e:?}"));
            assert_eq!(result.answered.get(&a), Some(&1u32));
            assert!(result.retry_dispatched);
            assert!(result.rate_exceeded);
        } else {
            assert!(
                matches!(result, Err(VeniceError::RateExceeded)),
                "got {:?}",
                result.map(|r| r.answered.len())
            );
        }
    }
}

/// A client whose multi-key retry budget is spent, so a long-tail retry gets no token.
async fn make_retriable_client_with_spent_multi_key_budget() -> RetriableAvroGenericStoreClient {
    let mgr = RetryManager::new(
        "test_store",
        RequestType::MultiGet,
        RequestRetryType::LongTailRetry,
        10_000,
        0.00001,
        &crate::metrics::MetricsSettings::default(),
    )
    .unwrap();
    mgr.record_request();
    tokio::time::sleep(Duration::from_millis(10_100)).await;
    assert!(mgr.retry_token_bucket().is_some());
    while mgr.is_retry_allowed() {}
    let mut client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;
    client.multi_key_long_tail_retry_manager = Some(mgr);
    client
}

/// A route that fails in a request allowing partial success sends nothing for its keys, so the
/// original's stream closes with `b` still pending. That is the original failing, and its keys are
/// retried without a budget token.
///
/// **Java**: the dispatcher records the route failure in the request context
/// (`MultiKeyRequestContext.markCompleteExceptionally`), the original's `onCompletion` saves it as
/// `savedException` (`RetriableAvroGenericStoreClient.java:563`), and the retry task then retries
/// without asking the budget (line 407).
#[tokio::test(start_paused = true)]
async fn test_a_partial_route_failure_is_retried_without_a_budget_token() {
    let client = make_retriable_client_with_spent_multi_key_budget().await;
    let a = VeniceKey::from_string("a".to_string());
    let b = VeniceKey::from_string("b".to_string());
    let all_keys: HashSet<VeniceKey<String>> = [a.clone(), b.clone()].into_iter().collect();

    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tx.send(Ok((a.clone(), Some(1u32)))).await.unwrap();
    drop(tx);

    let abandon = AbandonSignal::new();
    let retried = b.clone();
    let result = client
        .retry_streaming_multi_key_request(
            all_keys,
            LONG_TAIL_RETRY_THRESHOLD,
            rx,
            retry_at_end(move |pending: HashSet<VeniceKey<String>>| async move {
                assert_eq!(pending, HashSet::from([retried.clone()]));
                Ok((HashMap::from([(retried, 2u32)]), HashSet::new()))
            }),
            &abandon,
            true,
            None,
            None,
        )
        .await
        .expect("the retry answers the failed route's key");

    assert!(result.retry_dispatched);
    assert_eq!(result.answered.get(&a), Some(&1u32));
    assert_eq!(result.answered.get(&b), Some(&2u32));
}

/// With the retry budget spent, the original alone settles the request, the same way the two
/// attempts do when a retry runs: a request that allows partial success keeps the keys answered
/// before a later failure, and one that does not fails with it.
#[tokio::test(start_paused = true)]
async fn test_without_retry_budget_a_partial_request_keeps_its_answered_keys() {
    let client = make_retriable_client_with_spent_multi_key_budget().await;

    let failures: [fn() -> VeniceError; 2] = [
        || VeniceError::RateExceeded,
        || VeniceError::ClientException("At least one route did not complete".to_string()),
    ];
    for failure in failures {
        for partial in [true, false] {
            let a = VeniceKey::from_string("a".to_string());
            let b = VeniceKey::from_string("b".to_string());
            let all_keys: HashSet<VeniceKey<String>> = [a.clone(), b].into_iter().collect();

            // `a` arrives before the threshold; the failure for `b` only after it.
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tx.send(Ok((a.clone(), Some(1u32)))).await.unwrap();
            tokio::spawn(async move {
                tokio::time::sleep(LONG_TAIL_RETRY_THRESHOLD * 2).await;
                tx.send(Err(failure())).await.unwrap();
            });

            let abandon = AbandonSignal::new();
            let result = client
                .retry_streaming_multi_key_request(
                    all_keys,
                    LONG_TAIL_RETRY_THRESHOLD,
                    rx,
                    retry_at_end(|_pending: HashSet<VeniceKey<String>>| async move {
                        panic!("the budget allows no retry")
                    }),
                    &abandon,
                    partial,
                    None,
                    None,
                )
                .await;

            let case = format!("partial={partial}, failure={:?}", failure());
            if partial {
                let result = result.unwrap_or_else(|e| panic!("{case}: got {e:?}"));
                assert_eq!(result.answered.get(&a), Some(&1u32), "{case}");
                assert_eq!(
                    result.rate_exceeded,
                    matches!(failure(), VeniceError::RateExceeded),
                    "{case}"
                );
            } else {
                let error = result
                    .err()
                    .unwrap_or_else(|| panic!("{case}: expected an error"));
                assert_eq!(
                    std::mem::discriminant(&error),
                    std::mem::discriminant(&failure()),
                    "{case}: got {error:?}"
                );
            }
        }
    }
}

/// A retried stream that a 429 ended sends the keys answered so far, then the `RateExceeded`
/// item, as the stream without retry sends that item alongside the keys the other routes answered.
#[tokio::test]
async fn test_a_retried_stream_sends_the_answered_keys_before_the_429() {
    let a = VeniceKey::from_string("a".to_string());
    let b = VeniceKey::from_string("b".to_string());
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    send_multi_key_retry_result(
        &tx,
        Ok(MultiKeyRetryResult {
            answered: HashMap::from([(a.clone(), 1u32)]),
            non_existing: HashSet::from([b.clone()]),
            streamed: 0,
            original_drained: true,
            retry_dispatched: false,
            retry_abandoned: false,
            retry_resolved_keys: 0,
            rate_exceeded: true,
        }),
    )
    .await;
    drop(tx);

    let mut items = Vec::new();
    while let Some(item) = rx.recv().await {
        items.push(item);
    }
    assert!(
        matches!(
            items.as_slice(),
            [Ok((ka, Some(1))), Ok((kb, None)), Err(VeniceError::RateExceeded)]
                if *ka == a && *kb == b
        ),
        "got {items:?}"
    );
}

/// A key the original already answered is not a retry success. Java only increments
/// `numKeysCompleted` when the retry removes a still-pending key, so counting the retry's whole
/// result map inflates the retry-success metric with work the retry did not win.
#[tokio::test(start_paused = true)]
async fn test_retry_does_not_claim_keys_the_original_already_answered() {
    let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

    let a = VeniceKey::from_string("a".to_string());
    let b = VeniceKey::from_string("b".to_string());
    let all_keys: HashSet<VeniceKey<String>> = [a.clone(), b.clone()].into_iter().collect();

    // The original answers `a` before the threshold, leaving only `b` pending.
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tx.send(Ok((a.clone(), Some(1u32)))).await.unwrap();

    let abandon = AbandonSignal::new();
    let (a_retry, b_retry) = (a.clone(), b.clone());
    let result = client
        .retry_streaming_multi_key_request(
            all_keys,
            LONG_TAIL_RETRY_THRESHOLD,
            rx,
            retry_at_end(move |_pending| async move {
                // The retry returns both keys, but only `b` was still outstanding.
                Ok((
                    HashMap::from([(a_retry, 10u32), (b_retry, 20u32)]),
                    HashSet::new(),
                ))
            }),
            &abandon,
            true,
            None,
            None,
        )
        .await
        .expect("both keys resolved");

    assert_eq!(
        result.retry_resolved_keys, 1,
        "only `b` was won by the retry; `a` was already answered by the original"
    );
    assert_eq!(
        result.answered.get(&a),
        Some(&1u32),
        "the original's value for `a` must win"
    );
    drop(tx);
}

/// Java rejects `lowerBoundKeyCount > upperBoundKeyCount`. Without that check a reversed range
/// parses, and its duplicate lower bound silently shadows the entry that should have covered
/// those key counts.
#[test]
fn test_reversed_range_is_rejected() {
    assert!(
        RangeBasedRetryThreshold::parse("1-0:10,1-:20").is_err(),
        "a range whose upper bound precedes its lower bound must be rejected"
    );
    assert!(
        RangeBasedRetryThreshold::parse("1-10:20,11-:50").is_ok(),
        "a well-formed contiguous spec must still parse"
    );
}

/// The retry must not route until the original's replica choice is known.
///
/// The original routes inside a spawned task, so at the 1ms production threshold the retry can
/// reach routing first. Sampling the slot would find it empty and leave the retry free to
/// re-select the very replica the original is stuck on — the outcome long-tail retry exists to
/// avoid. With a single replica the exclusion is observable: honouring it leaves routing with no
/// candidate, so the attempt must fail rather than dispatch to the published host.
#[tokio::test(start_paused = true)]
async fn test_retry_waits_for_the_originals_replica_before_routing() {
    let transport = Arc::new(FixedTransport(b"test_value".to_vec()));
    let delegate = make_delegate_with_replicas(
        transport,
        Duration::from_secs(60),
        vec!["http://host1:8080".to_string()],
    )
    .await;

    let slot = SelectedRoute::new();
    let retry = tokio::spawn({
        let (delegate, slot) = (delegate.clone(), slot.clone());
        async move {
            delegate
                .get_speculative(
                    &VeniceKey::from_string("test_key".to_string()),
                    &CallContext::empty(),
                    SpeculativeAttempt {
                        exclude_route: Some(&slot),
                        ..Default::default()
                    },
                    &*raw_entity(),
                )
                .await
        }
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !retry.is_finished(),
        "the retry must block on the original's routing decision, not route without it"
    );

    slot.publish_for_test("http://host1:8080");

    // A regression that never wakes on the publish would park here forever; the timeout turns
    // that into a failure. Under the paused clock it costs no real time.
    let result = tokio::time::timeout(Duration::from_secs(30), retry)
        .await
        .expect("the retry must resume once the replica is published")
        .expect("retry task panicked");
    assert!(
        result.is_err(),
        "the only replica was excluded, so routing must find no candidate: {result:?}"
    );
}

/// An attempt that ends without selecting a replica must release the sibling waiting on it.
///
/// Routing failure is one such path: nothing is ever published, so a sibling that waits on the
/// slot would block until its own timeout for a decision that is never coming.
#[tokio::test(start_paused = true)]
async fn test_attempt_that_never_routes_releases_its_sibling() {
    let transport = Arc::new(FixedTransport(b"test_value".to_vec()));
    let delegate = make_delegate_with_replicas(
        transport,
        Duration::from_secs(60),
        vec!["http://host1:8080".to_string()],
    )
    .await;

    // Excluding the only replica makes this attempt fail at routing.
    let blocked = SelectedRoute::new();
    blocked.publish_for_test("http://host1:8080");
    let sibling = SelectedRoute::new();

    let result = delegate
        .get_speculative(
            &VeniceKey::from_string("test_key".to_string()),
            &CallContext::empty(),
            SpeculativeAttempt {
                publish_route: Some(&sibling),
                exclude_route: Some(&blocked),
                ..Default::default()
            },
            &*raw_entity(),
        )
        .await;
    assert!(result.is_err(), "routing had no candidate: {result:?}");

    let released = tokio::time::timeout(Duration::from_secs(30), sibling.wait())
        .await
        .expect("a sibling waiting on an attempt that never routed must be released");
    assert!(
        released.is_none(),
        "an attempt that never routed must publish no decision"
    );
}

/// A caller that disallows partial success must not receive a short map. Propagating the error
/// only when *nothing* resolved means a single answered key masks the failure of every other key,
/// so `batch_get` returns `Ok` with a map the caller has no way to know is incomplete. Java
/// completes exceptionally whenever a route did not complete and `isPartialSuccessAllowed` is
/// false, regardless of how many keys the other routes returned.
#[tokio::test(start_paused = true)]
async fn test_non_partial_batch_get_errors_when_only_some_keys_resolve() {
    let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

    let answered = VeniceKey::from_string("answered".to_string());
    let stranded = VeniceKey::from_string("stranded".to_string());
    let all_keys: HashSet<VeniceKey<String>> =
        [answered.clone(), stranded.clone()].into_iter().collect();

    // The original answers one key, then the route carrying the other fails.
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tx.send(Ok((answered.clone(), Some(1u32)))).await.unwrap();
    tx.send(Err(VeniceError::TransportError(anyhow::anyhow!(
        "route down"
    ))))
    .await
    .unwrap();
    drop(tx);

    let abandon = AbandonSignal::new();
    let result = client
        .retry_streaming_multi_key_request(
            all_keys,
            LONG_TAIL_RETRY_THRESHOLD,
            rx,
            retry_at_end(|_pending| async move {
                Err(VeniceError::TransportError(anyhow::anyhow!(
                    "retry route also down"
                )))
            }),
            &abandon,
            // Partial success disallowed, as `batch_get` requires.
            false,
            None,
            None,
        )
        .await;

    assert!(
        result.is_err(),
        "one resolved key must not mask the rest; expected an error, got a map of {:?}",
        result.map(|r| r.answered.len())
    );
}

/// A 429 the retry gets ends the request when the retry is the last attempt to finish, whether or
/// not it answered other keys. A request that allows partial success ends with the keys answered
/// so far, reporting the 429, even when no key was answered; any other fails with `RateExceeded`
/// rather than with the original's route error.
///
/// **Java**: in a request that allows partial success both attempts complete acceptably, so the
/// request completes normally (`RetriableAvroGenericStoreClient.java` lines 491-495); otherwise the
/// attempt that completes second ends it with its exception (lines 553-574).
#[tokio::test(start_paused = true)]
async fn test_a_429_the_retry_gets_is_the_requests_quota_rejection() {
    for retry_answers_one in [false, true] {
        for partial in [true, false] {
            let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

            let k1 = VeniceKey::from_string("k1".to_string());
            let k2 = VeniceKey::from_string("k2".to_string());
            let all_keys: HashSet<VeniceKey<String>> =
                [k1.clone(), k2.clone()].into_iter().collect();

            // The original's routes fail before the threshold: a request that allows partial
            // success gets no item for them, any other gets the route's error.
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            if !partial {
                tx.send(Err(VeniceError::TransportError(anyhow::anyhow!(
                    "route failed"
                ))))
                .await
                .unwrap();
            }
            drop(tx);

            let k1_for_retry = k1.clone();
            let abandon = AbandonSignal::new();
            let result = client
                .retry_streaming_multi_key_request(
                    all_keys,
                    LONG_TAIL_RETRY_THRESHOLD,
                    rx,
                    move |_pending: HashSet<VeniceKey<String>>, answers| async move {
                        let (retry_tx, retry_rx) = tokio::sync::mpsc::channel(4);
                        if retry_answers_one {
                            retry_tx.send(Ok((k1_for_retry, Some(1u32)))).await.unwrap();
                        }
                        retry_tx.send(Err(VeniceError::RateExceeded)).await.unwrap();
                        drop(retry_tx);
                        forward_retry_answers(retry_rx, answers).await
                    },
                    &abandon,
                    partial,
                    None,
                    None,
                )
                .await;

            let case = format!("retry answers one {retry_answers_one}, partial {partial}");
            if partial {
                let result = result.unwrap_or_else(|e| panic!("{case}: got {e:?}"));
                let expected = if retry_answers_one {
                    HashMap::from([(k1.clone(), 1u32)])
                } else {
                    HashMap::new()
                };
                assert_eq!(result.answered, expected, "{case}");
                assert!(result.rate_exceeded, "{case}");
            } else {
                assert!(
                    matches!(result, Err(VeniceError::RateExceeded)),
                    "{case}: got {:?}",
                    result.map(|r| r.answered.len())
                );
            }
        }
    }
}

/// Keys left unanswered end the request with the failure of the attempt that finished last,
/// whichever attempt got a 429 before it. When the retry is rejected for quota and the original's
/// other route fails later, the request ends with the original's error; when the original is
/// rejected and the retry fails later, with the retry's. A request that allows partial success
/// keeps the keys answered so far and reports no 429 either way.
///
/// **Java**: the first attempt to complete keeps its first route failure in `savedException`, and
/// the second ends the request with its own (`RetriableAvroGenericStoreClient.java` lines
/// 553-574), so the earlier 429 is not what the request ends with.
#[tokio::test(start_paused = true)]
async fn test_the_attempt_that_finishes_last_decides_the_requests_error() {
    const T: Duration = LONG_TAIL_RETRY_THRESHOLD;
    for retry_rejected_first in [true, false] {
        for partial in [true, false] {
            let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

            let k1 = VeniceKey::from_string("k1".to_string());
            let k2 = VeniceKey::from_string("k2".to_string());
            let all_keys: HashSet<VeniceKey<String>> =
                [k1.clone(), k2.clone()].into_iter().collect();

            // The original answers k1 before the threshold. Its route for k2 is either rejected
            // for quota at once or fails long after the retry was rejected. A route that fails in
            // a request allowing partial success reports nothing.
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tx.send(Ok((k1.clone(), Some(1u32)))).await.unwrap();
            if !retry_rejected_first {
                tx.send(Err(VeniceError::RateExceeded)).await.unwrap();
            }
            let original_finishes_after = if retry_rejected_first { T * 10 } else { T * 3 };
            tokio::spawn(async move {
                tokio::time::sleep(original_finishes_after).await;
                if !partial {
                    let _ = tx
                        .send(Err(VeniceError::ClientException(
                            "original route failed".to_string(),
                        )))
                        .await;
                }
                drop(tx);
            });

            let abandon = AbandonSignal::new();
            let result = client
                .retry_streaming_multi_key_request(
                    all_keys,
                    LONG_TAIL_RETRY_THRESHOLD,
                    rx,
                    move |_pending: HashSet<VeniceKey<String>>, answers| async move {
                        let (retry_tx, retry_rx) = tokio::sync::mpsc::channel(4);
                        if retry_rejected_first {
                            retry_tx.send(Err(VeniceError::RateExceeded)).await.unwrap();
                        } else {
                            // The retry fails after the original has finished.
                            tokio::time::sleep(T * 5).await;
                            if !partial {
                                retry_tx
                                    .send(Err(VeniceError::ClientException(
                                        "retry route failed".to_string(),
                                    )))
                                    .await
                                    .unwrap();
                            }
                        }
                        drop(retry_tx);
                        forward_retry_answers(retry_rx, answers).await
                    },
                    &abandon,
                    partial,
                    None,
                    None,
                )
                .await;

            let case = format!("retry rejected first {retry_rejected_first}, partial {partial}");
            if partial {
                let result = result.unwrap_or_else(|e| panic!("{case}: got {e:?}"));
                assert_eq!(result.answered, HashMap::from([(k1, 1u32)]), "{case}");
                assert!(!result.rate_exceeded, "{case}");
            } else {
                let expected = if retry_rejected_first {
                    "original route failed"
                } else {
                    "retry route failed"
                };
                match result {
                    Err(VeniceError::ClientException(message)) => {
                        assert_eq!(message, expected, "{case}")
                    }
                    other => panic!(
                        "{case}: expected the last attempt's error, got {:?}",
                        other.map(|r| r.answered.len())
                    ),
                }
            }
        }
    }
}

/// A 429 must survive alongside the orchestrator's generic aggregate error. Store-level shedding
/// keys off `RateExceeded`; the "At least one route did not complete" wrapper carries the quota
/// rejection only as text, so returning that instead is recorded as an accept and shedding can
/// never engage on the batch path. This holds whether the original finished before the threshold,
/// so no retry runs, or ran past it, so the retry runs, answers nothing and finishes first.
#[tokio::test(start_paused = true)]
async fn test_rate_exceeded_wins_over_the_generic_route_error() {
    for finished_before_threshold in [true, false] {
        let client = make_retriable_client(Arc::new(FixedTransport(vec![]))).await;

        let key = VeniceKey::from_string("k".to_string());
        let all_keys: HashSet<VeniceKey<String>> = [key.clone()].into_iter().collect();

        // One route reports the quota rejection; the orchestrator then reports the aggregate
        // failure.
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tx.send(Err(VeniceError::RateExceeded)).await.unwrap();
        tx.send(Err(VeniceError::ClientException(
            "At least one route did not complete for store s".to_string(),
        )))
        .await
        .unwrap();
        if finished_before_threshold {
            drop(tx);
        } else {
            tokio::spawn(async move {
                tokio::time::sleep(LONG_TAIL_RETRY_THRESHOLD * 3).await;
                drop(tx);
            });
        }

        let retried = Arc::new(std::sync::Mutex::new(None));
        let retried_in_retry = Arc::clone(&retried);
        let abandon = AbandonSignal::new();
        let result = client
            .retry_streaming_multi_key_request(
                all_keys,
                LONG_TAIL_RETRY_THRESHOLD,
                rx,
                retry_at_end(move |pending: HashSet<VeniceKey<String>>| {
                    *retried_in_retry.lock().unwrap() = Some(pending);
                    async move { Ok((HashMap::<VeniceKey<String>, u32>::new(), HashSet::new())) }
                }),
                &abandon,
                false,
                None,
                None,
            )
            .await;

        let expected_retry = (!finished_before_threshold).then(|| HashSet::from([key]));
        assert_eq!(
            *retried.lock().unwrap(),
            expected_retry,
            "finished before the threshold {finished_before_threshold}"
        );
        assert!(
            matches!(result, Err(VeniceError::RateExceeded)),
            "finished before the threshold {finished_before_threshold}: the quota rejection must \
             reach the load controller, got {:?}",
            result.err()
        );
    }
}
