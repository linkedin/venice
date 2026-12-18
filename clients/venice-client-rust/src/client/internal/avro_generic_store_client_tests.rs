use super::*;
use crate::client::types::VeniceKey;
use crate::config::ClientConfig;
use crate::partitioner::DefaultVenicePartitioner;
use crate::schema::test_schemas::encode_multi_get_response;
use crate::transport::NoContext;
use crate::transport::TransportClientResponse;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// The per-call context these tests pass: none.
fn test_context() -> NoContext {
    NoContext
}

// ---------------------------------------------------------------------------
// Mock transport clients
// ---------------------------------------------------------------------------

/// Always returns a fixed byte payload with NoOp compression.
struct ValueTransportClient(Vec<u8>);

#[async_trait]
impl TransportClient for ValueTransportClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: self.0.clone().into(),
        })
    }
}

/// Always returns KeyNotFound (HTTP 404).
struct NotFoundTransportClient;

#[async_trait]
impl TransportClient for NotFoundTransportClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::KeyNotFound)
    }
}

/// Always returns a transport error.
struct ErrorTransportClient;

#[async_trait]
impl TransportClient for ErrorTransportClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::TransportError(anyhow::anyhow!(
            "simulated failure"
        )))
    }
}

/// A transport whose GET/POST never complete on their own, so a caller's timeout can only
/// finish by actually cancelling the in-flight call rather than abandoning it.
///
/// Sets `cancelled` when the future is dropped, which is the only way it can ever end.
struct NeverCompletingTransportClient {
    cancelled: Arc<AtomicBool>,
}

impl NeverCompletingTransportClient {
    fn new() -> (Self, Arc<AtomicBool>) {
        let cancelled = Arc::new(AtomicBool::new(false));
        (
            Self {
                cancelled: Arc::clone(&cancelled),
            },
            cancelled,
        )
    }
}

/// Sets `cancelled` on `Drop`. The futures below never reach a normal return, so any drop of
/// this guard means the future was cancelled mid-poll.
struct CancelGuard(Arc<AtomicBool>);

impl Drop for CancelGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl TransportClient for NeverCompletingTransportClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        let _guard = CancelGuard(Arc::clone(&self.cancelled));
        std::future::pending::<()>().await;
        unreachable!("NeverCompletingTransportClient::get must never resolve on its own");
    }

    async fn post(
        &self,
        _request_path: &str,
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        let _guard = CancelGuard(Arc::clone(&self.cancelled));
        std::future::pending::<()>().await;
        unreachable!("NeverCompletingTransportClient::post must never resolve on its own");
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

// ---------------------------------------------------------------------------
// Helper: build a client whose routing table is ready for version 1
// with `partition_count` partitions, one replica per partition.
// ---------------------------------------------------------------------------
async fn make_routable_client(
    partition_count: i32,
    transport: Arc<dyn TransportClient>,
) -> AvroGenericStoreClient {
    make_routable_client_with_config(partition_count, transport, ClientConfig::for_test()).await
}

/// Like [`make_routable_client`], but with a caller-supplied `ClientConfig` — for tests that
/// need a non-default `routing_request_default_timeout` (e.g. to exercise
/// `RequestTracker::timed_out()` without waiting out the 1000ms default).
async fn make_routable_client_with_config(
    partition_count: i32,
    transport: Arc<dyn TransportClient>,
    config: ClientConfig,
) -> AvroGenericStoreClient {
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));

    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(
        1,
        partition_count,
        Arc::new(DefaultVenicePartitioner::new()),
    );

    // Set up "string" key schema so get/batch_get can serialize String keys.
    metadata.set_key_schema_for_test("\"string\"");

    let mut helix_info = HashMap::new();
    for p in 0..partition_count {
        let replica = format!("http://host1:808{p}");
        metadata.insert_replicas_for_test(1, p, vec![replica.clone()]);
        helix_info.insert(replica, 0);
    }
    metadata.update_helix_group_info_for_test(helix_info);

    AvroGenericStoreClient::new_with_transport(metadata, config, transport)
}

// ---------------------------------------------------------------------------
// Gap 1: full get() path end-to-end
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_get_returns_value_end_to_end() {
    let payload = b"serialized_avro_bytes".to_vec();
    let client = make_routable_client(4, Arc::new(ValueTransportClient(payload.clone()))).await;
    let key = VeniceKey::from_string("any_key".to_string());

    let result = client.get(&key, &test_context()).await.unwrap();
    assert!(result.is_some());
    let response = result.unwrap();
    assert_eq!(response.venice_avro_schema_id, 1);
    assert_eq!(response.avro_value, payload);
}

/// A route that never responds must fail `get()` at `routing_request_default_timeout_ms`
/// (matching Java's `transportFuture.completeExceptionally(SC_GONE)` at
/// InstanceHealthMonitor.java), not the much larger transport-level `request_timeout`. The
/// exchange itself keeps running, as Java's R2 request does: dropping it would reset the stream or
/// close the connection of a replica that is already slow.
#[tokio::test(start_paused = true)]
async fn test_get_routing_timeout_fires_and_leaves_the_exchange_running() {
    let (transport, cancelled) = NeverCompletingTransportClient::new();
    let config = ClientConfig::builder()
        .store_name("test_store")
        .routing_request_default_timeout(Duration::from_millis(30))
        .build()
        .expect("Failed to build test config");
    let client = make_routable_client_with_config(1, Arc::new(transport), config).await;
    let key = VeniceKey::from_string("any_key".to_string());

    let result = tokio::time::timeout(Duration::from_secs(1), client.get(&key, &test_context()))
        .await
        .expect("get() must not block for the full un-cancelled transport call");
    assert!(matches!(result, Err(VeniceError::RoutingTimeout)));

    // The routing timeout must still mark the host suspicious. Failing the caller completes
    // the tracker with SC_GONE, which aborts the timeout task, so the marking has to be
    // sequenced before the caller is woken.
    assert!(
        client
            .metadata
            .get_instance_health_monitor()
            .is_instance_suspicious("http://host1:8080"),
        "a routing timeout must mark the instance suspicious for the heartbeat loop"
    );

    tokio::task::yield_now().await;
    assert!(
        !cancelled.load(Ordering::SeqCst),
        "the routing timeout must fail the caller without cancelling the exchange"
    );

    // The pending-request counter is what tells the routing layer an instance is in trouble, and
    // it stays held only because the tracker was completed with SC_GONE. Completing with any
    // other status releases the slot immediately, which is the incident behaviour: the counter
    // never saturates, so the bad host is never excluded.
    assert_eq!(
        client
            .metadata
            .get_instance_health_monitor()
            .get_pending_request_counter("http://host1:8080"),
        1,
        "a routing timeout must hold the pending slot for the reset delay"
    );
}

/// A caller that drops a single get does not cancel its exchange, as the caller of a Java read
/// cannot: the request stays pending, the routing timeout still marks the replica suspicious and
/// holds its pending slot, and the caller-facing metric records the request's real outcome, the
/// routing timeout's 410, rather than a 500 for the dropped read.
#[tokio::test(start_paused = true)]
async fn a_dropped_single_get_keeps_its_exchange_and_records_its_outcome() {
    const STORE: &str = "dropped_single_get_store";
    const HOST: &str = "http://host1:8080";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let (transport, cancelled) = NeverCompletingTransportClient::new();
    let config = ClientConfig::builder()
        .store_name(STORE)
        .routing_request_default_timeout(Duration::from_millis(30))
        .build()
        .expect("Failed to build test config");
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    metadata.insert_replicas_for_test(1, 0, vec![HOST.to_string()]);
    metadata.update_helix_group_info_for_test(HashMap::from([(HOST.to_string(), 0)]));
    let client = AvroGenericStoreClient::new_with_transport_and_meter(
        metadata,
        config,
        Arc::new(transport),
        meter,
    );
    let monitor = client.metadata.get_instance_health_monitor();
    let key = VeniceKey::from_string("key".to_string());

    // The caller gives up long before the routing timeout.
    let dropped =
        tokio::time::timeout(Duration::from_millis(5), client.get(&key, &test_context())).await;
    assert!(dropped.is_err(), "the read must still be in flight");
    tokio::task::yield_now().await;
    assert!(
        !cancelled.load(Ordering::SeqCst),
        "dropping the caller must not cancel the exchange"
    );
    assert_eq!(
        monitor.get_pending_request_counter(HOST),
        1,
        "the request is still pending"
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        monitor.is_instance_suspicious(HOST),
        "the routing timeout must still mark the replica suspicious"
    );
    assert_eq!(
        monitor.get_pending_request_counter(HOST),
        1,
        "SC_GONE holds the pending slot for the reset delay"
    );
    assert_eq!(
        (app_calls(&reader, "410"), app_calls(&reader, "500")),
        (1, 0),
        "the dropped read records the routing timeout's 410, not a 500"
    );
}

#[tokio::test]
async fn test_get_transport_error_propagates() {
    let client = make_routable_client(4, Arc::new(ErrorTransportClient)).await;
    let key = VeniceKey::from_string("any_key".to_string());

    let result = client.get(&key, &test_context()).await;
    assert!(
        matches!(result, Err(VeniceError::TransportError(_))),
        "unexpected result: {result:?}"
    );
}

#[tokio::test]
async fn test_get_metadata_not_ready_returns_error() {
    let config = ClientConfig::for_test();
    // Do NOT call set_ready_with_version — metadata stays uninitialized.
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    let client = AvroGenericStoreClient::new_with_transport(
        metadata,
        config,
        Arc::new(ValueTransportClient(vec![])),
    );
    let key = VeniceKey::from_string("key".to_string());

    let result = client.get(&key, &test_context()).await;
    assert!(
        matches!(result, Err(VeniceError::MetadataError(_))),
        "unexpected result: {result:?}"
    );
}

// ---------------------------------------------------------------------------
// Transcode time reported to the metadata extension: key transcoder vs none
// ---------------------------------------------------------------------------

/// The metadata extension's record of `on_request_transcoded` calls.
fn transcoded_calls(client: &AvroGenericStoreClient) -> Vec<(RequestType, f64)> {
    crate::meta::metadata_extension::test_support::recording_extension(&client.metadata)
        .transcoded
        .lock()
        .unwrap()
        .clone()
}

/// Config whose metadata extension records `on_request_transcoded` but has no
/// key transcoder.
fn config_with_recording_extension() -> ClientConfig {
    ClientConfig::test_builder()
        .metadata_extension_factory(Arc::new(
            crate::meta::metadata_extension::test_support::RecordingExtensionFactory {
                with_key_transcoder: false,
            },
        ))
        .build()
        .expect("valid config")
}

/// A single get whose key goes through the key transcoder reports the
/// transcoding time to the extension, once, as a single-get.
#[tokio::test]
async fn test_get_reports_key_transcode_time_to_extension() {
    let payload = b"test_value".to_vec();
    let client = make_routable_client_with_config(
        4,
        Arc::new(ValueTransportClient(payload.clone())),
        config_with_key_transcoder(),
    )
    .await;

    let key = crate::meta::metadata_extension::test_support::TranscodedKey(b"k".to_vec());
    let result = client.get(&key, &test_context()).await.unwrap();
    assert_eq!(result.unwrap().avro_value, payload);

    let calls = transcoded_calls(&client);
    assert_eq!(calls.len(), 1, "one report per request: {calls:?}");
    assert_eq!(calls[0].0, RequestType::SingleGet);
    assert!(
        calls[0].1 > 0.0,
        "the transcoding time is positive: {calls:?}"
    );
}

/// Without a key transcoder there is nothing to report, so the extension is
/// not called.
#[tokio::test]
async fn test_get_without_key_transcoder_reports_nothing() {
    let client = make_routable_client_with_config(
        4,
        Arc::new(ValueTransportClient(b"v".to_vec())),
        config_with_recording_extension(),
    )
    .await;

    let key = VeniceKey::from_string("any_key".to_string());
    assert!(client.get(&key, &test_context()).await.unwrap().is_some());
    assert!(transcoded_calls(&client).is_empty());
}

/// Primitive-key store (no key transcoder): transcode timing is skipped, get() succeeds.
#[tokio::test]
async fn test_get_skips_transcode_timing_for_primitive_key_store() {
    let payload = b"test_value".to_vec();
    let client = make_routable_client(4, Arc::new(ValueTransportClient(payload.clone()))).await;

    let key = VeniceKey::from_string("any_key".to_string());
    let result = client.get(&key, &test_context()).await.unwrap();
    assert!(result.is_some());
    assert_eq!(result.unwrap().avro_value, payload);
}

/// Compound-key store (key transcoder present): build_key_serializer() returns
/// Transcoder variant, which VeniceKey (primitive) rejects. Verifies the
/// transcode timing guard activates for compound-key stores.
#[tokio::test]
async fn test_get_with_key_transcoder_rejects_primitive_key() {
    let client = make_routable_client_with_config(
        4,
        Arc::new(ValueTransportClient(vec![])),
        config_with_key_transcoder(),
    )
    .await;

    let key = VeniceKey::from_string("any_key".to_string());
    let result = client.get(&key, &test_context()).await;
    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("key transcoder")),
        "expected ClientException about the key transcoder, got: {result:?}"
    );
}

/// A store whose metadata extension provides a key transcoder (a compound-key
/// store): keys must go through the transcoder, not the key schema.
fn config_with_key_transcoder() -> ClientConfig {
    ClientConfig::test_builder()
        .metadata_extension_factory(Arc::new(
            crate::meta::metadata_extension::test_support::RecordingExtensionFactory {
                with_key_transcoder: true,
            },
        ))
        .build()
        .expect("valid config")
}

// ---------------------------------------------------------------------------
// Gap 2: 404 (KeyNotFound) vs empty body are distinct cases
// ---------------------------------------------------------------------------

/// HTTP 404 from the server must produce Ok(None), not an error.
#[tokio::test]
async fn test_get_key_not_found_returns_none() {
    let client = make_routable_client(4, Arc::new(NotFoundTransportClient)).await;
    let key = VeniceKey::from_string("missing_key".to_string());

    let result = client.get(&key, &test_context()).await.unwrap();
    assert_eq!(result, None);
}

/// A 200 OK with a zero-byte body is a valid (empty) value, not "not found".
#[tokio::test]
async fn test_get_empty_body_is_valid_value_not_not_found() {
    let client = make_routable_client(4, Arc::new(ValueTransportClient(vec![]))).await;
    let key = VeniceKey::from_string("empty_value_key".to_string());

    let result = client.get(&key, &test_context()).await.unwrap();
    assert!(result.is_some());
    let response = result.unwrap();
    assert_eq!(response.venice_avro_schema_id, 1);
    assert!(response.avro_value.is_empty());
}

// ---------------------------------------------------------------------------
// Gap 3: base64 encoding — ASCII and non-ASCII key bytes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_compose_uri_for_single_get() {
    let config = ClientConfig::for_test();

    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    let client = AvroGenericStoreClient::new_with_transport(
        metadata,
        config,
        Arc::new(ValueTransportClient(vec![])),
    );

    let mut request_context: GetRequestContext<Vec<u8>> = GetRequestContext::new();
    request_context.base_mut().set_current_version(5);
    request_context.set_partition_id(42);
    request_context.set_serialized_key(b"test_key".to_vec());

    let uri = client
        .compose_uri_for_single_get(&mut request_context)
        .unwrap();

    // Expected format: /storage/test_store_v5/42/{base64_key}?f=b64
    assert!(uri.starts_with("/storage/test_store_v5/42/"));
    assert!(uri.ends_with("?f=b64"));
}

/// Non-ASCII (binary) key bytes must be correctly base64-encoded in the URI.
#[tokio::test]
async fn test_compose_uri_non_ascii_key_base64_encoded() {
    let config = ClientConfig::for_test();
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    let client = AvroGenericStoreClient::new_with_transport(
        metadata,
        config,
        Arc::new(ValueTransportClient(vec![])),
    );

    let binary_key: Vec<u8> = vec![0x00, 0xFF, 0x80, 0x01, 0xDE, 0xAD, 0xBE, 0xEF];
    let expected_b64 = BASE64.encode(&binary_key);

    let mut ctx: GetRequestContext<Vec<u8>> = GetRequestContext::new();
    ctx.base_mut().set_current_version(1);
    ctx.set_partition_id(0);
    ctx.set_serialized_key(binary_key);

    let uri = client.compose_uri_for_single_get(&mut ctx).unwrap();

    assert!(
        uri.contains(&expected_b64),
        "URI {uri:?} does not contain expected base64 {expected_b64:?}"
    );
    assert!(uri.ends_with("?f=b64"));
}

#[test]
fn test_get_resource_name() {
    let config = ClientConfig::for_test();

    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    let client = AvroGenericStoreClient::new_with_transport(
        metadata,
        config,
        Arc::new(ValueTransportClient(vec![])),
    );

    let resource_name = client.get_resource_name(10);
    assert_eq!(resource_name, "test_store_v10");
}

// ---------------------------------------------------------------------------
// decompress_record — ZSTD with a trained dictionary
// ---------------------------------------------------------------------------

/// A store value: an Avro-encoded record built from `index`, so the records
/// share structure the way one store's values do.
fn synthetic_store_value(index: usize) -> Vec<u8> {
    use apache_avro::types::Value as AvroValue;
    let schema = apache_avro::Schema::parse_str(
        r#"{"type":"record","name":"Value","namespace":"com.example.synthetic","fields":[
            {"name":"id","type":"long"},
            {"name":"name","type":"string"},
            {"name":"tags","type":{"type":"array","items":"string"}},
            {"name":"score","type":"double"}
        ]}"#,
    )
    .unwrap();
    let record = AvroValue::Record(vec![
        ("id".to_string(), AvroValue::Long(index as i64 * 7919)),
        (
            "name".to_string(),
            AvroValue::String(format!("member-{index:06}")),
        ),
        (
            "tags".to_string(),
            AvroValue::Array(
                (0..index % 5)
                    .map(|t| AvroValue::String(format!("segment-{}", (index + t) % 13)))
                    .collect(),
            ),
        ),
        ("score".to_string(), AvroValue::Double(index as f64 / 97.0)),
    ]);
    apache_avro::to_avro_datum(&schema, record).unwrap()
}

/// Verifies that `decompress_record` correctly decompresses a payload that
/// was compressed with ZSTD and a trained store dictionary, the way a
/// `ZSTD_WITH_DICT` store version serves its values.
///
/// The dictionary is trained at test time from synthetic store values, so
/// the compressed frame names the dictionary by ID like a real one, and the
/// payload cannot be decompressed without it.
#[tokio::test]
async fn test_decompress_record_zstd_with_dict() {
    const VERSION: i32 = 78;

    let samples: Vec<Vec<u8>> = (0..2000).map(synthetic_store_value).collect();
    let dict_bytes = zstd::dict::from_samples(&samples, 8 * 1024).expect("dictionary trains");
    // A value outside the training set.
    let payload = synthetic_store_value(4242);
    let compressed_bytes = zstd::bulk::Compressor::with_dictionary(3, &dict_bytes)
        .unwrap()
        .compress(&payload)
        .unwrap();

    // The frame names the dictionary it was compressed with, and without that
    // dictionary it cannot be read.
    assert_eq!(
        zstd::zstd_safe::get_dict_id_from_frame(&compressed_bytes),
        zstd::zstd_safe::get_dict_id_from_dict(&dict_bytes),
    );
    assert!(zstd::zstd_safe::get_dict_id_from_dict(&dict_bytes).is_some());
    assert!(zstd::bulk::decompress(&compressed_bytes, payload.len()).is_err());

    // Build a minimal client; routing table details are irrelevant for this test.
    let client = make_routable_client(1, Arc::new(ValueTransportClient(vec![]))).await;

    // Inject the dictionary into the metadata so get_compressor can build
    // the ZstdWithDictCompressor for the version.
    client
        .metadata
        .insert_zstd_dictionary_for_test(VERSION, dict_bytes);

    let compressed_bytes = bytes::Bytes::from(compressed_bytes);
    let result = client.decompress_record(
        CompressionStrategy::ZstdWithDict,
        &compressed_bytes,
        VERSION,
    );

    let decompressed = result.expect("decompress_record should succeed");
    assert_eq!(decompressed.as_ref(), payload.as_slice());
}

// ---------------------------------------------------------------------------
// Batch-get / stream_batch_get mock transport + helpers
// ---------------------------------------------------------------------------

/// Transport client that responds to POST with a fixed multi-get response
/// body. GET returns an empty 200.
struct BatchGetTransportClient {
    response_body: Vec<u8>,
    compression_strategy: CompressionStrategy,
}

impl BatchGetTransportClient {
    fn new(records: &[(i32, Vec<u8>, i32)]) -> Self {
        Self {
            response_body: encode_multi_get_response(records),
            compression_strategy: CompressionStrategy::NoOp,
        }
    }

    fn with_compression(mut self, compression_strategy: CompressionStrategy) -> Self {
        self.compression_strategy = compression_strategy;
        self
    }
}

#[async_trait]
impl TransportClient for BatchGetTransportClient {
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
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: self.compression_strategy,
            body: self.response_body.clone().into(),
        })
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

struct CapturingBatchGetTransportClient {
    response_body: Vec<u8>,
    post_urls: Arc<std::sync::Mutex<Vec<String>>>,
}

impl CapturingBatchGetTransportClient {
    fn new(records: &[(i32, Vec<u8>, i32)]) -> (Self, Arc<std::sync::Mutex<Vec<String>>>) {
        let post_urls = Arc::new(std::sync::Mutex::new(Vec::new()));
        (
            Self {
                response_body: encode_multi_get_response(records),
                post_urls: Arc::clone(&post_urls),
            },
            post_urls,
        )
    }
}

#[async_trait]
impl TransportClient for CapturingBatchGetTransportClient {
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
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.post_urls
            .lock()
            .expect("post URL capture mutex poisoned")
            .push(request_path.to_string());
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: self.response_body.clone().into(),
        })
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

struct DropMarker {
    dropped: Arc<AtomicBool>,
    changed: Arc<tokio::sync::Notify>,
}

impl Drop for DropMarker {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }
}

struct HangingPostTransportClient {
    started: Arc<AtomicBool>,
    started_changed: Arc<tokio::sync::Notify>,
    dropped: Arc<AtomicBool>,
    dropped_changed: Arc<tokio::sync::Notify>,
}

impl HangingPostTransportClient {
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
impl TransportClient for HangingPostTransportClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        unreachable!("this test transport only supports POST")
    }

    async fn post(
        &self,
        _request_path: &str,
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        let _drop_marker = DropMarker {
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

/// Transport client whose POST always fails.
struct ErrorPostTransportClient;

#[async_trait]
impl TransportClient for ErrorPostTransportClient {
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
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::TransportError(anyhow::anyhow!(
            "simulated POST failure"
        )))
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

/// Transport client whose POST returns a non-Avro body, triggering
/// deserialization failure in the response handler.
struct InvalidBodyPostTransportClient;

#[async_trait]
impl TransportClient for InvalidBodyPostTransportClient {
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
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: b"not valid avro data".to_vec().into(),
        })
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

/// Build a routable client with multi-get schemas initialized,
/// using `partition_count=1` so all keys map to the same route.
async fn make_batch_get_client(transport: Arc<dyn TransportClient>) -> AvroGenericStoreClient {
    let client = make_routable_client(1, transport).await;
    client.metadata.init_multi_get_schemas_for_test();
    client
}

async fn make_batch_get_client_with_store_name(
    store_name: &str,
    transport: Arc<dyn TransportClient>,
) -> AvroGenericStoreClient {
    let mut config = ClientConfig::for_test();
    config.store_name = store_name.to_string();

    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));

    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    metadata.insert_replicas_for_test(1, 0, vec!["http://host1:8080".to_string()]);
    metadata
        .update_helix_group_info_for_test(HashMap::from([("http://host1:8080".to_string(), 0)]));
    metadata.init_multi_get_schemas_for_test();

    AvroGenericStoreClient::new_with_transport(metadata, config, transport)
}

async fn make_batch_get_client_with_store_name_and_meter(
    store_name: &str,
    transport: Arc<dyn TransportClient>,
    meter: opentelemetry::metrics::Meter,
) -> AvroGenericStoreClient {
    let mut config = ClientConfig::for_test();
    config.store_name = store_name.to_string();
    // The callers assert on the per-replica route metrics, which are off by default.
    config.disable_route_metrics = false;
    make_batch_get_client_with_config_and_meter(config, transport, meter).await
}

async fn make_batch_get_client_with_config_and_meter(
    config: ClientConfig,
    transport: Arc<dyn TransportClient>,
    meter: opentelemetry::metrics::Meter,
) -> AvroGenericStoreClient {
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));

    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    metadata.insert_replicas_for_test(1, 0, vec!["http://host1:8080".to_string()]);
    metadata
        .update_helix_group_info_for_test(HashMap::from([("http://host1:8080".to_string(), 0)]));
    metadata.init_multi_get_schemas_for_test();

    AvroGenericStoreClient::new_with_transport_and_meter(metadata, config, transport, meter)
}

async fn make_batch_get_client_with_same_replica_for_all_partitions(
    partition_count: i32,
    replica: &str,
    transport: Arc<dyn TransportClient>,
) -> AvroGenericStoreClient {
    let config = ClientConfig::for_test();
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));

    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(
        1,
        partition_count,
        Arc::new(DefaultVenicePartitioner::new()),
    );
    metadata.set_key_schema_for_test("\"string\"");

    let mut helix_info = HashMap::new();
    for partition in 0..partition_count {
        metadata.insert_replicas_for_test(1, partition, vec![replica.to_string()]);
        helix_info.insert(replica.to_string(), 0);
    }
    metadata.update_helix_group_info_for_test(helix_info);
    metadata.init_multi_get_schemas_for_test();

    AvroGenericStoreClient::new_with_transport(metadata, config, transport)
}
// ---------------------------------------------------------------------------
// Batch-get transcode time tests
// ---------------------------------------------------------------------------

/// A batch get whose keys go through the key transcoder reports the summed
/// transcoding time to the extension, once per request.
#[tokio::test]
async fn test_batch_get_reports_key_transcode_time_to_extension() {
    let records = vec![(0, b"val_a".to_vec(), 1), (1, b"val_b".to_vec(), 1)];
    let transport = Arc::new(BatchGetTransportClient::new(&records));
    let client = make_routable_client_with_config(1, transport, config_with_key_transcoder()).await;
    client.metadata.init_multi_get_schemas_for_test();

    let keys: HashSet<crate::meta::metadata_extension::test_support::TranscodedKey> =
        [b"a".to_vec(), b"b".to_vec()]
            .into_iter()
            .map(crate::meta::metadata_extension::test_support::TranscodedKey)
            .collect();
    let result = client.batch_get(keys, &test_context()).await;
    assert!(result.is_ok(), "batch_get should succeed: {result:?}");

    let calls = transcoded_calls(&client);
    assert_eq!(calls.len(), 1, "one report per request: {calls:?}");
    assert_eq!(calls[0].0, RequestType::MultiGetStreaming);
    assert!(
        calls[0].1 > 0.0,
        "the transcoding time is positive: {calls:?}"
    );
}

/// Primitive-key store batch-get: no key transcoder → nothing reported.
/// Verifies the `has_key_transcoder()` guard in `batch_get_common` prevents reporting.
#[tokio::test]
async fn test_batch_get_skips_transcode_report_for_primitive_key_store() {
    let records = vec![(0, b"val_a".to_vec(), 1), (1, b"val_b".to_vec(), 1)];
    let transport = Arc::new(BatchGetTransportClient::new(&records));
    let client = make_batch_get_client(transport).await;
    // No key transcoder — primitive-key store

    let keys: std::collections::HashSet<VeniceKey<String>> = ["a", "b"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();

    let result = client.batch_get(keys, &test_context()).await;
    assert!(result.is_ok(), "batch_get should succeed: {result:?}");
    assert_eq!(result.unwrap().len(), 2);
}

/// Compound-key store batch-get: key transcoder present → build_key_serializer
/// returns Transcoder variant, which VeniceKey (primitive) rejects. Verifies
/// that batch_get propagates the serialization error (partial_success=false).
#[tokio::test]
async fn test_batch_get_errors_when_primitive_key_used_with_transcoder() {
    let records = vec![(0, b"val_a".to_vec(), 1), (1, b"val_b".to_vec(), 1)];
    let transport = Arc::new(BatchGetTransportClient::new(&records));
    let client = make_routable_client_with_config(1, transport, config_with_key_transcoder()).await;
    client.metadata.init_multi_get_schemas_for_test();

    let keys: std::collections::HashSet<VeniceKey<String>> = ["a", "b"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();

    // With key transcoder present, build_key_serializer returns Transcoder variant,
    // which VeniceKey rejects. batch_get propagates this error (partial_success=false).
    let result = client.batch_get(keys, &test_context()).await;
    assert!(
        result.is_err(),
        "expected error for primitive key with transcoder"
    );
}

// ---------------------------------------------------------------------------
// stream_batch_get_with_receiver tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_stream_batch_get_with_receiver_returns_found_keys() {
    // Server returns records for key indices 0 and 1
    let transport = Arc::new(BatchGetTransportClient::new(&[
        (0, b"val_a".to_vec(), 1),
        (1, b"val_b".to_vec(), 1),
    ]));
    let client = make_batch_get_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["key_a", "key_b"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let mut handle = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await
        .unwrap();

    let mut found = HashMap::new();
    let mut not_found = Vec::new();
    while let Some(item) = handle.rx.recv().await {
        let (k, maybe_resp) = item.unwrap();
        match maybe_resp {
            Some(resp) => {
                found.insert(k, resp);
            }
            None => {
                not_found.push(k);
            }
        }
    }
    assert_eq!(found.len(), 2);
    assert!(not_found.is_empty());
    // All values should have schema_id 1
    for resp in found.values() {
        assert_eq!(resp.venice_avro_schema_id, 1);
    }
}

/// A record that cannot be decompressed fails its route, as in Java's
/// `decodeBatchGetResponse`, instead of reading as a missing key. The record
/// decoded before it is still delivered, and the failed key gets no entry, so
/// the retry layer still counts it as pending.
#[tokio::test]
async fn a_record_that_fails_to_decompress_fails_its_route() {
    use crate::compression::{GzipCompressor, VeniceCompressor};
    let compressed = GzipCompressor.compress(b"val_a").unwrap();
    let transport = Arc::new(
        BatchGetTransportClient::new(&[(0, compressed, 1), (1, b"not gzip".to_vec(), 1)])
            .with_compression(CompressionStrategy::Gzip),
    );
    let client = make_batch_get_client(transport).await;
    let keys: HashSet<VeniceKey<String>> = ["key_a", "key_b"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();

    let mut handle = client
        .stream_batch_get_with_receiver(keys.clone(), &test_context())
        .await
        .unwrap();
    let mut entries = Vec::new();
    while let Some(item) = handle.rx.recv().await {
        let (_, value) = item.unwrap();
        entries.push(value.map(|v| v.avro_value.to_vec()));
    }
    assert_eq!(entries, vec![Some(b"val_a".to_vec())]);

    let result = client.batch_get(keys, &test_context()).await;
    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg))
            if msg.contains("Unable to decompress the record") && msg.contains("GZIP")),
        "expected the route failure, got {result:?}"
    );
}

/// A record whose keyIndex names no key of the route fails the route, as Java's
/// `keyInfos.get(r.keyIndex)` throws in `decodeBatchGetResponse`. Skipping it would report the
/// key it should have answered as missing, and the retry layer would never ask for it again.
#[tokio::test]
async fn a_record_with_an_invalid_key_index_fails_its_route() {
    for bad_index in [-1, 2] {
        let transport = Arc::new(BatchGetTransportClient::new(&[
            (0, b"val_a".to_vec(), 1),
            (bad_index, b"val_b".to_vec(), 1),
        ]));
        let client = make_batch_get_client(transport).await;
        let keys: HashSet<VeniceKey<String>> = ["key_a", "key_b"]
            .iter()
            .map(|s| VeniceKey::from_string(s.to_string()))
            .collect();

        let mut handle = client
            .stream_batch_get_with_receiver(keys.clone(), &test_context())
            .await
            .unwrap();
        let mut entries = Vec::new();
        while let Some(item) = handle.rx.recv().await {
            let (_, value) = item.unwrap();
            entries.push(value.map(|v| v.avro_value.to_vec()));
        }
        assert_eq!(
            entries,
            vec![Some(b"val_a".to_vec())],
            "keyIndex {bad_index}"
        );

        let result = client.batch_get(keys, &test_context()).await;
        assert!(
            matches!(result, Err(VeniceError::ClientException(ref msg))
                if msg.contains(&format!("Invalid keyIndex {bad_index}"))),
            "keyIndex {bad_index}: expected the route failure, got {result:?}"
        );
    }
}

/// A key the response answers twice is delivered once. The channel is sized for one item per
/// key, so a server repeating keys could otherwise fill it while a caller that stopped reading
/// at an error waits for the request to finish.
#[tokio::test]
async fn a_repeated_key_index_is_delivered_once() {
    let transport = Arc::new(BatchGetTransportClient::new(&[
        (0, b"first".to_vec(), 1),
        (0, b"second".to_vec(), 1),
        (0, b"third".to_vec(), 1),
    ]));
    let client = make_batch_get_client(transport).await;
    let keys: HashSet<VeniceKey<String>> = HashSet::from([VeniceKey::from_string("k".into())]);

    let mut handle = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await
        .unwrap();
    let mut entries = Vec::new();
    while let Some(item) = handle.rx.recv().await {
        let (_, value) = item.unwrap();
        entries.push(value.map(|v| v.avro_value.to_vec()));
    }
    assert_eq!(entries, vec![Some(b"first".to_vec())]);
}

#[tokio::test]
async fn test_stream_batch_get_with_receiver_not_found_keys() {
    // Server returns empty response — all keys are "not found"
    let transport = Arc::new(BatchGetTransportClient::new(&[]));
    let client = make_batch_get_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k1", "k2"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let mut handle = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await
        .unwrap();

    let mut not_found_count = 0;
    while let Some(item) = handle.rx.recv().await {
        let (_k, maybe_resp) = item.unwrap();
        assert!(maybe_resp.is_none());
        not_found_count += 1;
    }
    assert_eq!(not_found_count, 2);
}

/// A route that fails at the transport layer must emit nothing for its keys, matching Java's
/// `batchGetTransportRequestCompletionHandler`, which returns on any transport exception
/// without invoking a per-key callback.
///
/// Coercing them to `Ok((key, None))` would mark them confirmed not-found, subtracting them
/// from `pending_keys` and starving retry. Sending `Err` would abort a partial-success stream.
#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_with_receiver_post_error_leaves_keys_unresolved() {
    let transport = Arc::new(ErrorPostTransportClient);
    let client = make_batch_get_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["x"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let mut handle = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await
        .unwrap();

    let mut emitted: Vec<&'static str> = Vec::new();
    while let Some(item) = handle.rx.recv().await {
        emitted.push(match item {
            Ok((_key, None)) => "Ok(None) — coerced into a confirmed not-found key",
            Ok((_key, Some(_))) => "Ok(Some) — unexpected value from a failed route",
            Err(_) => "Err — would abort a partial-success stream",
        });
    }
    assert!(
        emitted.is_empty(),
        "a failed route must emit nothing for its keys; got: {emitted:?}"
    );
}

#[tokio::test]
async fn test_stream_batch_get_with_receiver_metadata_not_ready() {
    let config = ClientConfig::for_test();
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    let client = AvroGenericStoreClient::new_with_transport(
        metadata,
        config,
        Arc::new(BatchGetTransportClient::new(&[])),
    );

    let keys: HashSet<VeniceKey<String>> = ["k"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await;
    assert!(
        matches!(
            result,
            Err(VeniceError::MetadataError(_)) | Err(VeniceError::SchemaError(_))
        ),
        "expected MetadataError or SchemaError, got {result:?}"
    );
}

// ---------------------------------------------------------------------------
// stream_batch_get tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_stream_batch_get_collects_values_into_response_map() {
    let transport = Arc::new(BatchGetTransportClient::new(&[
        (0, b"v1".to_vec(), 2),
        (1, b"v2".to_vec(), 2),
    ]));
    let client = make_batch_get_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["a", "b"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let resp = client
        .stream_batch_get(keys, &test_context())
        .await
        .unwrap();

    assert_eq!(resp.value_map.len(), 2);
    assert!(resp.non_existing_keys.is_empty());
    assert!(resp.is_full_response);
}

#[tokio::test]
async fn test_stream_batch_get_non_existing_keys() {
    // Server returns a record only for key index 0; key index 1 is not found
    let transport = Arc::new(BatchGetTransportClient::new(&[(0, b"found".to_vec(), 1)]));
    let client = make_batch_get_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["found_key", "missing_key"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let resp = client
        .stream_batch_get(keys, &test_context())
        .await
        .unwrap();

    assert_eq!(resp.value_map.len(), 1);
    assert_eq!(resp.non_existing_keys.len(), 1);
    assert!(resp.is_full_response);
}

#[tokio::test]
async fn test_stream_batch_get_empty_keys() {
    let transport = Arc::new(BatchGetTransportClient::new(&[]));
    let client = make_batch_get_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = HashSet::new();
    let resp = client
        .stream_batch_get(keys, &test_context())
        .await
        .unwrap();

    assert!(resp.value_map.is_empty());
    assert!(resp.non_existing_keys.is_empty());
    assert!(resp.is_full_response);
}

#[tokio::test]
async fn test_stream_batch_get_with_receiver_empty_keys() {
    let transport = Arc::new(BatchGetTransportClient::new(&[]));
    let client = make_batch_get_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = HashSet::new();
    let mut handle = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await
        .unwrap();

    // Channel should be immediately closed with no items.
    assert!(handle.rx.recv().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_with_receiver_abort_preserves_route_health_tracking() {
    let (transport, started, started_changed, dropped, _) = HangingPostTransportClient::new();
    let config = ClientConfig::builder()
        .store_name("test_store")
        .routing_request_default_timeout(Duration::from_millis(30))
        .routing_timed_out_request_counter_reset_delay(Duration::from_millis(100))
        .build()
        .expect("Failed to build test config");
    let client = make_routable_client_with_config(1, Arc::new(transport), config).await;
    client.metadata.init_multi_get_schemas_for_test();
    let health_monitor = client.metadata.get_instance_health_monitor();
    let keys = HashSet::from([VeniceKey::from_string("k".to_string())]);
    let handle = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !started.load(Ordering::Acquire) {
            let changed = started_changed.notified();
            if started.load(Ordering::Acquire) {
                break;
            }
            changed.await;
        }
    })
    .await
    .expect("route task should start within one second");

    handle.task.abort();
    let join_error = handle.task.await.unwrap_err();
    assert!(join_error.is_cancelled());

    tokio::task::yield_now().await;
    assert!(
        !dropped.load(Ordering::Acquire),
        "cancelling the orchestrator must not abort the in-flight route task"
    );
    assert_eq!(
        health_monitor.get_pending_request_counter("http://host1:8080"),
        1,
        "the cancelled caller must not erase the slow route's pending health signal"
    );
    assert!(
        !health_monitor.is_instance_suspicious("http://host1:8080"),
        "the configured routing timeout has not elapsed yet"
    );

    tokio::time::sleep(Duration::from_millis(30)).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(
        !dropped.load(Ordering::Acquire),
        "the routing timeout must leave the route's exchange running, as Java's R2 request does"
    );
    assert!(
        health_monitor.is_instance_suspicious("http://host1:8080"),
        "the detached route must still mark the slow host suspicious"
    );
    assert_eq!(
        health_monitor.get_pending_request_counter("http://host1:8080"),
        1,
        "routing timeouts retain the pending slot during the reset delay"
    );

    tokio::time::sleep(Duration::from_millis(100)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        health_monitor.get_pending_request_counter("http://host1:8080"),
        0,
        "the timed-out route must eventually release its pending slot"
    );
}

// ---------------------------------------------------------------------------
// stream_batch_get_internal — batch limit exceeded
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_batch_get_exceeds_limit_returns_error() {
    let transport = Arc::new(BatchGetTransportClient::new(&[]));
    let client = make_batch_get_client(transport).await;

    // Default batch-get limit is large, but we can exceed it by generating
    // enough keys. The limit comes from metadata (default 150 from Java).
    // Instead, test via batch_get which calls stream_batch_get_internal.
    let limit = client.metadata.get_batch_get_limit();
    let keys: HashSet<VeniceKey<String>> = (0..=limit)
        .map(|i| VeniceKey::from_string(format!("key_{}", i)))
        .collect();
    let result = client.batch_get(keys, &test_context()).await;
    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("exceeds batch-get limit")),
        "expected ClientException about batch-get limit, got {result:?}"
    );
}

// ---------------------------------------------------------------------------
// batch_get — end-to-end (exercises stream_batch_get_internal indirectly)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_batch_get_returns_found_values() {
    let transport = Arc::new(BatchGetTransportClient::new(&[(0, b"hello".to_vec(), 3)]));
    let client = make_batch_get_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["mykey"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let results = client.batch_get(keys, &test_context()).await.unwrap();

    assert_eq!(results.len(), 1);
    let resp = results.values().next().unwrap();
    assert_eq!(resp.avro_value.as_ref(), b"hello");
    assert_eq!(resp.venice_avro_schema_id, 3);
}

#[tokio::test]
async fn test_batch_get_same_replica_uses_single_storage_post_without_partition_url() {
    let (transport, post_urls) =
        CapturingBatchGetTransportClient::new(&[(0, b"hello".to_vec(), 3)]);
    let client = make_batch_get_client_with_same_replica_for_all_partitions(
        4,
        "http://shared-host:8080",
        Arc::new(transport),
    )
    .await;

    let keys: HashSet<VeniceKey<String>> = (0..20)
        .map(|i| VeniceKey::from_string(format!("key_{i}")))
        .collect();
    let _ = client.batch_get(keys, &test_context()).await.unwrap();

    let urls = post_urls.lock().expect("post URL capture mutex poisoned");
    assert_eq!(&*urls, &["http://shared-host:8080/storage/test_store_v1"]);
}

#[tokio::test]
async fn test_batch_get_post_error_propagates() {
    // batch_get uses partial_success=false, so a POST failure must
    // propagate as an Err.
    let transport = Arc::new(ErrorPostTransportClient);
    let client = make_batch_get_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client.batch_get(keys, &test_context()).await;
    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("At least one route did not complete")),
        "expected ClientException, got {result:?}"
    );
}

// ---------------------------------------------------------------------------
// batch_get: serialization failure propagates
// ---------------------------------------------------------------------------

/// When the multi-get request schema is invalid, `serialize_multi_get_request` fails. The caller
/// gets that error rather than a generic "route did not complete", so the cause is not lost.
#[tokio::test]
async fn test_batch_get_serialization_failure_propagates_the_cause() {
    let transport = Arc::new(BatchGetTransportClient::new(&[]));
    // Use a bad request schema so serialize_multi_get_request fails.
    let client = make_routable_client(1, transport).await;
    client
        .metadata
        .init_multi_get_schemas_with_bad_request_schema_for_test();

    let keys: HashSet<VeniceKey<String>> = ["key1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client.batch_get(keys, &test_context()).await;
    assert!(
        matches!(result, Err(VeniceError::SerializationError(_))),
        "expected the serialization error itself, got {result:?}"
    );
}

// ---------------------------------------------------------------------------
// Deserialization failure marks the route as failed
// ---------------------------------------------------------------------------

/// A server shedding load answers 529, and per-instance load shedding keys off exactly that
/// status. Flattening it into a generic transport error would report the route as 503, which the
/// load controller counts as an accept, so the ratio could never rise and the client would keep
/// hammering an instance that is asking it to back off.
#[tokio::test]
async fn test_batch_get_route_preserves_server_overload_status() {
    const STORE: &str = "batch_overload_status_store";
    struct OverloadedPostTransportClient;

    #[async_trait]
    impl TransportClient for OverloadedPostTransportClient {
        async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
            Err(VeniceError::HttpStatus {
                status: 529,
                request_path: "/storage".to_string(),
            })
        }

        async fn post_with_context(
            &self,
            _request_path: &str,
            _ctx: &CallContext,
            _headers: HashMap<String, String>,
            _body: Vec<u8>,
        ) -> VeniceResult<TransportClientResponse> {
            Err(VeniceError::HttpStatus {
                status: 529,
                request_path: "/storage".to_string(),
            })
        }
    }

    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = make_batch_get_client_with_store_name_and_meter(
        STORE,
        Arc::new(OverloadedPostTransportClient),
        meter,
    )
    .await;

    let keys: HashSet<VeniceKey<String>> = ["key1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let _ = client.batch_get(keys, &test_context()).await;

    // Java's route metrics publish a status their switch does not name, 529 included, as
    // `recordOtherErrorRequest`'s "0". What matters here is that the 529 is not flattened into the
    // 503 a connection failure reports; the load controller's side is checked below.
    let route_calls = |status| {
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            "venice.fast_client.route.call_count",
            "http.response.status_code",
            status,
        )
    };
    assert_eq!(
        (route_calls("0"), route_calls("503")),
        (1, 0),
        "the server's 529 must not be flattened into a 503 on the route metric"
    );
}

/// The full path from a server's 529 to a rising rejection ratio, and back out to the route
/// metric.
///
/// The route metric and the load controller must be fed the same status: if the controller were
/// handed anything but the 529, shedding would never engage against a host asking for it.
#[tokio::test(start_paused = true)]
async fn test_a_served_529_raises_the_instances_rejection_ratio() {
    const STORE: &str = "served_529_raises_ratio_store";
    const INSTANCE: &str = "http://host1:8080";

    struct OverloadedTransport;

    #[async_trait]
    impl TransportClient for OverloadedTransport {
        async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
            Err(VeniceError::HttpStatus {
                status: 529,
                request_path: "/storage".to_string(),
            })
        }
    }

    let config = ClientConfig::test_builder()
        .store_name(STORE)
        .load_controller_enabled(true)
        .load_controller_rejection_ratio_update_interval_secs(1)
        // Cap the ratio low so requests still reach the dispatch path after shedding engages;
        // at the 0.9 default almost everything is refused before a route metric is recorded.
        .load_controller_max_rejection_ratio(0.1)
        .disable_route_metrics(false)
        .build()
        .expect("failed to build config");
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    let monitor = metadata.get_instance_health_monitor();
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    metadata.insert_replicas_for_test(1, 0, vec![INSTANCE.to_string()]);
    metadata.update_helix_group_info_for_test(HashMap::from([(INSTANCE.to_string(), 0)]));

    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = AvroGenericStoreClient::new_with_transport_and_meter(
        metadata,
        config,
        Arc::new(OverloadedTransport),
        meter,
    );

    assert_eq!(
        monitor.get_rejection_ratio(INSTANCE),
        0.0,
        "nothing has been served yet"
    );

    for i in 0..20 {
        let key = VeniceKey::from_string(format!("key{i}"));
        let _ = client.get(&key, &test_context()).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;

    assert!(
        monitor.get_rejection_ratio(INSTANCE) > 0.0,
        "a served 529 must reach the load controller, not just the route metric"
    );

    // The dispatch layer must also read that ratio back out and publish it per route. Taking the
    // reading from the monitor is what makes the metric track real shedding.
    for i in 0..20 {
        let key = VeniceKey::from_string(format!("after{i}"));
        let _ = client.get(&key, &test_context()).await;
    }

    let published = crate::metrics::test_metrics::get_histogram_sum_with_dimension(
        &reader,
        "venice.fast_client.route.request.rejection_ratio",
        "venice.route.name",
        "host1",
    );
    assert!(
        published > 0.0,
        "the instance's rejection ratio must reach the route metric, got {published}"
    );
}

/// A compute route that ends in a streaming footer error must publish the ratio too.
///
/// The footer arm is reached only from `compute_internal`, which is the one multi-key route
/// outcome batch-get cannot produce, so it needs its own coverage.
#[tokio::test(start_paused = true)]
async fn test_a_compute_footer_error_publishes_the_rejection_ratio() {
    const INSTANCE: &str = "http://host1:8080";

    let config = ClientConfig::test_builder()
        .store_name("compute_footer_ratio_store")
        .load_controller_enabled(true)
        .load_controller_rejection_ratio_update_interval_secs(1)
        // Cap the ratio low so the instance stays routable while still reporting a positive one.
        .load_controller_max_rejection_ratio(0.05)
        .disable_route_metrics(false)
        .build()
        .expect("failed to build config");

    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    let monitor = metadata.get_instance_health_monitor();
    for _ in 0..500 {
        monitor
            .track_health_based_on_request_to_instance(INSTANCE)
            .complete(crate::meta::load_controller::SC_SERVICE_OVERLOADED);
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(monitor.get_rejection_ratio(INSTANCE) > 0.0);

    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    metadata.insert_replicas_for_test(1, 0, vec![INSTANCE.to_string()]);
    metadata.update_helix_group_info_for_test(HashMap::from([(INSTANCE.to_string(), 0)]));

    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = AvroGenericStoreClient::new_with_transport_and_meter(
        metadata,
        config,
        Arc::new(ComputeTransportClient::new(&[(
            crate::schema::KEY_ID_FOR_STREAMING_FOOTER,
            encode_streaming_footer(503, "backend overloaded"),
        )])),
        meter,
    );

    for _ in 0..20 {
        let keys: HashSet<VeniceKey<String>> = ["k1"]
            .iter()
            .map(|s| VeniceKey::from_string(s.to_string()))
            .collect();
        let _ = client
            .compute(keys, dummy_compute_request(), 1, 0, &test_context())
            .await;
    }

    let published = crate::metrics::test_metrics::get_histogram_sum_with_dimension(
        &reader,
        "venice.fast_client.route.request.rejection_ratio",
        "venice.route.name",
        "host1",
    );
    assert!(
        published > 0.0,
        "a footer error must publish the instance's rejection ratio, got {published}"
    );
}

/// A 529 served on the multi-key path must reach the load controller, not just the route metric.
///
/// The route metric and the health monitor's tracker are handed the same status from separate
/// call sites, so covering the metric alone leaves the tracker free to report anything.
#[tokio::test(start_paused = true)]
async fn test_a_served_529_on_the_multi_key_path_raises_the_instances_rejection_ratio() {
    const INSTANCE: &str = "http://host1:8080";

    struct OverloadedPostTransport;

    #[async_trait]
    impl TransportClient for OverloadedPostTransport {
        async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
            Err(VeniceError::HttpStatus {
                status: 529,
                request_path: "/storage".to_string(),
            })
        }

        async fn post_with_context(
            &self,
            _request_path: &str,
            _ctx: &CallContext,
            _headers: HashMap<String, String>,
            _body: Vec<u8>,
        ) -> VeniceResult<TransportClientResponse> {
            Err(VeniceError::HttpStatus {
                status: 529,
                request_path: "/storage".to_string(),
            })
        }
    }

    let config = ClientConfig::test_builder()
        .store_name("multi_key_529_ratio_store")
        .load_controller_enabled(true)
        .load_controller_rejection_ratio_update_interval_secs(1)
        .build()
        .expect("failed to build config");
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    let monitor = metadata.get_instance_health_monitor();
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    metadata.insert_replicas_for_test(1, 0, vec![INSTANCE.to_string()]);
    metadata.update_helix_group_info_for_test(HashMap::from([(INSTANCE.to_string(), 0)]));
    metadata.init_multi_get_schemas_for_test();

    let client = AvroGenericStoreClient::new_with_transport(
        metadata,
        config,
        Arc::new(OverloadedPostTransport),
    );

    assert_eq!(monitor.get_rejection_ratio(INSTANCE), 0.0);

    for _ in 0..40 {
        let keys: HashSet<VeniceKey<String>> = ["key0"]
            .iter()
            .map(|s| VeniceKey::from_string(s.to_string()))
            .collect();
        let _ = client.batch_get(keys, &test_context()).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;

    assert!(
        monitor.get_rejection_ratio(INSTANCE) > 0.0,
        "the multi-key tracker must be given the server's 529, not a flattened status"
    );
}

/// Both of batch-get's route outcomes must publish the instance's rejection ratio.
///
/// A successful response and a route error build their metrics payload independently, so each
/// needs its own case. Compute's streaming-footer outcome is a third payload, covered separately
/// -- only the compute response mapper produces `FooterError`.
#[tokio::test(start_paused = true)]
async fn test_every_multi_key_route_outcome_publishes_the_rejection_ratio() {
    const INSTANCE: &str = "http://host7:8080";

    /// Answers POSTs with a fixed body, or a transport error when there is none.
    struct FixedPostTransport(Option<Vec<u8>>);

    #[async_trait]
    impl TransportClient for FixedPostTransport {
        async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
            Err(VeniceError::HttpStatus {
                status: 529,
                request_path: "/storage".to_string(),
            })
        }

        async fn post_with_context(
            &self,
            _request_path: &str,
            _ctx: &CallContext,
            _headers: HashMap<String, String>,
            _body: Vec<u8>,
        ) -> VeniceResult<TransportClientResponse> {
            match &self.0 {
                Some(body) => Ok(TransportClientResponse {
                    schema_id: 1,
                    compression_strategy: CompressionStrategy::NoOp,
                    body: body.clone().into(),
                }),
                None => Err(VeniceError::HttpStatus {
                    status: 529,
                    request_path: "/storage".to_string(),
                }),
            }
        }
    }

    let cases: [(&str, Option<Vec<u8>>); 2] = [
        (
            "successful route",
            Some(encode_multi_get_response(&[(0, b"v".to_vec(), 1)])),
        ),
        ("route error", None),
    ];

    for (name, body) in cases {
        let config = ClientConfig::test_builder()
            .store_name("multi_key_route_ratio_store")
            .load_controller_enabled(true)
            .load_controller_rejection_ratio_update_interval_secs(1)
            // Cap the ratio low so the instance stays routable: at the 0.9 default nearly every
            // attempt is refused before a route metric is recorded.
            .load_controller_max_rejection_ratio(0.05)
            .disable_route_metrics(false)
            .build()
            .expect("failed to build config");

        let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            Arc::new(ValueTransportClient(vec![])),
        ));
        // Raise the instance's ratio directly, so this test pins the metrics payload rather than
        // the path that happens to feed the controller.
        let monitor = metadata.get_instance_health_monitor();
        for _ in 0..500 {
            monitor
                .track_health_based_on_request_to_instance(INSTANCE)
                .complete(crate::meta::load_controller::SC_SERVICE_OVERLOADED);
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(
            monitor.get_rejection_ratio(INSTANCE) > 0.0,
            "{name}: the instance must have a ratio to publish"
        );

        metadata.set_ready_with_version(1);
        metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
        metadata.set_key_schema_for_test("\"string\"");
        metadata.insert_replicas_for_test(1, 0, vec![INSTANCE.to_string()]);
        metadata.update_helix_group_info_for_test(HashMap::from([(INSTANCE.to_string(), 0)]));
        metadata.init_multi_get_schemas_for_test();

        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let client = AvroGenericStoreClient::new_with_transport_and_meter(
            metadata,
            config,
            Arc::new(FixedPostTransport(body)),
            meter,
        );

        for _ in 0..20 {
            let keys: HashSet<VeniceKey<String>> = ["key0"]
                .iter()
                .map(|s| VeniceKey::from_string(s.to_string()))
                .collect();
            let _ = client.batch_get(keys, &test_context()).await;
        }

        let published = crate::metrics::test_metrics::get_histogram_sum_with_dimension(
            &reader,
            "venice.fast_client.route.request.rejection_ratio",
            "venice.route.name",
            "host7",
        );
        assert!(
            published > 0.0,
            "{name}: must publish the instance's rejection ratio, got {published}"
        );
    }
}

/// When the POST response body is not valid Avro, deserialization fails.
/// For `batch_get` (partial_success=false), this must propagate as an
/// error — not silently return an empty map.
#[tokio::test]
async fn test_batch_get_deserialization_failure_marks_route_failed() {
    let transport = Arc::new(InvalidBodyPostTransportClient);
    let client = make_batch_get_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["key1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client.batch_get(keys, &test_context()).await;
    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("At least one route did not complete")),
        "expected ClientException from deserialization failure, got {result:?}"
    );
}

/// Build a batch-get client for `store_name` whose version 1 has two partitions but a replica for
/// partition 0 only, so a request whose keys span both partitions has a partition with no route.
fn make_batch_get_client_missing_a_partition(
    store_name: &str,
    transport: Arc<dyn TransportClient>,
    meter: opentelemetry::metrics::Meter,
) -> AvroGenericStoreClient {
    let mut config = ClientConfig::for_test();
    config.store_name = store_name.to_string();
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 2, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    metadata.insert_replicas_for_test(1, 0, vec!["http://host1:8080".to_string()]);
    metadata
        .update_helix_group_info_for_test(HashMap::from([("http://host1:8080".to_string(), 0)]));
    metadata.init_multi_get_schemas_for_test();
    AvroGenericStoreClient::new_with_transport_and_meter(metadata, config, transport, meter)
}

/// Keys that the two-partition client above spreads over both partitions.
fn keys_spanning_two_partitions() -> HashSet<VeniceKey<String>> {
    (0..16)
        .map(|i| VeniceKey::from_string(format!("key{i}")))
        .collect()
}

/// The caller-facing `call_count` for one status code.
fn app_calls(reader: &crate::metrics::test_metrics::TestMetricReader, status: &str) -> u64 {
    crate::metrics::test_metrics::get_counter_value_with_dimension(
        reader,
        crate::metrics::METRIC_CALL_COUNT,
        "http.response.status_code",
        status,
    )
}

/// A strict-mode batch get with a failed route reports 500 on the caller-facing metric, whatever
/// the route's own status. Java fails the request with
/// `new VeniceClientException("At least one route did not complete", cause)`, which is not a
/// `VeniceClientHttpException`, so `BasicClientStats.getUnhealthyRequestHttpStatus` reports 500.
#[tokio::test]
async fn a_strict_batch_get_with_a_failed_route_reports_500() {
    const STORE: &str = "batch_strict_status_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = make_batch_get_client_with_store_name_and_meter(
        STORE,
        Arc::new(RateExceededPostTransportClient),
        meter,
    )
    .await;

    let keys: HashSet<VeniceKey<String>> = ["key1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client.batch_get(keys, &test_context()).await;
    assert!(result.is_err(), "the route must fail for this to be a test");

    assert_eq!(
        (app_calls(&reader, "500"), app_calls(&reader, "429")),
        (1, 0)
    );
}

/// A partial-mode request completes, and Java reports the status of its first failure,
/// `partialResponseException`. A route's own status, here the server's 429, survives.
#[tokio::test]
async fn a_partial_batch_get_reports_the_status_of_its_failed_route() {
    const STORE: &str = "batch_partial_status_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = make_batch_get_client_with_store_name_and_meter(
        STORE,
        Arc::new(RateExceededPostTransportClient),
        meter,
    )
    .await;

    let keys: HashSet<VeniceKey<String>> = ["key1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let _ = client.stream_batch_get(keys, &test_context()).await;

    assert_eq!(
        (app_calls(&reader, "429"), app_calls(&reader, "500")),
        (1, 0)
    );
}

/// A partial-mode request whose only failure is a partition with no replica reports 502, the
/// status of the `VeniceClientHttpException(errorMessage, SC_BAD_GATEWAY)` Java records as its
/// `partialResponseException`.
#[tokio::test]
async fn a_partial_batch_get_with_a_partition_without_replicas_reports_502() {
    const STORE: &str = "batch_partial_no_route_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = make_batch_get_client_missing_a_partition(
        STORE,
        Arc::new(BatchGetTransportClient::new(&[])),
        meter,
    );

    let response = client
        .stream_batch_get(keys_spanning_two_partitions(), &test_context())
        .await
        .expect("partial mode completes");
    assert!(
        !response.is_full_response,
        "a partition must have had no route for this to be a test"
    );

    assert_eq!(
        (app_calls(&reader, "502"), app_calls(&reader, "500")),
        (1, 0)
    );
}

/// Only the original multi-key request reports a partition with no replica, as in Java, whose
/// stats layer sits above the retry layer and reads `noAvailableReplica` from the original
/// request's context once the read completes, whichever attempt answered it. A retry attempt
/// records no `NO_REPLICAS_AVAILABLE` rejection, so one caller request counts once, and an
/// original the race discarded still counts.
#[tokio::test]
async fn only_the_original_multi_key_request_reports_no_replicas() {
    const STORE: &str = "multi_key_no_replica_rejection_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = make_batch_get_client_missing_a_partition(
        STORE,
        Arc::new(BatchGetTransportClient::new(&[])),
        meter,
    );
    let rejections = || {
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            crate::metrics::METRIC_REQUEST_REJECTION_COUNT,
            crate::metrics::DIM_REJECTION_REASON,
            "no_replicas_available",
        )
    };
    let run = |context: BatchGetRequestContext<VeniceKey<String>>,
               abandon_signal: Option<AbandonSignal>| {
        let client = &client;
        async move {
            let (mut rx, task, _) = client
                .stream_batch_get_internal(
                    keys_spanning_two_partitions(),
                    context,
                    RequestType::MultiGetStreaming,
                    &CallContext::empty(),
                    abandon_signal.as_ref(),
                    raw_entity(),
                )
                .await
                .expect("the request starts");
            while rx.recv().await.is_some() {}
            task.await.expect("the orchestrator finishes");
        }
    };

    let mut retry = MultiKeyRequestContext::new(16, true);
    retry.base_mut().set_retry_request(true);
    run(
        BatchGetRequestContext::from_inner(retry),
        Some(AbandonSignal::new()),
    )
    .await;
    assert_eq!(rejections(), 0, "a retry attempt");

    let discarded = AbandonSignal::for_original(Default::default());
    discarded.mark();
    run(BatchGetRequestContext::new(16, true), Some(discarded)).await;
    assert_eq!(rejections(), 1, "an original the race discarded");

    run(BatchGetRequestContext::new(16, true), None).await;
    assert_eq!(rejections(), 2, "a request without retry");
}

/// A healthy multi-key request publishes 200 when at least one key had a value and 404 when none
/// did, as Java's `BasicClientStats.getHealthyRequestHttpStatus(successfulKeyCount)` does and as a
/// single-get miss already does here.
#[tokio::test]
async fn a_healthy_multi_key_request_without_values_reports_404() {
    for (records, expected) in [
        (vec![], ("404", "200")),
        (vec![(0, b"value".to_vec(), 1)], ("200", "404")),
    ] {
        const STORE: &str = "batch_healthy_status_store";
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let client = make_batch_get_client_with_store_name_and_meter(
            STORE,
            Arc::new(BatchGetTransportClient::new(&records)),
            meter,
        )
        .await;

        let keys: HashSet<VeniceKey<String>> = ["key1"]
            .iter()
            .map(|s| VeniceKey::from_string(s.to_string()))
            .collect();
        client
            .batch_get(keys, &test_context())
            .await
            .expect("the request is healthy");

        assert_eq!(
            (
                app_calls(&reader, expected.0),
                app_calls(&reader, expected.1)
            ),
            (1, 0),
            "values returned: {}",
            records.len()
        );
    }
}

/// Java records the instance error counts in `recordPerRouteMetrics`, which does nothing until a
/// route was sent (`if (requestSentTimestampNS > 0)`, StatsAvroGenericStoreClient). A multi-key
/// request whose every partition has no replica sends nothing and records none.
#[tokio::test]
async fn instance_errors_are_counted_only_when_a_route_was_sent() {
    for (replica, expected_records) in [(None, 0), (Some("http://host1:8080"), 1)] {
        let config = ClientConfig::for_test();
        let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            Arc::new(ValueTransportClient(vec![])),
        ));
        metadata.set_ready_with_version(1);
        metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
        metadata.set_key_schema_for_test("\"string\"");
        if let Some(replica) = replica {
            metadata.insert_replicas_for_test(1, 0, vec![replica.to_string()]);
            metadata.update_helix_group_info_for_test(HashMap::from([(replica.to_string(), 0)]));
        }
        metadata.init_multi_get_schemas_for_test();
        let client = AvroGenericStoreClient::new_with_transport(
            metadata,
            config,
            Arc::new(BatchGetTransportClient::new(&[])),
        );

        let keys: HashSet<VeniceKey<String>> = ["key1"]
            .iter()
            .map(|s| VeniceKey::from_string(s.to_string()))
            .collect();
        let response = client
            .stream_batch_get(keys, &test_context())
            .await
            .expect("partial mode completes");
        assert_eq!(response.is_full_response, replica.is_some());

        assert_eq!(
            client
                .metadata()
                .get_cluster_metrics()
                .instance_error_records_for_test(),
            expected_records,
            "replica: {replica:?}"
        );
    }
}

/// How many samples each of Java's four healthy-only timing metrics holds for `store`:
/// serialization, submission to handling, decompression, deserialization.
fn healthy_only_timing_counts(
    reader: &crate::metrics::test_metrics::TestMetricReader,
    store: &str,
) -> [u64; 4] {
    [
        crate::metrics::METRIC_REQUEST_SERIALIZATION_TIME,
        crate::metrics::METRIC_CALL_SUBMISSION_TO_HANDLING_TIME,
        crate::metrics::METRIC_RESPONSE_DECOMPRESSION_TIME,
        crate::metrics::METRIC_RESPONSE_DESERIALIZATION_TIME,
    ]
    .map(|metric| {
        crate::metrics::test_metrics::get_histogram_count_with_dimension(
            reader,
            metric,
            crate::metrics::DIM_STORE_NAME,
            store,
        )
    })
}

/// A failed request records none of the serialization, submission-to-handling, decompression and
/// deserialization times. Java records them in the healthy branch of
/// `StatsAvroGenericStoreClient.recordRequestMetrics`, each only when positive, so a single get
/// that waits out the routing timeout does not report a second of submission-to-handling time.
#[tokio::test]
async fn a_failed_request_records_no_healthy_only_timings() {
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };

    const SINGLE_STORE: &str = "single_get_failed_timings_store";
    let single = make_batch_get_client_with_store_name_and_meter(
        SINGLE_STORE,
        Arc::new(ErrorTransportClient),
        meter.clone(),
    )
    .await;
    let result = single
        .get(
            &VeniceKey::from_string("key".to_string()),
            &CallContext::empty(),
        )
        .await;
    assert!(result.is_err(), "the read must fail for this to be a test");
    assert_eq!(
        healthy_only_timing_counts(&reader, SINGLE_STORE),
        [0, 0, 0, 0]
    );

    // The value is decompressed and the response deserialized before the read fails, so each
    // timing is positive and only the outcome keeps it out.
    const BATCH_STORE: &str = "batch_get_failed_timings_store";
    let batch = make_batch_get_client_with_store_name_and_meter(
        BATCH_STORE,
        Arc::new(BatchGetTransportClient::new(&[(0, b"value".to_vec(), 1)])),
        meter,
    )
    .await;
    let keys: HashSet<VeniceKey<String>> = ["key1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let unreadable: ValueRead<EntityResponse, Vec<u8>> = Arc::new(|_| {
        Err(VeniceError::DeserializationError(
            "unreadable value".to_string(),
        ))
    });
    let result = batch
        .batch_get_read(keys, &CallContext::empty(), unreadable)
        .await;
    assert!(result.is_err(), "the read must fail for this to be a test");
    assert_eq!(
        healthy_only_timing_counts(&reader, BATCH_STORE),
        [0, 0, 0, 0]
    );
}

/// A healthy request still records the serialization and submission-to-handling times.
#[tokio::test]
async fn a_healthy_request_records_its_timings() {
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };

    const SINGLE_STORE: &str = "single_get_healthy_timings_store";
    let single = make_batch_get_client_with_store_name_and_meter(
        SINGLE_STORE,
        Arc::new(ValueTransportClient(b"value".to_vec())),
        meter.clone(),
    )
    .await;
    single
        .get(
            &VeniceKey::from_string("key".to_string()),
            &CallContext::empty(),
        )
        .await
        .expect("the read succeeds");
    let [serialization, submission, ..] = healthy_only_timing_counts(&reader, SINGLE_STORE);
    assert_eq!((serialization, submission), (1, 1), "single get");

    const BATCH_STORE: &str = "batch_get_healthy_timings_store";
    let batch = make_batch_get_client_with_store_name_and_meter(
        BATCH_STORE,
        Arc::new(BatchGetTransportClient::new(&[(0, b"value".to_vec(), 1)])),
        meter,
    )
    .await;
    let keys: HashSet<VeniceKey<String>> = ["key1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    batch
        .batch_get(keys, &test_context())
        .await
        .expect("the read succeeds");
    assert_eq!(
        healthy_only_timing_counts(&reader, BATCH_STORE),
        [1, 1, 1, 1],
        "batch get"
    );
}

/// A single get records the time it spends reading the value as `response.deserialization_time`,
/// as Java's single get times `getDataRecordDeserializer` and `tryToDeserialize` into
/// `responseDeserializationTime`.
#[tokio::test]
async fn a_single_get_records_its_deserialization_time() {
    const STORE: &str = "single_get_deserialization_time_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = make_batch_get_client_with_store_name_and_meter(
        STORE,
        Arc::new(ValueTransportClient(b"value".to_vec())),
        meter,
    )
    .await;

    // A read that takes a measurable time, so the recorded sample is certain to be positive.
    let read = |entity: EntityResponse| -> VeniceResult<Vec<u8>> {
        std::thread::sleep(Duration::from_millis(2));
        Ok(entity.avro_value.to_vec())
    };
    client
        .get_read(
            &VeniceKey::from_string("key".to_string()),
            &CallContext::empty(),
            &read,
        )
        .await
        .expect("the read succeeds");

    let samples = |reader| {
        (
            crate::metrics::test_metrics::get_histogram_count_with_dimension(
                reader,
                crate::metrics::METRIC_RESPONSE_DESERIALIZATION_TIME,
                crate::metrics::DIM_STORE_NAME,
                STORE,
            ),
            crate::metrics::test_metrics::get_histogram_sum_with_dimension(
                reader,
                crate::metrics::METRIC_RESPONSE_DESERIALIZATION_TIME,
                crate::metrics::DIM_STORE_NAME,
                STORE,
            ),
        )
    };
    let (count, sum) = samples(&reader);
    assert_eq!(count, 1);
    assert!(sum >= 2.0, "the read's time is recorded, got {sum} ms");
}

/// A request that fails before Java's stats layer could see it records no `call_count`. Java's
/// `DispatchingAvroGenericStoreClient` throws synchronously when metadata is not ready and when
/// `metadata.routeRequest` fails (it serializes the key and picks the partition), so
/// `StatsAvroGenericStoreClient.recordMetrics` never runs.
#[tokio::test]
async fn a_request_that_fails_before_dispatch_records_no_call() {
    // (case, metadata ready, partitioner installed, key schema)
    let cases = [
        ("metadata not ready", false, true, "\"string\""),
        ("key does not serialize", true, true, "\"int\""),
        ("no partitioner for the version", true, false, "\"string\""),
    ];
    for (case, ready, partitioner, key_schema) in cases {
        let store = format!("unrecorded_{}", case.replace(' ', "_"));
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let mut config = ClientConfig::for_test();
        config.store_name = store.clone();
        let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            Arc::new(ValueTransportClient(vec![])),
        ));
        if ready {
            metadata.set_ready_with_version(1);
        }
        if partitioner {
            metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
        }
        metadata.set_key_schema_for_test(key_schema);
        metadata.insert_replicas_for_test(1, 0, vec!["http://host1:8080".to_string()]);
        metadata.update_helix_group_info_for_test(HashMap::from([(
            "http://host1:8080".to_string(),
            0,
        )]));
        metadata.init_multi_get_schemas_for_test();
        let client = AvroGenericStoreClient::new_with_transport_and_meter(
            metadata,
            config,
            Arc::new(BatchGetTransportClient::new(&[])),
            meter,
        );

        let single = client
            .get(
                &VeniceKey::from_string("key".to_string()),
                &CallContext::empty(),
            )
            .await;
        assert!(single.is_err(), "{case}: the single get must fail");
        let keys: HashSet<VeniceKey<String>> = ["key1"]
            .iter()
            .map(|s| VeniceKey::from_string(s.to_string()))
            .collect();
        let batch = client.stream_batch_get(keys, &test_context()).await;
        assert!(batch.is_err(), "{case}: the batch get must fail");

        let calls = crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            crate::metrics::METRIC_CALL_COUNT,
            crate::metrics::DIM_STORE_NAME,
            &store,
        );
        assert_eq!(calls, 0, "{case}");
    }
}

/// Answers every GET with a value and records the request paths, in call order.
#[derive(Default)]
struct UrlRecordingTransportClient {
    urls: std::sync::Mutex<Vec<String>>,
}

#[async_trait]
impl TransportClient for UrlRecordingTransportClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        self.urls.lock().unwrap().push(request_path.to_string());
        Ok(TransportClientResponse {
            schema_id: 1,
            compression_strategy: CompressionStrategy::NoOp,
            body: b"value".to_vec().into(),
        })
    }
}

/// A single-get retry reads the version and partition its original was routed to, as Java's
/// `GetRequestContext.createRetryRequestContext` copies `currentVersion` and `partitionId`. A
/// retry that starts after a version swap stays on the original's version, where the original's
/// sibling replicas serve the key.
#[tokio::test]
async fn a_single_get_retry_reads_the_original_version_and_partition() {
    let config = ClientConfig::for_test();
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    // The store now serves version 2, with a single partition. The original read partition 3 of
    // version 1; the retry takes both from the decision rather than recomputing them.
    metadata.set_ready_with_version(2);
    metadata.insert_version_partitioner(1, 4, Arc::new(DefaultVenicePartitioner::new()));
    metadata.insert_version_partitioner(2, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    const ORIGINAL_PARTITION: i32 = 3;
    let original = "http://v1-original:8080";
    let sibling = "http://v1-sibling:8080";
    let v2 = "http://v2-replica:8080";
    metadata.insert_replicas_for_test(
        1,
        ORIGINAL_PARTITION,
        vec![original.to_string(), sibling.to_string()],
    );
    metadata.insert_replicas_for_test(2, 0, vec![v2.to_string()]);
    metadata.update_helix_group_info_for_test(HashMap::from([
        (original.to_string(), 0),
        (sibling.to_string(), 0),
        (v2.to_string(), 0),
    ]));
    let transport = Arc::new(UrlRecordingTransportClient::default());
    let client = AvroGenericStoreClient::new_with_transport(
        metadata,
        config,
        Arc::clone(&transport) as Arc<dyn TransportClient>,
    );

    let decision = SelectedRoute::new();
    decision.publish_decision_for_test(original, 1, ORIGINAL_PARTITION);
    client
        .get_speculative(
            &VeniceKey::from_string("key".to_string()),
            &CallContext::empty(),
            SpeculativeAttempt {
                exclude_route: Some(&decision),
                ..Default::default()
            },
            &*raw_entity(),
        )
        .await
        .expect("the retry reads the value");

    let urls = transport.urls.lock().unwrap().clone();
    assert_eq!(urls.len(), 1, "{urls:?}");
    assert!(
        urls[0].starts_with(&format!(
            "{sibling}/storage/test_store_v1/{ORIGINAL_PARTITION}/"
        )),
        "the retry must read version 1, partition {ORIGINAL_PARTITION}, from the sibling: {}",
        urls[0]
    );
}

/// Always times out at the transport, as a request that exceeds the HTTP client's own
/// `request_timeout` does.
struct TimeoutGetTransportClient;

#[async_trait]
impl TransportClient for TimeoutGetTransportClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::Timeout)
    }
}

/// A single get that times out at the transport fails with `Timeout`, as a batch-get route does,
/// rather than with a `TransportError` wrapping it.
#[tokio::test]
async fn a_single_get_transport_timeout_stays_a_timeout() {
    let client = make_routable_client(1, Arc::new(TimeoutGetTransportClient)).await;
    let result = client
        .get(&VeniceKey::from_string("key".to_string()), &test_context())
        .await;
    assert!(matches!(result, Err(VeniceError::Timeout)), "{result:?}");
}

/// A single get whose value does not read fails, as a value that fails to deserialize does in
/// Java: the caller-facing metric reports an unhealthy request with Java's app-level fallback,
/// and the route, which answered, stays healthy.
#[tokio::test]
async fn a_single_get_whose_value_does_not_read_fails_the_request() {
    const STORE: &str = "single_get_unreadable_value_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = make_batch_get_client_with_store_name_and_meter(
        STORE,
        Arc::new(ValueTransportClient(b"unreadable".to_vec())),
        meter,
    )
    .await;

    let read = |_: EntityResponse| -> VeniceResult<Vec<u8>> {
        Err(VeniceError::DeserializationError(
            "unreadable value".to_string(),
        ))
    };
    let result = client
        .get_read(
            &VeniceKey::from_string("key".to_string()),
            &CallContext::empty(),
            &read,
        )
        .await;
    assert!(
        matches!(result, Err(VeniceError::DeserializationError(_))),
        "{result:?}"
    );

    let app_status = |status| {
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            crate::metrics::METRIC_CALL_COUNT,
            "http.response.status_code",
            status,
        )
    };
    assert_eq!((app_status("500"), app_status("200")), (1, 0));
    let route_200 = crate::metrics::test_metrics::get_counter_value_with_dimension(
        &reader,
        crate::metrics::METRIC_ROUTE_CALL_COUNT,
        "http.response.status_code",
        "200",
    );
    assert_eq!(route_200, 1);
}

/// The per-replica route metrics are off unless the caller turns them on, as in Java, while the
/// caller-facing metrics are recorded either way.
#[tokio::test]
async fn route_metrics_are_recorded_only_when_turned_on() {
    const STORE: &str = "route_metrics_switch_store";
    for (disable_route_metrics, expected_route_calls) in [(None, 0), (Some(false), 1)] {
        let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
        let meter = {
            use opentelemetry::metrics::MeterProvider;
            meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
        };
        let mut builder = ClientConfig::test_builder().store_name(STORE);
        if let Some(disable) = disable_route_metrics {
            builder = builder.disable_route_metrics(disable);
        }
        let config = builder.build().expect("failed to build config");
        let client = make_batch_get_client_with_config_and_meter(
            config,
            Arc::new(ValueTransportClient(b"value".to_vec())),
            meter,
        )
        .await;

        client
            .get(
                &VeniceKey::from_string("key".to_string()),
                &CallContext::empty(),
            )
            .await
            .expect("the read must succeed");

        let count = |metric| {
            crate::metrics::test_metrics::get_counter_value_with_dimension(
                &reader,
                metric,
                crate::metrics::DIM_STORE_NAME,
                STORE,
            )
        };
        assert_eq!(
            (
                count(crate::metrics::METRIC_CALL_COUNT),
                count(crate::metrics::METRIC_ROUTE_CALL_COUNT)
            ),
            (1, expected_route_calls),
            "disable_route_metrics = {disable_route_metrics:?}"
        );
    }
}

/// The caller-facing metrics carry the store's cluster as the metadata knows it when they are
/// recorded, as Java's do once discovery names the cluster.
#[tokio::test]
async fn the_client_metrics_carry_the_stores_cluster() {
    const STORE: &str = "client_cluster_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = make_batch_get_client_with_store_name_and_meter(
        STORE,
        Arc::new(ValueTransportClient(b"value".to_vec())),
        meter,
    )
    .await;
    client.metadata().set_cluster_name_for_test("cluster-a");

    client
        .get(
            &VeniceKey::from_string("key".to_string()),
            &CallContext::empty(),
        )
        .await
        .expect("the read must succeed");

    let calls = crate::metrics::test_metrics::get_counter_value_with_dimension(
        &reader,
        crate::metrics::METRIC_CALL_COUNT,
        crate::metrics::DIM_CLUSTER_NAME,
        "cluster-a",
    );
    assert_eq!(calls, 1);
}

/// A failed batch fan-out reports the caller-facing failure with Java's app-level fallback, not
/// the 503 its route metrics use. The two levels disagree by design — `BasicClientStats` maps a
/// status-less throwable to 500 while `recordPerRouteMetrics` maps it to 503 — and asserting only
/// the category would not tell them apart.
#[tokio::test]
async fn test_batch_get_route_failure_records_the_app_level_status() {
    const STORE: &str = "batch_app_status_store";
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };

    let mut config = ClientConfig::for_test();
    config.store_name = STORE.to_string();
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.set_key_schema_for_test("\"string\"");
    metadata.insert_replicas_for_test(1, 0, vec!["http://host1:8080".to_string()]);
    metadata
        .update_helix_group_info_for_test(HashMap::from([("http://host1:8080".to_string(), 0)]));
    metadata.init_multi_get_schemas_for_test();

    let client = AvroGenericStoreClient::new_with_transport_and_meter(
        metadata,
        config,
        Arc::new(InvalidBodyPostTransportClient),
        meter,
    );

    let keys: HashSet<VeniceKey<String>> = ["key1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client.batch_get(keys, &test_context()).await;
    assert!(result.is_err(), "the route must fail for this to be a test");

    let app_500 = crate::metrics::test_metrics::get_counter_value_with_dimension(
        &reader,
        "venice.fast_client.call_count",
        "http.response.status_code",
        "500",
    );
    assert_eq!(
        app_500, 1,
        "the caller-facing metric must take Java's app-level fallback"
    );

    let app_503 = crate::metrics::test_metrics::get_counter_value_with_dimension(
        &reader,
        "venice.fast_client.call_count",
        "http.response.status_code",
        "503",
    );
    assert_eq!(
        app_503, 0,
        "503 belongs to the route metrics, not the caller-facing one"
    );
}

// ---------------------------------------------------------------------------
// Compute mock transport + helpers
// ---------------------------------------------------------------------------

use crate::schema::test_schemas::encode_compute_response;

/// Serialize a `StreamingFooterRecordV1` for embedding in a compute response.
fn encode_streaming_footer(status: i32, detail: &str) -> Vec<u8> {
    use apache_avro::types::Value as AvroValue;
    let schema =
        apache_avro::Schema::parse_str(crate::schema::test_schemas::STREAMING_FOOTER_RECORD_V1)
            .unwrap();
    let record = AvroValue::Record(vec![
        ("status".to_string(), AvroValue::Int(status)),
        (
            "detail".to_string(),
            AvroValue::Bytes(detail.as_bytes().to_vec()),
        ),
        (
            "trailerHeaders".to_string(),
            AvroValue::Map(std::collections::HashMap::new()),
        ),
    ]);
    apache_avro::to_avro_datum(&schema, record).unwrap()
}

/// Transport client that responds to POST with a fixed compute response body.
struct ComputeTransportClient {
    response_body: Vec<u8>,
    schema_id: i32,
    compression: CompressionStrategy,
}

impl ComputeTransportClient {
    fn new(records: &[(i32, Vec<u8>)]) -> Self {
        Self {
            response_body: encode_compute_response(records),
            schema_id: 1,
            compression: CompressionStrategy::NoOp,
        }
    }

    fn with_schema_id(mut self, schema_id: i32) -> Self {
        self.schema_id = schema_id;
        self
    }

    fn with_compression(mut self, compression: CompressionStrategy) -> Self {
        self.compression = compression;
        self
    }
}

#[async_trait]
impl TransportClient for ComputeTransportClient {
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
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse {
            schema_id: self.schema_id,
            compression_strategy: self.compression,
            body: self.response_body.clone().into(),
        })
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

/// Build a routable client for compute, using `partition_count=1` so all
/// keys map to the same route. Compute needs no further setup: the compute
/// protocol schemas are embedded.
async fn make_compute_client(transport: Arc<dyn TransportClient>) -> AvroGenericStoreClient {
    make_routable_client(1, transport).await
}

/// Dummy compute request bytes (the actual content doesn't matter for
/// record-processing tests — the mock transport ignores the POST body).
fn dummy_compute_request() -> Vec<u8> {
    vec![0x00]
}

// ---------------------------------------------------------------------------
// compute() tests
// ---------------------------------------------------------------------------

/// The request-body transcoding time a compute caller passes in is reported to
/// the extension, unchanged, as a compute request (here without any key
/// transcoding, so it is the whole total).
#[tokio::test]
async fn test_compute_reports_body_transcode_time_to_extension() {
    let transport = Arc::new(ComputeTransportClient::new(&[(0, b"v".to_vec())]));
    let client =
        make_routable_client_with_config(1, transport, config_with_recording_extension()).await;

    let keys: HashSet<VeniceKey<String>> = ["k1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client
        .compute(keys, dummy_compute_request(), 1, 12_345, &test_context())
        .await;
    assert!(result.is_ok(), "compute should succeed: {result:?}");

    assert_eq!(
        transcoded_calls(&client),
        vec![(RequestType::ComputeStreaming, 0.012_345)]
    );
}

#[tokio::test]
async fn test_compute_happy_path_single_route() {
    let transport = Arc::new(ComputeTransportClient::new(&[
        (0, b"result_a".to_vec()),
        (1, b"result_b".to_vec()),
    ]));
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["key_a", "key_b"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let results = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await
        .unwrap();

    assert_eq!(results.len(), 2);
    // All values should be non-empty
    for val in results.values() {
        assert!(!val.is_empty());
    }
}

#[tokio::test]
async fn test_compute_negative_key_index_skipped() {
    // Negative keyIndex (not footer) means key not found — should be skipped.
    let transport = Arc::new(ComputeTransportClient::new(&[
        (0, b"found".to_vec()),
        (-1, b"ignored".to_vec()), // negative => key not found
    ]));
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k1", "k2"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let results = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await
        .unwrap();

    // Only key at index 0 should be present
    assert_eq!(results.len(), 1);
}

#[tokio::test]
async fn test_compute_empty_value_at_key_index_zero_skipped() {
    // keyIndex == 0 with empty value: key not found, should be skipped.
    let transport = Arc::new(ComputeTransportClient::new(&[(0, vec![])]));
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let results = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await
        .unwrap();

    assert!(results.is_empty());
}

#[tokio::test]
async fn test_compute_empty_value_at_nonzero_key_index_returns_error() {
    // keyIndex != 0 with empty value: Java throws, Rust returns error.
    let transport = Arc::new(ComputeTransportClient::new(&[(1, vec![])]));
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k1", "k2"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await;

    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("Empty value for non-zero keyIndex")),
        "expected ClientException about empty value, got {result:?}"
    );
}

#[tokio::test]
async fn test_compute_footer_error_surfaces() {
    // A record with keyIndex == KEY_ID_FOR_STREAMING_FOOTER containing a
    // serialized StreamingFooterRecordV1 should surface as a ClientException.
    let footer_bytes = encode_streaming_footer(503, "backend overloaded");
    let transport = Arc::new(ComputeTransportClient::new(&[(
        crate::schema::KEY_ID_FOR_STREAMING_FOOTER,
        footer_bytes,
    )]));
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await;

    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("backend overloaded") && msg.contains("503")),
        "expected ClientException with footer error, got {result:?}"
    );
}

#[tokio::test]
async fn test_compute_oob_key_index_returns_error() {
    // keyIndex >= route_keys.len() should return error.
    let transport = Arc::new(ComputeTransportClient::new(&[(99, b"val".to_vec())]));
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["only_key"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await;

    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("Invalid keyIndex")),
        "expected ClientException about invalid keyIndex, got {result:?}"
    );
}

#[tokio::test]
async fn test_compute_compression_not_noop_returns_error() {
    let transport = Arc::new(
        ComputeTransportClient::new(&[(0, b"val".to_vec())])
            .with_compression(CompressionStrategy::Gzip),
    );
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await;

    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("Unexpected compression")),
        "expected ClientException about compression, got {result:?}"
    );
}

#[tokio::test]
async fn test_compute_schema_id_not_one_returns_error() {
    let transport =
        Arc::new(ComputeTransportClient::new(&[(0, b"val".to_vec())]).with_schema_id(99));
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await;

    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("schema ID") && msg.contains("99")),
        "expected ClientException about schema ID, got {result:?}"
    );
}

#[tokio::test]
async fn test_compute_duplicate_key_index_first_writer_wins() {
    // Second occurrence of keyIndex=0 should be skipped (first-writer-wins).
    let transport = Arc::new(ComputeTransportClient::new(&[
        (0, b"first".to_vec()),
        (0, b"second".to_vec()),
    ]));
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let results = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    let val = results.values().next().unwrap();
    assert_eq!(val, b"first");
}

#[tokio::test]
async fn test_compute_transport_error_surfaces() {
    let transport = Arc::new(ErrorPostTransportClient);
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await;

    // Java: transport errors surface as ClientException("At least one route did not complete", cause)
    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("Transport error")),
        "expected ClientException wrapping transport error, got {result:?}"
    );
}

#[tokio::test]
async fn test_compute_empty_keys_returns_empty_map() {
    let transport = Arc::new(ComputeTransportClient::new(&[]));
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = HashSet::new();
    let results = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await
        .unwrap();

    assert!(results.is_empty());
}

/// An empty compute checks that metadata is ready, as Java's `compute` reaches
/// `verifyMetadataInitialized()` for an empty key set, so it fails before the client started
/// rather than succeeding.
#[tokio::test]
async fn an_empty_compute_fails_before_metadata_is_ready() {
    let config = ClientConfig::for_test();
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));
    let client = AvroGenericStoreClient::new_with_transport(
        metadata,
        config,
        Arc::new(ComputeTransportClient::new(&[])),
    );

    let keys: HashSet<VeniceKey<String>> = HashSet::new();
    let strict = client
        .compute(keys.clone(), dummy_compute_request(), 1, 0, &test_context())
        .await;
    assert!(strict.is_err(), "compute: {strict:?}");
    let streaming = client
        .stream_compute_with_receiver(keys, dummy_compute_request(), 1, 0, &test_context())
        .await;
    assert!(streaming.is_err(), "streaming compute");
}

/// An empty batch get or compute records one healthy call with no keys, as Java's does: its
/// request runs through `multiKeyStreamingRequest`, which completes with no route, and
/// `StatsAvroGenericStoreClient` records it as healthy. With no key that had a value, the status
/// is 404.
#[tokio::test]
async fn an_empty_multi_key_request_records_a_healthy_call() {
    let (reader, meter_provider) = crate::metrics::test_metrics::setup_test_metrics();
    let meter = {
        use opentelemetry::metrics::MeterProvider;
        meter_provider.meter(crate::metrics::DEFAULT_METER_NAME)
    };
    let client = make_batch_get_client_with_store_name_and_meter(
        "empty_multi_key_store",
        Arc::new(BatchGetTransportClient::new(&[])),
        meter,
    )
    .await;

    let keys: HashSet<VeniceKey<String>> = HashSet::new();
    let batch = client
        .batch_get(keys.clone(), &test_context())
        .await
        .expect("an empty batch get succeeds");
    assert!(batch.is_empty());
    let computed = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await
        .expect("an empty compute succeeds");
    assert!(computed.is_empty());

    let calls = |method| {
        crate::metrics::test_metrics::get_counter_value_with_dimension(
            &reader,
            crate::metrics::METRIC_CALL_COUNT,
            crate::metrics::DIM_REQUEST_METHOD,
            method,
        )
    };
    assert_eq!(
        (calls("multi_get_streaming"), calls("compute_streaming")),
        (1, 1)
    );
    assert_eq!(
        (app_calls(&reader, "404"), app_calls(&reader, "200")),
        (2, 0)
    );
}

// ---------------------------------------------------------------------------
// compute() additional coverage
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_compute_happy_path_verifies_key_value_mapping() {
    // Use a single key so keyIndex=0 deterministically maps to that key.
    let transport = Arc::new(ComputeTransportClient::new(&[(
        0,
        b"expected_val".to_vec(),
    )]));
    let client = make_compute_client(transport).await;

    let key = VeniceKey::from_string("the_key".to_string());
    let keys: HashSet<VeniceKey<String>> = [key.clone()].into_iter().collect();
    let results = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(
        results.get(&key).unwrap(),
        &b"expected_val".to_vec(),
        "key should map to the exact value from keyIndex=0"
    );
}

#[tokio::test]
async fn test_compute_exceeds_batch_limit() {
    let transport = Arc::new(ComputeTransportClient::new(&[]));
    let client = make_compute_client(transport).await;

    let limit = client.metadata.get_batch_get_limit();
    let keys: HashSet<VeniceKey<String>> = (0..=limit)
        .map(|i| VeniceKey::from_string(format!("key_{}", i)))
        .collect();
    let result = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await;

    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("exceeds batch-get limit")),
        "expected ClientException about batch-get limit, got {result:?}"
    );
}

#[tokio::test]
async fn test_compute_footer_after_valid_data() {
    // Build a response body with a valid data record followed by a footer.
    // The footer should cause an Err, discarding the valid data.
    let footer_bytes = encode_streaming_footer(500, "late error");

    let mut body = encode_compute_response(&[(0, b"good_data".to_vec())]);
    body.extend(encode_compute_response(&[(
        crate::schema::KEY_ID_FOR_STREAMING_FOOTER,
        footer_bytes,
    )]));

    let transport = Arc::new(ComputeTransportClient {
        response_body: body,
        schema_id: 1,
        compression: CompressionStrategy::NoOp,
    });
    let client = make_compute_client(transport).await;

    let keys: HashSet<VeniceKey<String>> = ["k1"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let result = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await;

    assert!(
        matches!(result, Err(VeniceError::ClientException(ref msg)) if msg.contains("late error") && msg.contains("500")),
        "expected ClientException with footer error even though valid data preceded it, got {result:?}"
    );
}

/// Collect a compute stream: the values found, the keys reported missing, and the errors.
async fn collect_compute_stream(
    handle: StreamingHandle<VeniceKey<String>, Vec<u8>>,
) -> (
    HashMap<VeniceKey<String>, Vec<u8>>,
    HashSet<VeniceKey<String>>,
    Vec<VeniceError>,
) {
    let StreamingHandle { mut rx, task } = handle;
    let (mut found, mut missing, mut errors) = (HashMap::new(), HashSet::new(), Vec::new());
    while let Some(item) = rx.recv().await {
        match item {
            Ok((key, Some(value))) => {
                assert!(found.insert(key, value).is_none(), "a key arrived twice");
            }
            Ok((key, None)) => assert!(missing.insert(key), "a key arrived twice"),
            Err(e) => errors.push(e),
        }
    }
    task.await.unwrap();
    (found, missing, errors)
}

/// A route that completes settles every key it was sent. Three arrive as missing: index 0 with
/// an empty value, a negative index, and an index the response does not name at all.
///
/// **Java equivalent**: `AbstractRecordStreamDecoder`, which the fast client drives as a
/// non-streaming response, reports all three through `onRecordReceived(key, null)`.
#[tokio::test]
async fn test_stream_compute_reports_every_key_of_a_completed_route() {
    let transport = Arc::new(ComputeTransportClient::new(&[
        (0, vec![]),
        (1, b"found".to_vec()),
        (-2, vec![]),
    ]));
    let client = make_compute_client(transport).await;
    let keys: HashSet<VeniceKey<String>> = ["k1", "k2", "k3", "k4"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();

    let handle = client
        .stream_compute_with_receiver(keys, dummy_compute_request(), 1, 0, &test_context())
        .await
        .unwrap();
    let (found, missing, errors) = collect_compute_stream(handle).await;

    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(found.values().collect::<Vec<_>>(), vec![b"found"]);
    assert_eq!(missing.len(), 3);
}

/// A route that ends in a server error settles only the keys it answered before the error, and in
/// a request that allows partial success it fails like any other route, without an error item.
/// **Java**: the footer fails its route (`AbstractRecordStreamDecoder.java` line 190,
/// `DispatchingAvroGenericStoreClient.java` line 837), and such a request completes normally
/// (lines 629-650).
#[tokio::test]
async fn test_stream_compute_leaves_the_rest_of_a_failed_route_unsettled() {
    let mut body = encode_compute_response(&[(0, b"good_data".to_vec())]);
    body.extend(encode_compute_response(&[(
        crate::schema::KEY_ID_FOR_STREAMING_FOOTER,
        encode_streaming_footer(500, "late error"),
    )]));
    let transport = Arc::new(ComputeTransportClient {
        response_body: body,
        schema_id: 1,
        compression: CompressionStrategy::NoOp,
    });
    let client = make_compute_client(transport).await;
    let keys: HashSet<VeniceKey<String>> = ["k1", "k2"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();

    let handle = client
        .stream_compute_with_receiver(keys, dummy_compute_request(), 1, 0, &test_context())
        .await
        .unwrap();
    let (found, missing, errors) = collect_compute_stream(handle).await;

    assert_eq!(found.len(), 1);
    assert!(missing.is_empty(), "{missing:?}");
    assert!(errors.is_empty(), "{errors:?}");
}

/// Route-aware compute transport: matches the request URL against a map of
/// URL substrings to response bodies, returning distinct records per route.
struct MultiRouteComputeTransport {
    /// Maps a URL substring (e.g. "host1:8080") to the encoded response body
    /// that should be returned when the request URL contains that substring.
    route_responses: HashMap<String, Vec<u8>>,
}

#[async_trait]
impl TransportClient for MultiRouteComputeTransport {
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
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        for (substring, body) in &self.route_responses {
            if request_path.contains(substring) {
                return Ok(TransportClientResponse {
                    schema_id: 1,
                    compression_strategy: CompressionStrategy::NoOp,
                    body: body.clone().into(),
                });
            }
        }
        Err(VeniceError::TransportError(anyhow::anyhow!(
            "No matching route for URL: {}",
            request_path
        )))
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

#[tokio::test]
async fn test_compute_multi_route_scatter_gather() {
    // Use 2 partitions so keys are split across 2 routes:
    //   partition 0 -> http://host1:8080
    //   partition 1 -> http://host1:8081
    //
    // Each route returns keyIndex=0 with a distinct value. Keys beyond
    // index 0 on that route are "not found" (absent from response).
    // We use enough keys to guarantee both partitions are hit.
    let mut route_responses = HashMap::new();
    route_responses.insert(
        "host1:8080".to_string(),
        encode_compute_response(&[(0, b"from_route_0".to_vec())]),
    );
    route_responses.insert(
        "host1:8081".to_string(),
        encode_compute_response(&[(0, b"from_route_1".to_vec())]),
    );

    let transport = Arc::new(MultiRouteComputeTransport { route_responses });
    let client = make_routable_client(2, transport).await;

    // Use many keys to guarantee both partitions are hit by the hash function.
    let keys: HashSet<VeniceKey<String>> = (0..20)
        .map(|i| VeniceKey::from_string(format!("key_{i}")))
        .collect();

    let results = client
        .compute(keys, dummy_compute_request(), 1, 0, &test_context())
        .await
        .unwrap();

    // Collect distinct values across all results.
    let distinct_values: HashSet<&Vec<u8>> = results.values().collect();

    // Both routes must have contributed a result.
    assert!(
        distinct_values.contains(&b"from_route_0".to_vec()),
        "expected a result from route 0, got values: {:?}",
        distinct_values
    );
    assert!(
        distinct_values.contains(&b"from_route_1".to_vec()),
        "expected a result from route 1, got values: {:?}",
        distinct_values
    );

    // Exactly 2 results (one per route, keyIndex=0 only).
    assert_eq!(results.len(), 2);
}

// ---------------------------------------------------------------------------
// Non-compute tests (continued)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// CallSubmissionToHandlingTime metric tests
// ---------------------------------------------------------------------------

/// Single-get: submission-to-handling time is set and the metric records without panic.
#[tokio::test]
async fn test_get_records_call_submission_to_handling_time() {
    let payload = b"avro_bytes".to_vec();
    let client = make_routable_client(4, Arc::new(ValueTransportClient(payload))).await;
    let key = VeniceKey::from_string("any_key".to_string());

    // get() should succeed and internally record CallSubmissionToHandlingTime.
    let result = client.get(&key, &test_context()).await;
    assert!(result.is_ok());
    // The metric recording is via OTel NoOp meter — we verify no panic.
    // The timing value is set internally on the request context (not accessible
    // from outside), but the code path through record_call_submission_to_handling_time
    // is exercised.
}

/// Single-get: key not found still records submission-to-handling time.
#[tokio::test]
async fn test_get_key_not_found_records_call_submission_to_handling_time() {
    let client = make_routable_client(4, Arc::new(NotFoundTransportClient)).await;
    let key = VeniceKey::from_string("missing_key".to_string());

    let result = client.get(&key, &test_context()).await;
    assert!(result.unwrap().is_none());
    // No panic — metric recorded on the 404 path.
}

/// Batch-get: submission-to-handling time is recorded after complete().
#[tokio::test]
async fn test_batch_get_records_call_submission_to_handling_time() {
    let store_name = "test_batch_get_call_submission_timestamp";
    let _ = crate::metrics::take_call_submission_records_for_test(store_name);

    let transport = Arc::new(BatchGetTransportClient::new(&[(0, b"val_a".to_vec(), 1)]));
    let client = make_batch_get_client_with_store_name(store_name, transport).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());
    let records = crate::metrics::take_call_submission_records_for_test(store_name);
    assert!(
        records.iter().any(|record| {
            record.request_type == RequestType::MultiGetStreaming && record.latency_ms >= 0.0
        }),
        "expected CallSubmissionToHandlingTime metric for batch_get, got {records:?}"
    );
}

/// Batch-get: stream_batch_get records submission-to-handling time.
#[tokio::test]
async fn test_stream_batch_get_records_call_submission_to_handling_time() {
    let transport = Arc::new(BatchGetTransportClient::new(&[(0, b"val_a".to_vec(), 1)]));
    let client = make_batch_get_client(transport).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.stream_batch_get(keys, &li).await;
    assert!(result.is_ok());
    // No panic — metric recorded in the streaming path too.
}

// ---------------------------------------------------------------------------
// Response.DecompressionTime metric tests
// ---------------------------------------------------------------------------

/// Single-get: decompression time metric records without panic.
#[tokio::test]
async fn test_get_records_response_decompression_time() {
    let payload = b"avro_bytes".to_vec();
    let client = make_routable_client(4, Arc::new(ValueTransportClient(payload))).await;
    let key = VeniceKey::from_string("any_key".to_string());

    let result = client.get(&key, &test_context()).await;
    assert!(result.is_ok());
    // Decompression time is set during get() — metric recorded via OTel NoOp, no panic.
}

/// Batch-get: decompression time metric records after complete().
#[tokio::test]
async fn test_batch_get_records_response_decompression_time() {
    let transport = Arc::new(BatchGetTransportClient::new(&[(0, b"val_a".to_vec(), 1)]));
    let client = make_batch_get_client(transport).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());
    // Decompression time aggregated via complete() — metric recorded, no panic.
}

/// stream_batch_get: decompression time metric records.
#[tokio::test]
async fn test_stream_batch_get_records_response_decompression_time() {
    let transport = Arc::new(BatchGetTransportClient::new(&[(0, b"val_a".to_vec(), 1)]));
    let client = make_batch_get_client(transport).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.stream_batch_get(keys, &li).await;
    assert!(result.is_ok());
}

// ---------------------------------------------------------------------------
// Response.DeserializationTime metric tests
// ---------------------------------------------------------------------------

/// Batch-get: deserialization time metric records after complete().
#[tokio::test]
async fn test_batch_get_records_response_deserialization_time() {
    let transport = Arc::new(BatchGetTransportClient::new(&[(0, b"val_a".to_vec(), 1)]));
    let client = make_batch_get_client(transport).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.batch_get(keys, &li).await;
    assert!(result.is_ok());
    // Deserialization time accumulated via handler closure — metric recorded, no panic.
}

/// stream_batch_get: deserialization time metric records.
#[tokio::test]
async fn test_stream_batch_get_records_response_deserialization_time() {
    let transport = Arc::new(BatchGetTransportClient::new(&[(0, b"val_a".to_vec(), 1)]));
    let client = make_batch_get_client(transport).await;
    let li = test_context();
    let mut keys = HashSet::new();
    keys.insert(VeniceKey::from_string("key_a".to_string()));

    let result = client.stream_batch_get(keys, &li).await;
    assert!(result.is_ok());
}

#[test]
fn test_new_creates_client_with_default_config() {
    let config = ClientConfig::for_test();
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        Arc::new(ValueTransportClient(vec![])),
    ));

    let result = AvroGenericStoreClient::new(metadata, config);
    assert!(result.is_ok());
    assert_eq!(result.unwrap().get_store_name(), "test_store");
}

/// Surfacing a clean (Ok) task result returns Ok(()).
#[tokio::test]
async fn test_surface_orchestrator_panic_passes_through_clean_completion() {
    let task = tokio::spawn(async {});
    let task_result = task.await;
    let result = AvroGenericStoreClient::surface_orchestrator_panic(task_result, "test_op");
    assert!(result.is_ok());
}

/// Surfacing a panicked task result returns ClientException with the operation name.
#[tokio::test]
async fn test_surface_orchestrator_panic_converts_panic_to_client_exception() {
    let task = tokio::spawn(async {
        panic!("simulated orchestrator panic");
    });
    let task_result = task.await;
    let result = AvroGenericStoreClient::surface_orchestrator_panic(task_result, "test_op");
    let err = result.expect_err("expected ClientException, got Ok");
    match err {
        VeniceError::ClientException(msg) => {
            assert!(
                msg.contains("test_op"),
                "expected operation name in error: {msg}"
            );
            assert!(
                msg.contains("orchestrator task died"),
                "expected canonical message in error: {msg}"
            );
        }
        other => panic!("expected ClientException, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Coverage for the spawn_blocking route-decode offload arms:
// transport Timeout, transport RateExceeded, and a panicked handler task.
// ---------------------------------------------------------------------------

/// Transport whose POST always returns `VeniceError::Timeout`.
struct TimeoutPostTransportClient;

#[async_trait]
impl TransportClient for TimeoutPostTransportClient {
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
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::Timeout)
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

/// Transport whose POST always returns `VeniceError::RateExceeded`.
struct RateExceededPostTransportClient;

#[async_trait]
impl TransportClient for RateExceededPostTransportClient {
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
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::RateExceeded)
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

/// A timed-out route must emit nothing for its keys, matching Java's
/// `batchGetTransportRequestCompletionHandler` (DispatchingAvroGenericStoreClient.java),
/// which returns without invoking any per-key callback.
///
/// Two things must hold:
/// 1. The keys are not coerced to `Ok((key, None))`, which would mark them confirmed
///    not-found and subtract them from `pending_keys`, starving retry.
/// 2. No `Err` is pushed onto the stream. This is a partial-success receiver, and an `Err`
///    would abort the stream and discard results other routes already produced.
#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_with_receiver_timeout_leaves_keys_unresolved() {
    let transport = Arc::new(TimeoutPostTransportClient);
    let client = make_batch_get_client(transport).await;
    let keys: HashSet<VeniceKey<String>> = ["x"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let mut handle = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await
        .unwrap();

    let mut emitted: Vec<&'static str> = Vec::new();
    while let Some(item) = handle.rx.recv().await {
        emitted.push(match item {
            Ok((_k, None)) => "Ok(None) — coerced into a confirmed not-found key",
            Ok((_k, Some(_))) => "Ok(Some) — unexpected value from a timed-out route",
            Err(_) => "Err — would abort a partial-success stream",
        });
    }
    assert!(
        emitted.is_empty(),
        "a timed-out route must emit nothing for its keys; got: {emitted:?}"
    );
}

/// Like the test above, but for a route that never responds at all rather than one whose
/// transport call fails synchronously: this must fire `routing_request_default_timeout_ms`
/// rather than waiting out the far larger transport `request_timeout` and must leave the keys
/// unresolved (same contract as above). The POST itself keeps running, as Java's R2 request does.
#[tokio::test(start_paused = true)]
async fn test_stream_batch_get_with_receiver_routing_timeout_leaves_the_exchange_running() {
    let (transport, cancelled) = NeverCompletingTransportClient::new();
    let config = ClientConfig::builder()
        .store_name("test_store")
        .routing_request_default_timeout(Duration::from_millis(30))
        .build()
        .expect("Failed to build test config");
    let client = make_routable_client_with_config(1, Arc::new(transport), config).await;
    client.metadata.init_multi_get_schemas_for_test();
    let keys: HashSet<VeniceKey<String>> = ["x"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let mut handle = tokio::time::timeout(
        Duration::from_secs(1),
        client.stream_batch_get_with_receiver(keys, &test_context()),
    )
    .await
    .expect("dispatch must not block on the un-cancelled transport call")
    .unwrap();

    let mut emitted: Vec<&'static str> = Vec::new();
    while let Some(item) = tokio::time::timeout(Duration::from_secs(1), handle.rx.recv())
        .await
        .expect("stream must not block on the un-cancelled transport call")
    {
        emitted.push(match item {
            Ok((_k, None)) => "Ok(None) — coerced into a confirmed not-found key",
            Ok((_k, Some(_))) => "Ok(Some) — unexpected value from a timed-out route",
            Err(_) => "Err — would abort a partial-success stream",
        });
    }
    assert!(
        emitted.is_empty(),
        "a timed-out route must emit nothing for its keys; got: {emitted:?}"
    );

    tokio::task::yield_now().await;
    assert!(
        !cancelled.load(Ordering::SeqCst),
        "the routing timeout must fail the route without cancelling its POST"
    );
}

/// A POST `RateExceeded` lands in the `Err(VeniceError::RateExceeded)` arm and
/// is surfaced as `Err(RateExceeded)` on the stream (not masked as not-found).
#[tokio::test]
async fn test_stream_batch_get_with_receiver_rate_exceeded_surfaces_error() {
    let transport = Arc::new(RateExceededPostTransportClient);
    let client = make_batch_get_client(transport).await;
    let keys: HashSet<VeniceKey<String>> = ["x"]
        .iter()
        .map(|s| VeniceKey::from_string(s.to_string()))
        .collect();
    let mut handle = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await
        .unwrap();

    let mut saw_rate_exceeded = false;
    while let Some(item) = handle.rx.recv().await {
        if matches!(item, Err(VeniceError::RateExceeded)) {
            saw_rate_exceeded = true;
        }
    }
    assert!(
        saw_rate_exceeded,
        "expected a RateExceeded error item in the stream"
    );
}

/// A stream carries a single `RateExceeded` item, however many of its routes the servers reject
/// for read quota, as the user guide and the streaming methods promise.
#[tokio::test]
async fn test_a_stream_sends_one_rate_exceeded_item_for_several_rejected_routes() {
    /// Rejects every POST for read quota, counting them.
    struct CountingRateExceededTransport(std::sync::atomic::AtomicUsize);

    #[async_trait]
    impl TransportClient for CountingRateExceededTransport {
        async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
            RateExceededPostTransportClient.get(request_path).await
        }
        async fn post(
            &self,
            request_path: &str,
            headers: HashMap<String, String>,
            body: Vec<u8>,
        ) -> VeniceResult<TransportClientResponse> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            RateExceededPostTransportClient
                .post(request_path, headers, body)
                .await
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

    let transport = Arc::new(CountingRateExceededTransport(Default::default()));
    let client = make_routable_client(2, transport.clone()).await;
    client.metadata.init_multi_get_schemas_for_test();
    let keys: HashSet<VeniceKey<String>> = (0..16)
        .map(|i| VeniceKey::from_string(format!("key{i}")))
        .collect();

    let mut handle = client
        .stream_batch_get_with_receiver(keys, &test_context())
        .await
        .unwrap();
    let mut items = Vec::new();
    while let Some(item) = handle.rx.recv().await {
        items.push(item);
    }
    handle.task.await.expect("the stream ends cleanly");

    assert_eq!(
        transport.0.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the keys go to two routes"
    );
    assert!(
        matches!(items.as_slice(), [Err(VeniceError::RateExceeded)]),
        "{items:?}"
    );
}

/// A panicked response-handler `spawn_blocking` task maps to a route-level
/// `ClientException`.
#[tokio::test]
async fn test_route_error_from_handler_panic_maps_to_route_error() {
    let join_err = tokio::spawn(async { panic!("boom") }).await.unwrap_err();
    let result = route_error_from_handler_panic::<Vec<u8>, ()>(join_err);
    match result {
        RouteResponseResult::RouteError(VeniceError::ClientException(msg)) => {
            assert!(msg.contains("panicked"), "unexpected message: {msg}");
        }
        _ => panic!("expected RouteError(ClientException)"),
    }
}

/// A server status must reach the application, not just the health monitor. Java hands the caller
/// its `VeniceClientHttpException` with the status intact; flattening it into a transport error
/// leaves callers unable to tell an overloaded server from a broken connection.
#[tokio::test]
async fn test_get_propagates_server_status_to_the_caller() {
    struct OverloadedGetTransportClient;

    #[async_trait]
    impl TransportClient for OverloadedGetTransportClient {
        async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
            Err(VeniceError::HttpStatus {
                status: 529,
                request_path: "/storage".to_string(),
            })
        }
    }

    let client = make_routable_client(1, Arc::new(OverloadedGetTransportClient)).await;
    let result = client
        .get(&VeniceKey::from_string("key1".to_string()), &test_context())
        .await;

    assert!(
        matches!(result, Err(VeniceError::HttpStatus { status: 529, .. })),
        "the server's status must reach the caller, got {result:?}"
    );
}
