use super::*;
use crate::client::types::VeniceKey;
use crate::compression::CompressionStrategy;
use crate::partitioner::DefaultVenicePartitioner;
use crate::transport::{NoContext, TransportClient, TransportClientResponse};
use async_trait::async_trait;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

// ---------------------------------------------------------------------------
// Avro read decoding
//
// `decode_with_writer_schema` is the half of the Avro read path that does not
// need a live client. The two cases here are what a healthy cluster never
// produces, which is exactly why they are worth pinning: a schema id the
// metadata does not know, and bytes that do not match the schema it does.
// ---------------------------------------------------------------------------

const ENTITY_SCHEMA: &str = r#"{"type":"record","name":"entity","namespace":"com.linkedin.venice.schemas",
     "fields":[{"name":"content","type":"bytes"},
               {"name":"version","type":"int"}]}"#;

fn entity_schema() -> Arc<Schema> {
    Arc::new(Schema::parse_str(ENTITY_SCHEMA).expect("schema parses"))
}

fn encoded_entity(content: Vec<u8>, version: i32) -> Vec<u8> {
    apache_avro::to_avro_datum(
        &entity_schema(),
        AvroValue::Record(vec![
            ("content".to_string(), AvroValue::Bytes(content)),
            ("version".to_string(), AvroValue::Int(version)),
        ]),
    )
    .expect("encodes")
}

#[test]
fn a_stored_value_decodes_against_its_writer_schema() {
    let bytes = encoded_entity(vec![0xde, 0xad], 1_753_984_998);
    let value = decode_with_writer_schema(Some(entity_schema()), 1, &bytes)
        .expect("a well-formed value decodes");
    match value {
        AvroValue::Record(fields) => {
            assert_eq!(fields.len(), 2);
            assert_eq!(fields[0].1, AvroValue::Bytes(vec![0xde, 0xad]));
            assert_eq!(fields[1].1, AvroValue::Int(1_753_984_998));
        }
        other => panic!("expected a record, got {other:?}"),
    }
}

#[test]
fn an_unknown_schema_id_is_reported_rather_than_guessed() {
    // Avro is untagged, so reading with the wrong schema misaligns every field
    // after the first difference instead of failing. Guessing a schema would
    // therefore produce plausible wrong data; refusing is the only safe move.
    let err = decode_with_writer_schema(None, 7, &[0x02])
        .expect_err("an unknown schema id must not decode");
    assert!(
        matches!(err, VeniceError::SchemaError(ref m) if m.contains("value schema id 7")),
        "expected a SchemaError naming the id, got {err:?}"
    );
}

#[test]
fn bytes_that_do_not_match_the_schema_are_rejected_with_the_id() {
    // Truncated mid-record. The id is carried into the message because it is
    // the first thing to check when this fires: a mismatch usually means the
    // value was written under a different schema version.
    let err = decode_with_writer_schema(Some(entity_schema()), 3, &[0x02])
        .expect_err("a truncated value must not decode");
    assert!(
        matches!(err, VeniceError::DeserializationError(ref m) if m.contains("value schema id 3")),
        "expected a DeserializationError naming the id, got {err:?}"
    );
}

#[test]
fn trailing_bytes_are_rejected_rather_than_ignored() {
    // What a concatenated or misaligned response looks like. Accepting it
    // would hand back a value that decoded "successfully" from the wrong
    // bytes.
    let mut bytes = encoded_entity(vec![0x01], 2);
    bytes.push(0xff);
    let err = decode_with_writer_schema(Some(entity_schema()), 1, &bytes)
        .expect_err("trailing bytes must not be ignored");
    assert!(
        matches!(err, VeniceError::DeserializationError(_)),
        "expected a DeserializationError, got {err:?}"
    );
}

// ---------------------------------------------------------------------------
// Reads through a fake transport
// ---------------------------------------------------------------------------

/// Answers every GET with `body` (or 404), counting calls; the first call
/// takes `first_call_delay`.
struct CountingTransport {
    calls: AtomicUsize,
    first_call_delay: Duration,
    body: Option<Vec<u8>>,
}

impl CountingTransport {
    fn new(first_call_delay: Duration, body: Option<Vec<u8>>) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            first_call_delay,
            body,
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl TransportClient for CountingTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            tokio::time::sleep(self.first_call_delay).await;
        }
        match &self.body {
            Some(body) => Ok(TransportClientResponse::new(
                1,
                CompressionStrategy::NoOp,
                body.clone(),
            )),
            None => Err(VeniceError::KeyNotFound),
        }
    }
}

/// A client whose metadata is ready for version 1: one partition on two
/// replicas (so a retry can avoid the original's replica), a string key
/// schema, and [`ENTITY_SCHEMA`] as value schema 1.
fn make_client(config: ClientConfig, transport: Arc<dyn TransportClient>) -> AvroFastClient {
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        CountingTransport::new(Duration::ZERO, Some(Vec::new())),
    ));
    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    let replicas = vec![
        "http://host1:8080".to_string(),
        "http://host2:8080".to_string(),
    ];
    metadata.insert_replicas_for_test(1, 0, replicas.clone());
    metadata.update_helix_group_info_for_test(replicas.into_iter().map(|r| (r, 0)).collect());
    metadata.set_key_schema_for_test("\"string\"");
    metadata.insert_value_schema_str_for_test(1, ENTITY_SCHEMA.to_string());

    let inner = Arc::new(AvroGenericStoreClient::new_with_transport(
        metadata,
        config.clone(),
        transport,
    ));
    AvroFastClient::from_store_client(inner, &config)
}

fn config_with_retry_flags(single_get: bool, batch_get: bool, compute: bool) -> ClientConfig {
    ClientConfig::test_builder()
        .long_tail_retry_enabled_for_single_get(single_get)
        .long_tail_retry_enabled_for_batch_get(batch_get)
        .long_tail_retry_enabled_for_compute(compute)
        .build()
        .expect("valid config")
}

#[tokio::test]
async fn get_returns_the_decoded_value() {
    let transport = CountingTransport::new(Duration::ZERO, Some(encoded_entity(vec![0xbe], 42)));
    let client = make_client(ClientConfig::for_test(), transport);

    let value = client
        .get(&VeniceKey::from_string("k".to_string()), &NoContext)
        .await
        .expect("read succeeds")
        .expect("key present");
    match value {
        AvroValue::Record(fields) => {
            assert_eq!(fields[0].1, AvroValue::Bytes(vec![0xbe]));
            assert_eq!(fields[1].1, AvroValue::Int(42));
        }
        other => panic!("expected a record, got {other:?}"),
    }
}

#[tokio::test]
async fn get_reports_a_miss_as_none() {
    let client = make_client(
        ClientConfig::for_test(),
        CountingTransport::new(Duration::ZERO, None),
    );

    let value = client
        .get(&VeniceKey::from_string("missing".to_string()), &NoContext)
        .await
        .expect("a miss is not an error");
    assert!(value.is_none());
}

// ---------------------------------------------------------------------------
// Retry selection
//
// **Java**: ClientFactory.java lines 71-80 wraps the dispatching client with
// `RetriableAvroGenericStoreClient` when any long-tail retry flag is enabled;
// each operation then uses it only when its own flag is set.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_retry_client_exists_when_any_retry_flag_is_enabled() {
    let transport = CountingTransport::new(Duration::ZERO, Some(Vec::new()));
    for (single_get, batch_get, compute) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let client = make_client(
            config_with_retry_flags(single_get, batch_get, compute),
            transport.clone(),
        );
        assert_eq!(
            client.retry_client.is_some(),
            single_get || batch_get || compute,
            "flags single_get={single_get} batch_get={batch_get} compute={compute}"
        );
        assert_eq!(client.retry_for_single_get().is_some(), single_get);
        assert_eq!(client.retry_for_batch_get().is_some(), batch_get);
        assert_eq!(client.retry_for_compute().is_some(), compute);
    }
}

/// A slow original read triggers a long-tail retry only when single-get retry
/// is enabled; with only batch-get retry enabled the retry client exists but
/// single-get bypasses it.
#[tokio::test(start_paused = true)]
async fn single_get_uses_the_retry_client_only_when_its_flag_is_set() {
    let slow_original = Duration::from_millis(50);
    let key = VeniceKey::from_string("k".to_string());

    let retried = CountingTransport::new(slow_original, Some(encoded_entity(vec![], 1)));
    let client = make_client(config_with_retry_flags(true, false, false), retried.clone());
    assert!(client.get_entity(&key, &NoContext).await.unwrap().is_some());
    assert_eq!(retried.calls(), 2, "the long-tail retry was sent");

    let direct = CountingTransport::new(slow_original, Some(encoded_entity(vec![], 1)));
    let client = make_client(config_with_retry_flags(false, true, false), direct.clone());
    assert!(client.retry_client.is_some());
    assert!(client.get_entity(&key, &NoContext).await.unwrap().is_some());
    assert_eq!(direct.calls(), 1, "single-get went straight to the store");
}
