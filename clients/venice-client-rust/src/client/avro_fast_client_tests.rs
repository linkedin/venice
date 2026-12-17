use super::*;
use crate::client::types::VeniceKey;
use crate::compression::CompressionStrategy;
use crate::partitioner::DefaultVenicePartitioner;
use crate::transport::{CallContext, NoContext, TransportClient, TransportClientResponse};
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
// Typed reads
//
// **Java**: `DispatchingAvroSpecificStoreClient` reads each value with the specific class's schema
// as reader schema (`AvroSpecificStoreDeserializerCache`). `read_as` is the part of the typed read
// path that does not need a client.
// ---------------------------------------------------------------------------

/// [`ENTITY_SCHEMA`] as a later reader would declare it: `version` widened to `long`, and two
/// fields the writer never had, each with a default.
const EVOLVED_ENTITY_SCHEMA: &str = r#"{"type":"record","name":"entity","namespace":"com.linkedin.venice.schemas",
     "fields":[{"name":"content","type":"bytes"},
               {"name":"version","type":"long"},
               {"name":"label","type":"string","default":"none"},
               {"name":"note","type":["null","string"],"default":null}]}"#;

fn evolved_entity_schema() -> Schema {
    Schema::parse_str(EVOLVED_ENTITY_SCHEMA).expect("schema parses")
}

#[derive(Debug, PartialEq, serde::Deserialize)]
struct EvolvedEntity {
    #[serde(with = "serde_bytes")]
    content: Vec<u8>,
    version: i64,
    label: String,
    note: Option<String>,
}

fn evolved_entity(content: Vec<u8>, version: i64) -> EvolvedEntity {
    EvolvedEntity {
        content,
        version,
        label: "none".to_string(),
        note: None,
    }
}

#[test]
fn a_value_is_resolved_to_the_reader_schema_before_it_is_deserialized() {
    let value = decode_with_writer_schema(
        Some(entity_schema()),
        1,
        &encoded_entity(vec![0xbe, 0xef], 42),
    )
    .expect("a well-formed value decodes");
    let entity: EvolvedEntity = read_as(value.clone(), &evolved_entity_schema(), 1)
        .expect("the evolved reader schema reads it");
    assert_eq!(entity, evolved_entity(vec![0xbe, 0xef], 42));

    // A reader schema may also leave a writer field out.
    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct VersionOnly {
        version: i32,
    }
    let version_only = Schema::parse_str(
        r#"{"type":"record","name":"entity","fields":[{"name":"version","type":"int"}]}"#,
    )
    .expect("schema parses");
    let entity: VersionOnly = read_as(value, &version_only, 1).expect("a narrower reader reads it");
    assert_eq!(entity, VersionOnly { version: 42 });
}

#[test]
fn enums_and_nullable_fields_deserialize_into_rust_enums_and_options() {
    let schema = Schema::parse_str(
        r#"{"type":"record","name":"Profile","fields":[
            {"name":"status","type":{"type":"enum","name":"Status","symbols":["ACTIVE","RETIRED"]}},
            {"name":"nickname","type":["null","string"]}]}"#,
    )
    .expect("schema parses");
    #[derive(Debug, PartialEq, serde::Deserialize)]
    #[serde(rename_all = "SCREAMING_SNAKE_CASE")]
    enum Status {
        Active,
        Retired,
    }
    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct Profile {
        status: Status,
        nickname: Option<String>,
    }
    let bytes = apache_avro::to_avro_datum(
        &schema,
        AvroValue::Record(vec![
            (
                "status".to_string(),
                AvroValue::Enum(1, "RETIRED".to_string()),
            ),
            (
                "nickname".to_string(),
                AvroValue::Union(1, Box::new(AvroValue::String("ace".to_string()))),
            ),
        ]),
    )
    .expect("encodes");
    let value = decode_with_writer_schema(Some(Arc::new(schema.clone())), 2, &bytes)
        .expect("a well-formed value decodes");

    let profile: Profile = read_as(value, &schema, 2).expect("the value reads into Profile");
    assert_eq!(
        profile,
        Profile {
            status: Status::Retired,
            nickname: Some("ace".to_string()),
        }
    );
}

#[test]
fn a_reader_schema_the_writer_schema_cannot_resolve_to_is_a_schema_error() {
    // An int cannot be read as a string, and `owner` has no default to stand in for it.
    for reader_schema in [
        r#"{"type":"record","name":"entity","fields":[
            {"name":"content","type":"bytes"},{"name":"version","type":"string"}]}"#,
        r#"{"type":"record","name":"entity","fields":[
            {"name":"content","type":"bytes"},{"name":"owner","type":"string"}]}"#,
    ] {
        let value =
            decode_with_writer_schema(Some(entity_schema()), 4, &encoded_entity(vec![0x01], 1))
                .expect("a well-formed value decodes");
        let reader_schema = Schema::parse_str(reader_schema).expect("schema parses");
        let err = read_as::<EvolvedEntity>(value, &reader_schema, 4)
            .expect_err("an incompatible reader schema must not read the value");
        assert!(
            matches!(err, VeniceError::SchemaError(ref m) if m.contains("value schema id 4")),
            "expected a SchemaError naming the id, got {err:?}"
        );
    }
}

#[test]
fn a_type_that_does_not_fit_the_reader_schema_is_a_deserialization_error() {
    // serde reads a plain `Vec<u8>` as a sequence, so an Avro `bytes` field needs `serde_bytes`.
    #[derive(Debug, serde::Deserialize)]
    #[allow(dead_code)]
    struct PlainBytes {
        content: Vec<u8>,
        version: i32,
    }
    let value = decode_with_writer_schema(Some(entity_schema()), 5, &encoded_entity(vec![0x01], 1))
        .expect("a well-formed value decodes");
    let err = read_as::<PlainBytes>(value, &entity_schema(), 5)
        .expect_err("a plain Vec<u8> cannot hold Avro bytes");
    assert!(
        matches!(err, VeniceError::DeserializationError(ref m) if m.contains("value schema id 5")),
        "expected a DeserializationError naming the id, got {err:?}"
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
    make_client_with_meter(config, transport, None)
}

/// [`make_client`], recording the client's metrics into `meter` when given.
fn make_client_with_meter(
    config: ClientConfig,
    transport: Arc<dyn TransportClient>,
    meter: Option<opentelemetry::metrics::Meter>,
) -> AvroFastClient {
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
    metadata.init_multi_get_schemas_for_test();

    let inner = Arc::new(match meter {
        Some(meter) => AvroGenericStoreClient::new_with_transport_and_meter(
            metadata,
            config.clone(),
            transport,
            meter,
        ),
        None => AvroGenericStoreClient::new_with_transport(metadata, config.clone(), transport),
    });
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

#[tokio::test]
async fn get_typed_reads_the_value_into_the_requested_type() {
    let key = VeniceKey::from_string("k".to_string());
    let client = make_client(
        ClientConfig::for_test(),
        CountingTransport::new(Duration::ZERO, Some(encoded_entity(vec![0xbe], 42))),
    );
    let entity: Option<EvolvedEntity> = client
        .get_typed(&key, &evolved_entity_schema(), &NoContext)
        .await
        .expect("read succeeds");
    assert_eq!(entity, Some(evolved_entity(vec![0xbe], 42)));

    let client = make_client(
        ClientConfig::for_test(),
        CountingTransport::new(Duration::ZERO, None),
    );
    let missing: Option<EvolvedEntity> = client
        .get_typed(&key, &evolved_entity_schema(), &NoContext)
        .await
        .expect("a miss is not an error");
    assert!(missing.is_none());
}

/// Answers a batch get from `values`, keyed by string key: each requested key the map holds comes
/// back at its key index under value schema 1, and the rest are left out, as a server leaves out a
/// key it does not have.
struct MultiGetTransport {
    values: HashMap<String, Vec<u8>>,
}

#[async_trait]
impl TransportClient for MultiGetTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::KeyNotFound)
    }

    async fn post(
        &self,
        _request_path: &str,
        _headers: HashMap<String, String>,
        body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        let request_schema = crate::schema::load_multi_get_request_schema()?;
        let mut request = body.as_slice();
        let mut records = Vec::new();
        while !request.is_empty() {
            let request_key = apache_avro::from_avro_datum(&request_schema, &mut request, None)
                .expect("a multi-get request key decodes");
            let AvroValue::Record(fields) = request_key else {
                panic!("expected a record, got {request_key:?}");
            };
            let (AvroValue::Int(key_index), AvroValue::Bytes(key_bytes)) =
                (&fields[0].1, &fields[1].1)
            else {
                panic!("unexpected request key fields {fields:?}");
            };
            let key =
                apache_avro::from_avro_datum(&Schema::String, &mut key_bytes.as_slice(), None)
                    .expect("a string key decodes");
            let AvroValue::String(key) = key else {
                panic!("expected a string key, got {key:?}");
            };
            if let Some(value) = self.values.get(&key) {
                records.push((*key_index, value.clone(), 1));
            }
        }
        Ok(TransportClientResponse::new(
            1,
            CompressionStrategy::NoOp,
            crate::schema::test_schemas::encode_multi_get_response(&records),
        ))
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
async fn batch_get_typed_reads_each_found_value_into_the_requested_type() {
    let values = (1..=3)
        .map(|i| {
            (
                format!("k{i}"),
                encoded_entity(format!("k{i}").into_bytes(), i),
            )
        })
        .collect();
    let client = make_client(
        ClientConfig::for_test(),
        Arc::new(MultiGetTransport { values }),
    );
    let keys: HashSet<_> = ["k1", "k2", "k3", "absent"]
        .into_iter()
        .map(|k| VeniceKey::from_string(k.to_string()))
        .collect();

    let entities: HashMap<_, EvolvedEntity> = client
        .batch_get_typed(keys, &evolved_entity_schema(), &NoContext)
        .await
        .expect("read succeeds");

    assert_eq!(entities.len(), 3, "the absent key is left out");
    for i in 1..=3 {
        let key = VeniceKey::from_string(format!("k{i}"));
        assert_eq!(
            entities.get(&key),
            Some(&evolved_entity(format!("k{i}").into_bytes(), i64::from(i))),
            "value for k{i}"
        );
    }
}

#[tokio::test]
async fn batch_get_typed_fails_when_one_value_cannot_be_read() {
    let values = [
        ("good".to_string(), encoded_entity(vec![0x01], 1)),
        ("bad".to_string(), vec![0x02]),
    ]
    .into_iter()
    .collect();
    let client = make_client(
        ClientConfig::for_test(),
        Arc::new(MultiGetTransport { values }),
    );
    let keys: HashSet<_> = ["good", "bad"]
        .into_iter()
        .map(|k| VeniceKey::from_string(k.to_string()))
        .collect();

    let result = client
        .batch_get_typed::<_, EvolvedEntity>(keys, &evolved_entity_schema(), &NoContext)
        .await;
    assert!(
        matches!(result, Err(VeniceError::DeserializationError(_))),
        "expected the truncated value to fail the call, got {result:?}"
    );
}

/// Keys `k1` to `k3` hold entities, and `absent` is a key the store does not have.
fn typed_stream_client_and_keys() -> (AvroFastClient, HashSet<VeniceKey<String>>) {
    let values = (1..=3)
        .map(|i| {
            (
                format!("k{i}"),
                encoded_entity(format!("k{i}").into_bytes(), i),
            )
        })
        .collect();
    let client = make_client(
        ClientConfig::for_test(),
        Arc::new(MultiGetTransport { values }),
    );
    let keys = ["k1", "k2", "k3", "absent"]
        .into_iter()
        .map(|k| VeniceKey::from_string(k.to_string()))
        .collect();
    (client, keys)
}

#[tokio::test]
async fn stream_batch_get_typed_delivers_each_value_read_into_the_requested_type() {
    let (client, keys) = typed_stream_client_and_keys();

    let StreamingHandle { mut rx, task } = client
        .stream_batch_get_typed_with_receiver::<_, EvolvedEntity>(
            keys,
            &evolved_entity_schema(),
            &NoContext,
        )
        .await
        .expect("stream starts");
    let mut found = HashMap::new();
    let mut missing = Vec::new();
    while let Some(item) = rx.recv().await {
        match item.expect("no error items") {
            (key, Some(value)) => {
                found.insert(key, value);
            }
            (key, None) => missing.push(key),
        }
    }
    task.await.expect("producer finishes cleanly");

    assert_eq!(found.len(), 3);
    for i in 1..=3 {
        assert_eq!(
            found.get(&VeniceKey::from_string(format!("k{i}"))),
            Some(&evolved_entity(format!("k{i}").into_bytes(), i64::from(i))),
            "value for k{i}"
        );
    }
    assert_eq!(missing, vec![VeniceKey::from_string("absent".to_string())]);
}

#[tokio::test]
async fn a_value_the_stream_cannot_read_is_an_error_item_and_the_rest_still_arrive() {
    // Built by hand so the unreadable value comes first, ahead of the values that must still arrive.
    let client = make_client(
        ClientConfig::for_test(),
        Arc::new(MultiGetTransport {
            values: HashMap::new(),
        }),
    );
    let entity = |avro_value: Vec<u8>| EntityResponse {
        avro_key: Vec::new(),
        venice_avro_schema_id: 1,
        avro_value: avro_value.into(),
    };
    let key = |k: &str| VeniceKey::from_string(k.to_string());
    let (tx, source) = mpsc::channel(4);
    for item in [
        (key("bad"), Some(entity(vec![0x02]))),
        (key("good"), Some(entity(encoded_entity(vec![0x01], 1)))),
        (key("absent"), None),
    ] {
        tx.send(Ok(item)).await.expect("send");
    }
    drop(tx);

    let StreamingHandle { mut rx, task } = read_stream_as::<_, EvolvedEntity>(
        StreamingHandle::new(source, tokio::spawn(async {})),
        Arc::clone(client.metadata()),
        evolved_entity_schema(),
        4,
    );
    let mut items = Vec::new();
    while let Some(item) = rx.recv().await {
        items.push(item);
    }
    task.await.expect("mapper finishes cleanly");

    assert_eq!(items.len(), 3, "one item per key: {items:?}");
    assert!(
        matches!(items[0], Err(VeniceError::DeserializationError(_))),
        "expected the truncated value to arrive as an error item, got {:?}",
        items[0]
    );
    assert_eq!(
        items[1].as_ref().expect("good value"),
        &(key("good"), Some(evolved_entity(vec![0x01], 1)))
    );
    assert_eq!(
        items[2].as_ref().expect("absent key"),
        &(key("absent"), None)
    );
}

#[tokio::test]
async fn stream_batch_get_typed_collects_values_and_the_keys_the_store_does_not_have() {
    let (client, keys) = typed_stream_client_and_keys();

    let response = client
        .stream_batch_get_typed::<_, EvolvedEntity>(keys, &evolved_entity_schema(), &NoContext)
        .await
        .expect("read succeeds");

    assert_eq!(response.value_map.len(), 3);
    assert_eq!(
        response
            .value_map
            .get(&VeniceKey::from_string("k2".to_string())),
        Some(&evolved_entity(b"k2".to_vec(), 2))
    );
    assert_eq!(
        response.non_existing_keys,
        vec![VeniceKey::from_string("absent".to_string())]
    );
    assert!(response.is_full_response);
}

#[tokio::test]
async fn stream_batch_get_typed_fails_when_one_value_cannot_be_read() {
    let values = [
        ("good".to_string(), encoded_entity(vec![0x01], 1)),
        ("bad".to_string(), vec![0x02]),
    ]
    .into_iter()
    .collect();
    let client = make_client(
        ClientConfig::for_test(),
        Arc::new(MultiGetTransport { values }),
    );
    let keys: HashSet<_> = ["good", "bad"]
        .into_iter()
        .map(|k| VeniceKey::from_string(k.to_string()))
        .collect();

    let result = client
        .stream_batch_get_typed::<_, EvolvedEntity>(keys, &evolved_entity_schema(), &NoContext)
        .await;
    assert!(
        matches!(result, Err(VeniceError::DeserializationError(_))),
        "expected the truncated value to fail the call, got {result:?}"
    );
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

// ---------------------------------------------------------------------------
// Store-level load controller
//
// **Java**: `LoadControlledAvroGenericStoreClient` wraps the retry client when
// `isStoreLoadControllerEnabled`; `StoreLoadController` counts a request as rejected only when it
// failed with `VeniceClientRateExceededException`, the store's read quota.
// ---------------------------------------------------------------------------

/// Answers every GET and POST with the error `fail` builds, counting the calls that reached it.
struct FailingTransport {
    calls: AtomicUsize,
    fail: fn() -> VeniceError,
}

impl FailingTransport {
    fn new(fail: fn() -> VeniceError) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            fail,
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl TransportClient for FailingTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err((self.fail)())
    }

    async fn post(
        &self,
        _request_path: &str,
        _headers: HashMap<String, String>,
        _body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err((self.fail)())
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

fn store_controller_config(enabled: bool, single_get_retry: bool) -> ClientConfig {
    ClientConfig::test_builder()
        .long_tail_retry_enabled_for_single_get(single_get_retry)
        .long_tail_retry_enabled_for_batch_get(false)
        .store_load_controller_enabled(enabled)
        .build()
        .expect("valid config")
}

/// Issue `count` single gets, each of which must fail with `RateExceeded`.
async fn gets_all_rate_exceeded(client: &AvroFastClient, count: usize) {
    let key = VeniceKey::from_string("k".to_string());
    for _ in 0..count {
        let result = client.get_entity(&key, &NoContext).await;
        assert!(
            matches!(result, Err(VeniceError::RateExceeded)),
            "{result:?}"
        );
    }
}

/// Off by default, as in Java: a store answering every read with `429` still gets every read.
#[tokio::test(start_paused = true)]
async fn the_store_load_controller_is_off_by_default() {
    let transport = FailingTransport::new(|| VeniceError::RateExceeded);
    let client = make_client(store_controller_config(false, false), transport.clone());
    assert!(client.store_load_controller.is_none());

    gets_all_rate_exceeded(&client, 50).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    gets_all_rate_exceeded(&client, 200).await;
    assert_eq!(transport.calls(), 250);
}

/// The store's `429`s raise the ratio, so once it is recomputed most later reads fail locally
/// with `RateExceeded` without reaching a server. Retry sits inside the controller, so shedding
/// works the same with single-get retry on.
#[tokio::test(start_paused = true)]
async fn store_quota_rejections_make_the_client_shed_later_reads() {
    for single_get_retry in [false, true] {
        let transport = FailingTransport::new(|| VeniceError::RateExceeded);
        let client = make_client(
            store_controller_config(true, single_get_retry),
            transport.clone(),
        );

        gets_all_rate_exceeded(&client, 50).await;
        assert_eq!(
            transport.calls(),
            50,
            "nothing is shed before the ratio is first recomputed"
        );
        // Past the 3 s update interval, so the next read recomputes the ratio.
        tokio::time::sleep(Duration::from_secs(4)).await;
        gets_all_rate_exceeded(&client, 200).await;

        // The ratio is capped at the default 0.9, so this is Binomial(200, 0.9): mean 180.
        let shed = 250 - transport.calls();
        assert!(
            (140..=200).contains(&shed),
            "retry {single_get_retry}: shed {shed}"
        );
    }
}

/// Only the store's read quota counts against it: a store failing reads for another reason is
/// never shed.
#[tokio::test(start_paused = true)]
async fn failures_other_than_store_quota_rejections_are_never_shed() {
    let transport = FailingTransport::new(|| VeniceError::HttpStatus {
        status: 500,
        request_path: "/storage".to_string(),
    });
    let client = make_client(store_controller_config(true, false), transport.clone());
    let key = VeniceKey::from_string("k".to_string());

    for round in [50, 200] {
        for _ in 0..round {
            let result = client.get_entity(&key, &NoContext).await;
            assert!(
                matches!(result, Err(VeniceError::HttpStatus { status: 500, .. })),
                "{result:?}"
            );
        }
        tokio::time::sleep(Duration::from_secs(4)).await;
    }
    assert_eq!(transport.calls(), 250);
}

/// A streaming read the controller sheds arrives the way a server's `429` does, as one
/// `RateExceeded` item, and the stream then ends. The admitted reads' `429`s also arrive as
/// stream items, and they are what raised the ratio, so the forwarding task must report them.
#[tokio::test(start_paused = true)]
async fn a_shed_streaming_read_arrives_as_one_rate_exceeded_item() {
    let transport = FailingTransport::new(|| VeniceError::RateExceeded);
    let client = make_client(store_controller_config(true, false), transport.clone());
    let keys: HashSet<VeniceKey<String>> = HashSet::from([VeniceKey::from_string("k".to_string())]);

    for round in [50, 200] {
        for _ in 0..round {
            let mut handle = client
                .stream_batch_get_entities_with_receiver(keys.clone(), &NoContext)
                .await
                .expect("a streaming read reports failures on the stream");
            let mut items = Vec::new();
            while let Some(item) = handle.rx.recv().await {
                items.push(item);
            }
            handle.task.await.expect("the stream ends cleanly");
            assert!(
                matches!(items.as_slice(), [Err(VeniceError::RateExceeded)]),
                "{items:?}"
            );
        }
        tokio::time::sleep(Duration::from_secs(4)).await;
    }
    let shed = 250 - transport.calls();
    assert!((140..=200).contains(&shed), "shed {shed}");
}

/// A shed read is recorded as Java records it: a rejection with reason
/// `THROTTLED_BY_LOAD_CONTROLLER`, a failed call with status `429`, and the ratio, which every
/// read records.
#[tokio::test(start_paused = true)]
async fn a_shed_read_is_recorded_as_a_rejection_and_a_429_call() {
    use crate::metrics::test_metrics::{
        get_counter_value_with_dimension, get_histogram_count_with_dimension, setup_test_metrics,
    };
    use opentelemetry::metrics::MeterProvider;

    let (reader, provider) = setup_test_metrics();
    let transport = FailingTransport::new(|| VeniceError::RateExceeded);
    let client = make_client_with_meter(
        store_controller_config(true, false),
        transport.clone(),
        Some(provider.meter(crate::metrics::DEFAULT_METER_NAME)),
    );

    gets_all_rate_exceeded(&client, 50).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    gets_all_rate_exceeded(&client, 200).await;
    let shed = 250 - transport.calls();
    assert!(shed > 0);

    let rejections = get_counter_value_with_dimension(
        &reader,
        "venice.fast_client.request.rejection_count",
        "venice.request.rejection_reason",
        "THROTTLED_BY_LOAD_CONTROLLER",
    );
    assert_eq!(rejections as usize, shed);
    // Sent reads fail with the server's 429 and shed ones with the client's.
    let calls_429 = get_counter_value_with_dimension(
        &reader,
        "venice.fast_client.call_count",
        "http.response.status_code",
        "429",
    );
    assert_eq!(calls_429, 250);
    let ratios = get_histogram_count_with_dimension(
        &reader,
        "venice.fast_client.request.rejection_ratio",
        "venice.request.method",
        "single_get",
    );
    assert_eq!(ratios, 250);
}
