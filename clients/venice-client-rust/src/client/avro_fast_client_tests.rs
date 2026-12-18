use super::*;
use crate::client::compute_result::ComputeValue;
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
    let entity: EvolvedEntity = read_as(
        value.clone(),
        &evolved_entity_schema(),
        &reader_names(&evolved_entity_schema()),
        1,
    )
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
    let entity: VersionOnly = read_as(value, &version_only, &reader_names(&version_only), 1)
        .expect("a narrower reader reads it");
    assert_eq!(entity, VersionOnly { version: 42 });
}

/// A reader schema can only take the conversions Avro allows. apache-avro's resolver would cast a
/// `long` read as an `int` with `as i32`, turning 2,147,483,648 into -2,147,483,648, so the read
/// fails instead, whatever the value, as it does in Java. A writer union branch that would need the
/// conversion fails only when the data holds it.
#[test]
fn a_typed_read_rejects_conversions_avro_does_not_allow() {
    let record = |field: &str, field_type: &str| {
        Schema::parse_str(&format!(
            r#"{{"type":"record","name":"r","fields":[{{"name":"{field}","type":{field_type}}}]}}"#
        ))
        .expect("schema parses")
    };
    let decode = |writer: &Schema, field: &str, value: AvroValue| {
        let datum = AvroValue::Record(vec![(field.to_string(), value)]);
        let bytes = apache_avro::to_avro_datum(writer, datum).expect("encodes");
        decode_with_writer_schema(Some(Arc::new(writer.clone())), 1, &bytes).expect("decodes")
    };
    let rejected = |result: VeniceResult<()>, expected: &str| match result {
        Err(VeniceError::SchemaError(message)) if message.contains(expected) => {}
        other => panic!("expected a SchemaError naming {expected:?}, got {other:?}"),
    };

    #[derive(Debug, serde::Deserialize)]
    struct Count {
        #[allow(dead_code)]
        count: i32,
    }
    let (long_writer, int_reader) = (record("count", r#""long""#), record("count", r#""int""#));
    for count in [2_147_483_648_i64, 5] {
        let value = decode(&long_writer, "count", AvroValue::Long(count));
        rejected(
            read_as::<Count, _>(value, &int_reader, &reader_names(&int_reader), 1).map(|_| ()),
            "count: a long cannot be read as an int",
        );
    }

    #[derive(Debug, serde::Deserialize)]
    struct Ratio {
        #[allow(dead_code)]
        ratio: f32,
    }
    let (double_writer, float_reader) = (
        record("ratio", r#""double""#),
        record("ratio", r#""float""#),
    );
    let value = decode(&double_writer, "ratio", AvroValue::Double(0.1));
    rejected(
        read_as::<Ratio, _>(value, &float_reader, &reader_names(&float_reader), 1).map(|_| ()),
        "ratio: a double cannot be read as a float",
    );

    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct Maybe {
        n: Option<i32>,
    }
    let (nullable_long, nullable_int) = (
        record("n", r#"["null","long"]"#),
        record("n", r#"["null","int"]"#),
    );
    let names = reader_names(&nullable_int);
    let null = decode(
        &nullable_long,
        "n",
        AvroValue::Union(0, Box::new(AvroValue::Null)),
    );
    assert_eq!(
        read_as::<Maybe, _>(null, &nullable_int, &names, 1).expect("a null reads"),
        Maybe { n: None }
    );
    let long = decode(
        &nullable_long,
        "n",
        AvroValue::Union(1, Box::new(AvroValue::Long(7))),
    );
    rejected(
        read_as::<Maybe, _>(long, &nullable_int, &names, 1).map(|_| ()),
        "n: a long cannot be read as an int",
    );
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

    let profile: Profile =
        read_as(value, &schema, &reader_names(&schema), 2).expect("the value reads into Profile");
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
        let err =
            read_as::<EvolvedEntity, _>(value, &reader_schema, &reader_names(&reader_schema), 4)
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
    let err = read_as::<PlainBytes, _>(value, &entity_schema(), &reader_names(&entity_schema()), 5)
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
    AvroFastClient::from_store_client(inner, &config).expect("valid retry config")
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
async fn clients_with_the_same_meter_name_can_record_to_different_providers() {
    use crate::metrics::test_metrics::{get_counter_value_with_dimension, setup_test_metrics};
    use crate::metrics::{DIM_HTTP_STATUS_CODE, METRIC_CALL_COUNT};

    let (reader_a, provider_a) = setup_test_metrics();
    let (reader_b, provider_b) = setup_test_metrics();
    let build = |provider| {
        let config = ClientConfig::test_builder()
            .meter_name("shared-scope")
            .meter_provider(provider)
            .build()
            .unwrap();
        make_client(config, CountingTransport::new(Duration::ZERO, None))
    };
    let client_a = build(provider_a);
    let client_b = build(provider_b);
    let key = VeniceKey::from_string("missing".to_string());
    let count = |reader| {
        get_counter_value_with_dimension(reader, METRIC_CALL_COUNT, DIM_HTTP_STATUS_CODE, "404")
    };

    assert!(
        client_a
            .get_entity(&key, &NoContext)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!((count(&reader_a), count(&reader_b)), (1, 0));
    assert!(
        client_b
            .get_entity(&key, &NoContext)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!((count(&reader_a), count(&reader_b)), (1, 1));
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

/// A value schema whose fields carry logical types: a `uuid` string, a `uuid` fixed, a
/// `timestamp-millis`, a `date`, a `decimal` and two `duration`s.
const LOGICAL_TYPES_SCHEMA: &str = r#"{"type":"record","name":"Event","fields":[
     {"name":"id","type":{"type":"string","logicalType":"uuid"}},
     {"name":"raw_id","type":{"type":"fixed","name":"RawId","size":16,"logicalType":"uuid"}},
     {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
     {"name":"day","type":{"type":"int","logicalType":"date"}},
     {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}},
     {"name":"wait","type":{"type":"fixed","name":"Wait","size":12,"logicalType":"duration"}},
     {"name":"timeout","type":{"type":"fixed","name":"Timeout","size":12,"logicalType":"duration"}}]}"#;

/// [`LOGICAL_TYPES_SCHEMA`] without its logical types: the types its values are stored as.
const PLAIN_TYPES_SCHEMA: &str = r#"{"type":"record","name":"Event","fields":[
     {"name":"id","type":"string"},
     {"name":"raw_id","type":{"type":"fixed","name":"RawId","size":16}},
     {"name":"at","type":"long"},
     {"name":"day","type":"int"},
     {"name":"amount","type":"bytes"},
     {"name":"wait","type":{"type":"fixed","name":"Wait","size":12}},
     {"name":"timeout","type":{"type":"fixed","name":"Timeout","size":12}}]}"#;

/// The fields of an [`LOGICAL_TYPES_SCHEMA`] value, as the types they are stored as.
fn plain_event_fields(id: &str) -> Vec<(String, AvroValue)> {
    vec![
        ("id".to_string(), AvroValue::String(id.to_string())),
        (
            "raw_id".to_string(),
            AvroValue::Fixed(16, (0..16).collect()),
        ),
        ("at".to_string(), AvroValue::Long(1_700_000_000_000)),
        ("day".to_string(), AvroValue::Int(19_000)),
        ("amount".to_string(), AvroValue::Bytes(vec![0x04, 0xd2])),
        ("wait".to_string(), AvroValue::Fixed(12, vec![1; 12])),
        ("timeout".to_string(), AvroValue::Fixed(12, vec![2; 12])),
    ]
}

/// A client whose value schema 1 is `writer_schema`, answering every read with `value`.
fn make_client_for_schema(writer_schema: &str, value: Vec<u8>) -> AvroFastClient {
    let client = make_client(
        ClientConfig::for_test(),
        CountingTransport::new(Duration::ZERO, Some(value)),
    );
    client
        .metadata()
        .insert_value_schema_str_for_test(1, writer_schema.to_string());
    client
}

/// A value decodes into the types its logical types are stored as, as Java returns it. In
/// particular a 16-byte string with a `uuid` logical type stays that string, where reading it as
/// the 16 raw bytes of a UUID would turn it into a different one, and a `uuid` fixed is read
/// without the length prefix its encoding does not have.
///
/// **Java**: `FastAvroGenericDeserializer` builds fast-avro's `FastGenericDatumReader` without a
/// `GenericData`, and Avro 1.10's `GenericData` registers no conversions.
#[tokio::test]
async fn a_value_decodes_into_the_types_its_logical_types_are_stored_as() {
    let plain = Schema::parse_str(PLAIN_TYPES_SCHEMA).expect("schema parses");
    let fields = plain_event_fields("ABCDEFGHIJKLMNOP");
    let bytes =
        apache_avro::to_avro_datum(&plain, AvroValue::Record(fields.clone())).expect("encodes");
    let client = make_client_for_schema(LOGICAL_TYPES_SCHEMA, bytes);

    let value = client
        .get(&VeniceKey::from_string("k".to_string()), &NoContext)
        .await
        .expect("read succeeds")
        .expect("key present");

    assert_eq!(value, AvroValue::Record(fields));
}

#[derive(Debug, PartialEq, serde::Deserialize)]
struct PlainEvent {
    id: String,
    #[serde(with = "serde_bytes")]
    raw_id: Vec<u8>,
    at: i64,
    day: i32,
    #[serde(with = "serde_bytes")]
    amount: Vec<u8>,
    #[serde(with = "serde_bytes")]
    wait: Vec<u8>,
    #[serde(with = "serde_bytes")]
    timeout: Vec<u8>,
}

fn plain_event(id: &str) -> PlainEvent {
    PlainEvent {
        id: id.to_string(),
        raw_id: (0..16).collect(),
        at: 1_700_000_000_000,
        day: 19_000,
        amount: vec![0x04, 0xd2],
        wait: vec![1; 12],
        timeout: vec![2; 12],
    }
}

/// A typed read resolves a field by the type it is stored as, so a reader can declare a writer's
/// `timestamp-millis` as a plain `long`, and a plain `long` as a `timestamp-millis`, and likewise
/// for the other logical types.
///
/// **Java**: Avro 1.10's `ResolvingGrammarGenerator` matches the writer and reader by
/// `Schema.getType()` and never looks at the logical type.
#[tokio::test]
async fn a_typed_read_resolves_a_logical_type_by_the_type_it_is_stored_as() {
    let key = VeniceKey::from_string("k".to_string());
    let plain = Schema::parse_str(PLAIN_TYPES_SCHEMA).expect("schema parses");
    let uuid = "67e55044-10b1-426f-9247-bb680e5fe0c8";
    let bytes = apache_avro::to_avro_datum(&plain, AvroValue::Record(plain_event_fields(uuid)))
        .expect("encodes");

    // The writer's logical types, read as plain types.
    let client = make_client_for_schema(LOGICAL_TYPES_SCHEMA, bytes.clone());
    let event: Option<PlainEvent> = client
        .get_typed(&key, &plain, &NoContext)
        .await
        .expect("a logical type reads as the type it is stored as");
    assert_eq!(event, Some(plain_event(uuid)));

    // Plain writer types, read with logical types. The `uuid` fixed is left out: apache-avro
    // parses it without its size, so a reader cannot declare it.
    let reader = Schema::parse_str(&LOGICAL_TYPES_SCHEMA.replace(
        r#"{"type":"fixed","name":"RawId","size":16,"logicalType":"uuid"}"#,
        r#"{"type":"fixed","name":"RawId","size":16}"#,
    ))
    .expect("schema parses");
    let client = make_client_for_schema(PLAIN_TYPES_SCHEMA, bytes);
    let event: Option<PlainEvent> = client
        .get_typed(&key, &reader, &NoContext)
        .await
        .expect("a plain type reads as a logical type stored as it");
    assert_eq!(event, Some(plain_event(uuid)));
}

#[derive(Debug, PartialEq, serde::Deserialize)]
struct Amount {
    #[serde(with = "serde_bytes")]
    amount: Vec<u8>,
}

/// Read an `amount` written as `writer_type` holding `value` with a reader declaring it as
/// `reader_type`.
async fn read_amount(
    writer_type: &str,
    value: AvroValue,
    reader_type: &str,
) -> VeniceResult<Option<Amount>> {
    let record = |field_type: &str| {
        format!(
            r#"{{"type":"record","name":"r","fields":[{{"name":"amount","type":{field_type}}}]}}"#
        )
    };
    let writer = record(writer_type);
    let bytes = apache_avro::to_avro_datum(
        &Schema::parse_str(&writer).expect("schema parses"),
        AvroValue::Record(vec![("amount".to_string(), value)]),
    )
    .expect("encodes");
    let reader = Schema::parse_str(&record(reader_type)).expect("schema parses");
    make_client_for_schema(&writer, bytes)
        .get_typed(
            &VeniceKey::from_string("k".to_string()),
            &reader,
            &NoContext,
        )
        .await
}

/// A typed read checks a field by the type it is stored as on both sides, so a reader `decimal`
/// takes neither a fixed into bytes, bytes into a fixed, nor a fixed of another size, all of
/// which apache-avro's decimal resolution lets through, and a reader `big-decimal` reads the bytes
/// it is stored as, where apache-avro's resolution panics on bytes that do not hold one.
#[tokio::test]
async fn a_typed_read_checks_a_logical_type_by_the_type_it_is_stored_as() {
    let fixed = r#"{"type":"fixed","name":"A","size":2}"#;
    let stored = || AvroValue::Fixed(2, vec![0x04, 0xd2]);
    let rejected = |result: VeniceResult<Option<Amount>>, case: &str| {
        assert!(
            matches!(result, Err(VeniceError::SchemaError(_))),
            "{case}: expected a SchemaError, got {result:?}"
        );
    };

    rejected(
        read_amount(
            fixed,
            stored(),
            r#"{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}"#,
        )
        .await,
        "a fixed read as a bytes decimal",
    );
    let fixed_decimal =
        r#"{"type":"fixed","name":"A","size":4,"logicalType":"decimal","precision":4,"scale":2}"#;
    rejected(
        read_amount(
            r#""bytes""#,
            AvroValue::Bytes(vec![0x04, 0xd2]),
            fixed_decimal,
        )
        .await,
        "bytes read as a fixed decimal",
    );
    rejected(
        read_amount(fixed, stored(), fixed_decimal).await,
        "a fixed read as a fixed decimal of another size",
    );
    assert_eq!(
        read_amount(
            r#""bytes""#,
            AvroValue::Bytes(vec![0x04, 0xd2]),
            r#"{"type":"bytes","logicalType":"big-decimal"}"#,
        )
        .await
        .expect("a big-decimal reads as the bytes it is stored as"),
        Some(Amount {
            amount: vec![0x04, 0xd2]
        })
    );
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

/// Answers each GET with the next body in order, repeating the last, counting calls.
struct SequenceTransport {
    bodies: Vec<Vec<u8>>,
    calls: AtomicUsize,
}

impl SequenceTransport {
    fn new(bodies: Vec<Vec<u8>>) -> Arc<Self> {
        Arc::new(Self {
            bodies,
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl TransportClient for SequenceTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let body = &self.bodies[call.min(self.bodies.len() - 1)];
        Ok(TransportClientResponse::new(
            1,
            CompressionStrategy::NoOp,
            body.clone(),
        ))
    }
}

/// The value is decoded inside the attempt that fetched it, so with single-get retry enabled a
/// value that does not decode makes an error retry against the other replica, as in Java, instead
/// of winning the race as raw bytes and then failing the caller.
#[tokio::test]
async fn a_value_that_does_not_decode_is_read_from_the_other_replica() {
    let key = VeniceKey::from_string("k".to_string());
    let mut unreadable = encoded_entity(vec![0xbe], 42);
    unreadable.push(0);
    let readable = encoded_entity(vec![0xbe], 42);
    let config = config_with_retry_flags(true, false, false);

    let transport = SequenceTransport::new(vec![unreadable.clone(), readable.clone()]);
    let client = make_client(config.clone(), transport.clone());
    let value = client
        .get(&key, &NoContext)
        .await
        .expect("the error retry reads the value");
    match value {
        Some(AvroValue::Record(fields)) => assert_eq!(fields[1].1, AvroValue::Int(42)),
        other => panic!("expected a record, got {other:?}"),
    }
    assert_eq!(transport.calls(), 2);

    let transport = SequenceTransport::new(vec![unreadable, readable]);
    let client = make_client(config, transport.clone());
    let entity: Option<EvolvedEntity> = client
        .get_typed(&key, &evolved_entity_schema(), &NoContext)
        .await
        .expect("the error retry reads the value");
    assert_eq!(entity, Some(evolved_entity(vec![0xbe], 42)));
    assert_eq!(transport.calls(), 2);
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

thread_local! {
    /// Set while a test's captured execution context runs a task on this thread.
    static IN_CAPTURED_CONTEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A captured context that marks the thread while it runs a task, and restores the mark when the
/// task panics too.
struct MarkingContext;

impl crate::transport::CapturedContext for MarkingContext {
    fn run(&self, task: &mut dyn FnMut()) {
        struct Restore(bool);
        impl Drop for Restore {
            fn drop(&mut self) {
                IN_CAPTURED_CONTEXT.set(self.0);
            }
        }
        let _restore = Restore(IN_CAPTURED_CONTEXT.replace(true));
        task();
    }
}

/// Counts the reads that captured a context.
#[derive(Default)]
struct CountingProvider(AtomicUsize);

impl crate::transport::ExecutionContextProvider for CountingProvider {
    fn capture(&self) -> Arc<dyn crate::transport::CapturedContext> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Arc::new(MarkingContext)
    }
}

/// A value whose deserialization notes whether it ran under the captured context.
#[derive(Debug)]
struct DecodedUnderContext(bool);

impl<'de> serde::Deserialize<'de> for DecodedUnderContext {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        serde::de::IgnoredAny::deserialize(deserializer)?;
        Ok(DecodedUnderContext(IN_CAPTURED_CONTEXT.get()))
    }
}

/// With an execution context provider, each read captures the context once, on the calling task,
/// and decodes its values under it: a single get on the request's task and a batch get on the
/// blocking pool, with and without long-tail retry. Without a provider, nothing runs under it.
#[tokio::test]
async fn reads_decode_their_values_under_the_captured_execution_context() {
    let key = VeniceKey::from_string("k1".to_string());
    for retry in [false, true] {
        for with_provider in [true, false] {
            let provider = Arc::new(CountingProvider::default());
            let mut builder = ClientConfig::test_builder()
                .long_tail_retry_enabled_for_single_get(retry)
                .long_tail_retry_enabled_for_batch_get(retry);
            if with_provider {
                builder = builder.execution_context_provider(provider.clone());
            }
            let config = builder.build().expect("valid config");

            let single = make_client(
                config.clone(),
                CountingTransport::new(Duration::ZERO, Some(encoded_entity(vec![0xbe], 42))),
            );
            let value: Option<DecodedUnderContext> = single
                .get_typed(&key, &evolved_entity_schema(), &NoContext)
                .await
                .expect("read succeeds");
            assert_eq!(
                value.expect("key present").0,
                with_provider,
                "single get, retry {retry}"
            );

            let batch = make_client(
                config,
                Arc::new(MultiGetTransport {
                    values: HashMap::from([("k1".to_string(), encoded_entity(vec![0xbe], 42))]),
                }),
            );
            let values: HashMap<_, DecodedUnderContext> = batch
                .batch_get_typed(
                    HashSet::from([key.clone()]),
                    &evolved_entity_schema(),
                    &NoContext,
                )
                .await
                .expect("read succeeds");
            assert_eq!(
                values.get(&key).expect("key present").0,
                with_provider,
                "batch get, retry {retry}"
            );

            let expected_captures = if with_provider { 2 } else { 0 };
            assert_eq!(
                provider.0.load(Ordering::SeqCst),
                expected_captures,
                "one capture per read, retry {retry}"
            );
            assert!(
                !IN_CAPTURED_CONTEXT.get(),
                "the calling thread is left unmarked"
            );
        }
    }
}

#[tokio::test]
async fn a_read_that_reenters_the_client_keeps_the_context_it_captured() {
    let provider = Arc::new(CountingProvider::default());
    let config = ClientConfig::test_builder()
        .execution_context_provider(provider.clone())
        .build()
        .expect("valid config");
    let client = make_client(config, CountingTransport::new(Duration::ZERO, None));

    // The retry layer passes its context to the client's own entry points when it does not
    // retry a stream (no threshold for the key count).
    let captured = client.inner.call_context(&NoContext);
    let reentered = client.inner.call_context(&captured);

    assert!(reentered.has_execution_context());
    assert_eq!(provider.0.load(Ordering::SeqCst), 1, "captured once");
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
        matches!(result, Err(VeniceError::ClientException(ref msg))
            if msg.contains("At least one route did not complete")
                && msg.contains("value schema id 1")),
        "expected the truncated value to fail its route and the call, got {result:?}"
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

/// Serves the first batch request from `first` and every later one from `rest`.
struct FirstBatchThenTransport {
    first: MultiGetTransport,
    rest: MultiGetTransport,
    posts: AtomicUsize,
}

#[async_trait]
impl TransportClient for FirstBatchThenTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::KeyNotFound)
    }

    async fn post(
        &self,
        request_path: &str,
        headers: HashMap<String, String>,
        body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        if self.posts.fetch_add(1, Ordering::SeqCst) == 0 {
            self.first.post(request_path, headers, body).await
        } else {
            self.rest.post(request_path, headers, body).await
        }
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

/// A client with batch-get retry on whose first batch request returns an unreadable value for
/// `k2`, and whose later requests return readable values for `k1` to `k3`.
fn client_with_an_unreadable_first_answer() -> (AvroFastClient, HashSet<VeniceKey<String>>) {
    let readable: HashMap<String, Vec<u8>> = (1..=3)
        .map(|i| {
            (
                format!("k{i}"),
                encoded_entity(format!("k{i}").into_bytes(), i),
            )
        })
        .collect();
    let mut first = readable.clone();
    first.insert("k2".to_string(), vec![0x02]);
    let transport = FirstBatchThenTransport {
        first: MultiGetTransport { values: first },
        rest: MultiGetTransport { values: readable },
        posts: AtomicUsize::new(0),
    };
    let client = make_client(
        config_with_retry_flags(false, true, false),
        Arc::new(transport),
    );
    let keys = ["k1", "k2", "k3", "absent"]
        .into_iter()
        .map(|k| VeniceKey::from_string(k.to_string()))
        .collect();
    (client, keys)
}

/// Values are read inside their route, so a value that does not read fails the route and the
/// retry asks for its keys again, as in Java. Reading after the call would have let the
/// unreadable value through as the key's answer.
#[tokio::test(start_paused = true)]
async fn a_value_that_does_not_read_is_asked_for_again_by_the_batch_retry() {
    let expected = |i: i32| evolved_entity(format!("k{i}").into_bytes(), i64::from(i));

    let (client, keys) = client_with_an_unreadable_first_answer();
    let values = client
        .batch_get(keys, &NoContext)
        .await
        .expect("the retry reads every value");
    assert_eq!(values.len(), 3);

    let (client, keys) = client_with_an_unreadable_first_answer();
    let entities: HashMap<_, EvolvedEntity> = client
        .batch_get_typed(keys, &evolved_entity_schema(), &NoContext)
        .await
        .expect("the retry reads every value");
    assert_eq!(
        entities.get(&VeniceKey::from_string("k2".to_string())),
        Some(&expected(2))
    );
    assert_eq!(entities.len(), 3);

    let (client, keys) = client_with_an_unreadable_first_answer();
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
    assert_eq!(
        found.get(&VeniceKey::from_string("k2".to_string())),
        Some(&expected(2))
    );
    assert_eq!(found.len(), 3);
    assert_eq!(missing, vec![VeniceKey::from_string("absent".to_string())]);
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
async fn a_value_the_collected_stream_cannot_read_leaves_its_route_out() {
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

    // Without retry, the failed route's keys get no answer, as a failed route's keys get none
    // in Java's partial streaming, so the response is not full.
    let response = client
        .stream_batch_get_typed::<_, EvolvedEntity>(keys, &evolved_entity_schema(), &NoContext)
        .await
        .expect("a partial stream does not fail on a failed route");
    assert!(!response.is_full_response);
    assert!(
        !response
            .value_map
            .contains_key(&VeniceKey::from_string("bad".to_string()))
    );
    assert!(response.non_existing_keys.is_empty());
}

// ---------------------------------------------------------------------------
// Retry selection
//
// **Java**: `ClientFactory.java:113-115` wraps the dispatching client with
// `RetriableAvroGenericStoreClient` when any long-tail retry flag is enabled, and its `get`,
// `streamingBatchGet` and `compute` check no flag, so every read then goes through it.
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
    }
}

/// Closing the client stops the retry budgets' refill loops, as Java's `close` shuts down the
/// executor they run on (`RetriableAvroGenericStoreClient.java:358-359`).
#[tokio::test(start_paused = true)]
async fn closing_the_client_stops_the_retry_budget_refill() {
    let client = make_client(
        ClientConfig::for_test(),
        CountingTransport::new(Duration::ZERO, Some(encoded_entity(vec![], 1))),
    );
    client
        .get_entity(&VeniceKey::from_string("k".to_string()), &NoContext)
        .await
        .expect("read succeeds");
    client.close().await.expect("closes");
    tokio::time::sleep(Duration::from_millis(
        2 * crate::config::client_config::DEFAULT_LONG_TAIL_RETRY_BUDGET_ENFORCEMENT_WINDOW_MS,
    ))
    .await;
    let retry_client = client
        .retry_client
        .as_ref()
        .expect("retry is on by default");
    assert!(
        retry_client
            .retry_token_buckets_for_test()
            .iter()
            .all(Option::is_none),
        "no refill ran after close"
    );
}

/// Once any retry flag builds the retry client, every read goes through it: a slow single get
/// makes a long-tail retry with only batch-get retry on, and a compute result that does not decode
/// is asked for again with only single-get retry on.
#[tokio::test(start_paused = true)]
async fn every_read_retries_when_any_retry_flag_is_set() {
    let slow_original = Duration::from_millis(50);
    let key = VeniceKey::from_string("k".to_string());
    let transport = CountingTransport::new(slow_original, Some(encoded_entity(vec![], 1)));
    let client = make_client(
        config_with_retry_flags(false, true, false),
        transport.clone(),
    );
    assert!(client.get_entity(&key, &NoContext).await.unwrap().is_some());
    assert_eq!(transport.calls(), 2, "the long-tail retry was sent");

    let transport = Arc::new(ComputeTransport {
        k4_unreadable_once: true,
        ..ComputeTransport::default()
    });
    let client = make_client(
        config_with_retry_flags(true, false, false),
        transport.clone(),
    );
    client
        .metadata()
        .insert_value_schema_str_for_test(2, MEMBER_SCHEMA.to_string());
    let results = client
        .compute()
        .project(["name"])
        .execute(string_keys(&["k1", "k4"]), &NoContext)
        .await
        .expect("the retry decodes every result");
    assert_eq!(results.len(), 2);
    assert_eq!(transport.posts.load(Ordering::SeqCst), 2);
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
/// `RateExceeded` item, and the stream then ends. Single gets that fail on a `429` raise the
/// ratio here, since an admitted streaming read does not count against the store (see
/// `streaming_reads_alone_never_raise_the_store_ratio`).
#[tokio::test(start_paused = true)]
async fn a_shed_streaming_read_arrives_as_one_rate_exceeded_item() {
    let transport = FailingTransport::new(|| VeniceError::RateExceeded);
    let client = make_client(store_controller_config(true, false), transport.clone());
    let keys: HashSet<VeniceKey<String>> = HashSet::from([VeniceKey::from_string("k".to_string())]);
    gets_all_rate_exceeded(&client, 50).await;
    tokio::time::sleep(Duration::from_secs(4)).await;

    for _ in 0..200 {
        let items = stream_items(
            client
                .stream_batch_get_entities_with_receiver(keys.clone(), &NoContext)
                .await
                .expect("a streaming read reports failures on the stream"),
        )
        .await;
        assert!(
            matches!(items.as_slice(), [Err(VeniceError::RateExceeded)]),
            "{items:?}"
        );
    }
    let shed = 250 - transport.calls();
    assert!((140..=200).contains(&shed), "shed {shed}");
}

/// Every item of a stream, once it has ended cleanly.
async fn stream_items<V>(
    mut handle: StreamingHandle<VeniceKey<String>, V>,
) -> Vec<VeniceResult<(VeniceKey<String>, Option<V>)>> {
    let mut items = Vec::new();
    while let Some(item) = handle.rx.recv().await {
        items.push(item);
    }
    handle.task.await.expect("the stream ends cleanly");
    items
}

/// A streaming read the servers reject for read quota counts as accepted, as in Java: it allows
/// partial success, so it completes normally, and Java's controller hears only how a request
/// completed. Streaming reads alone therefore never get a read shed.
///
/// **Java**: `LoadControlledAvroGenericStoreClient.java` lines 62-65 and 97-100,
/// `DispatchingAvroGenericStoreClient.java` lines 629-650.
#[tokio::test(start_paused = true)]
async fn streaming_reads_alone_never_raise_the_store_ratio() {
    let transport = FailingTransport::new(|| VeniceError::RateExceeded);
    let client = make_client(store_controller_config(true, false), transport.clone());
    let keys: HashSet<VeniceKey<String>> = HashSet::from([VeniceKey::from_string("k".to_string())]);
    let compute = client.compute().project(["version"]);

    for round in [50, 200] {
        for read in 0..round {
            let items = if read % 2 == 0 {
                stream_items(
                    client
                        .stream_batch_get_entities_with_receiver(keys.clone(), &NoContext)
                        .await
                        .expect("streams"),
                )
                .await
                .len()
            } else {
                stream_items(
                    compute
                        .streaming_execute_with_receiver(keys.clone(), &NoContext)
                        .await
                        .expect("streams"),
                )
                .await
                .len()
            };
            assert_eq!(items, 1, "the route's 429");
        }
        tokio::time::sleep(Duration::from_secs(4)).await;
    }
    assert_eq!(transport.calls(), 250, "nothing is shed");
}

/// `ClientConfig`'s fields are public, so a setting `build()` rejects can still be set on a built
/// config. Creating a client from it fails as `build()` does, rather than reading a VSON store as
/// Avro or routing as if `har_clusters` were empty.
#[test]
fn a_client_rejects_unsupported_settings_set_after_build() {
    let mut vson = ClientConfig::for_test();
    vson.vson_store = true;
    let mut har = ClientConfig::for_test();
    har.har_clusters = HashSet::from(["cluster1".to_string()]);
    for (setting, config) in [("vson_store", vson), ("har_clusters", har)] {
        let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
            config.clone(),
            CountingTransport::new(Duration::ZERO, Some(Vec::new())),
        ));
        let inner = Arc::new(AvroGenericStoreClient::new_with_transport(
            metadata,
            config.clone(),
            FailingTransport::new(|| VeniceError::RateExceeded),
        ));
        let error = AvroFastClient::from_store_client(inner, &config)
            .err()
            .unwrap_or_else(|| panic!("{setting} is rejected"));
        assert!(
            matches!(error, VeniceError::ConfigError(ref m) if m.contains(setting)),
            "{error:?}"
        );
    }
}

/// The collected partial reads fail only when the store-level load controller sheds the request,
/// as Java's do: a read the controller admits and the servers reject for read quota comes back as
/// a map without the rejected keys, with `is_full_response` false. On the stream the two are the
/// same `RateExceeded` item, so these reads shed before the stream exists.
///
/// **Java**: `LoadControlledAvroGenericStoreClient` fails a shed request (lines 53-57, 84-88), and
/// a request that allows partial success completes normally whatever its routes did
/// (`DispatchingAvroGenericStoreClient.java` lines 629-650).
#[tokio::test(start_paused = true)]
async fn a_collected_partial_read_fails_when_shed_but_not_on_a_rejected_route() {
    let transport = FailingTransport::new(|| VeniceError::RateExceeded);
    let client = make_client(store_controller_config(true, false), transport.clone());
    // Single gets that fail on a 429 raise the controller's ratio.
    gets_all_rate_exceeded(&client, 50).await;
    tokio::time::sleep(Duration::from_secs(4)).await;

    let keys: HashSet<VeniceKey<String>> = HashSet::from([VeniceKey::from_string("k".to_string())]);
    let compute = client.compute().project(["version"]);
    let mut shed = 0;
    for read in 0..200 {
        let result = if read % 2 == 0 {
            client
                .stream_batch_get_typed::<_, EvolvedEntity>(
                    keys.clone(),
                    &evolved_entity_schema(),
                    &NoContext,
                )
                .await
                .map(|map| {
                    (
                        map.value_map.len(),
                        map.non_existing_keys,
                        map.is_full_response,
                    )
                })
        } else {
            compute
                .streaming_execute(keys.clone(), &NoContext)
                .await
                .map(|map| {
                    (
                        map.value_map.len(),
                        map.non_existing_keys,
                        map.is_full_response,
                    )
                })
        };
        match result {
            Err(VeniceError::RateExceeded) => shed += 1,
            Ok(answered) => assert_eq!(answered, (0, Vec::new(), false), "read {read}"),
            Err(e) => panic!("read {read}: {e:?}"),
        }
    }
    assert_eq!(shed, 250 - transport.calls(), "only a shed read fails");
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
        "throttled_by_load_controller",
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

// ---------------------------------------------------------------------------
// Read compute
// ---------------------------------------------------------------------------

/// Value schema 2 for the compute tests.
const MEMBER_SCHEMA: &str = r#"{"type":"record","name":"Member","namespace":"com.example","fields":[
    {"name":"name","type":"string"},
    {"name":"embedding","type":["null",{"type":"array","items":"float"}]},
    {"name":"tags","type":{"type":"map","values":"string"}}]}"#;

fn floats(values: &[f32]) -> AvroValue {
    AvroValue::Array(values.iter().map(|&v| AvroValue::Float(v)).collect())
}

/// The stored members: `k1` with a 3-element embedding, `k2` with none, `k3` with a 1-element one,
/// and `k4`, which the server answers with bytes that do not decode.
fn members() -> HashMap<String, Vec<(String, AvroValue)>> {
    let member = |name: &str, embedding: Option<&[f32]>, tags: &[&str]| {
        vec![
            ("name".to_string(), AvroValue::String(name.to_string())),
            (
                "embedding".to_string(),
                match embedding {
                    Some(embedding) => AvroValue::Union(1, Box::new(floats(embedding))),
                    None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                },
            ),
            (
                "tags".to_string(),
                AvroValue::Map(
                    tags.iter()
                        .map(|tag| (tag.to_string(), AvroValue::String("x".to_string())))
                        .collect(),
                ),
            ),
        ]
    };
    HashMap::from([
        (
            "k1".to_string(),
            member("ann", Some(&[1.0, 2.0, 3.0]), &["a", "b"]),
        ),
        ("k2".to_string(), member("bob", None, &[])),
        ("k3".to_string(), member("cal", Some(&[1.0]), &["a"])),
        ("k4".to_string(), member("dee", None, &[])),
    ])
}

/// Answers compute requests the way a Venice server does, from [`members`]: it decodes the
/// operations and the result schema the request carries and, for each requested key it has,
/// returns the projected fields and the computed results under that schema. A key it does not
/// have is left out, and `k4` comes back as bytes that do not decode, on every request or, with
/// `k4_unreadable_once`, on the first only. It records the value schema id each request names.
#[derive(Default)]
struct ComputeTransport {
    value_schema_ids: std::sync::Mutex<Vec<String>>,
    k4_unreadable_once: bool,
    posts: AtomicUsize,
}

impl ComputeTransport {
    fn value_schema_ids(&self) -> Vec<String> {
        self.value_schema_ids.lock().expect("lock").clone()
    }
}

/// One operation as the server reads it: its type, the value field it reads, its vector and the
/// result field it writes.
fn read_operation(operation: &AvroValue) -> (i32, String, Vec<f32>, String) {
    let AvroValue::Union(0, operation) = operation else {
        panic!("expected the ComputeOperation branch, got {operation:?}");
    };
    let AvroValue::Record(operation) = operation.as_ref() else {
        panic!("expected a ComputeOperation record, got {operation:?}");
    };
    let (AvroValue::Int(operation_type), AvroValue::Union(branch, inner)) =
        (&operation[0].1, &operation[1].1)
    else {
        panic!("unexpected operation {operation:?}");
    };
    assert_eq!(
        *branch as i32, *operation_type,
        "the union branch is the type"
    );
    let AvroValue::Record(inner) = inner.as_ref() else {
        panic!("expected an operation record, got {inner:?}");
    };
    let field = |name: &str| {
        inner
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.clone())
    };
    let string = |name: &str| match field(name) {
        Some(AvroValue::String(s)) => s,
        other => panic!("{name}: {other:?}"),
    };
    let param = inner
        .iter()
        .find(|(name, _)| name.ends_with("Param"))
        .map(|(_, param)| match param {
            AvroValue::Array(values) => values
                .iter()
                .map(|v| match v {
                    AvroValue::Float(f) => *f,
                    other => panic!("param {other:?}"),
                })
                .collect(),
            other => panic!("param {other:?}"),
        })
        .unwrap_or_default();
    (
        *operation_type,
        string("field"),
        param,
        string("resultFieldName"),
    )
}

/// What the server computes for one stored value. **Java**: the `ReadComputeOperator`s, which
/// write null for a null field and record an error for vectors of different lengths.
fn compute_on_server(
    result_schema: &Schema,
    operations: &[AvroValue],
    value: &[(String, AvroValue)],
) -> AvroValue {
    let stored = |name: &str| {
        value
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| match v {
                AvroValue::Union(_, inner) => inner.as_ref().clone(),
                other => other.clone(),
            })
            .unwrap_or_else(|| panic!("no field {name}"))
    };
    let mut results = HashMap::new();
    let mut errors = HashMap::new();
    for operation in operations {
        let (operation_type, field, param, result_field) = read_operation(operation);
        let result = match (operation_type, stored(&field)) {
            (3, AvroValue::Map(map)) => AvroValue::Int(map.len() as i32),
            (3, AvroValue::Array(items)) => AvroValue::Int(items.len() as i32),
            (_, AvroValue::Null) => AvroValue::Null,
            (_, AvroValue::Array(items)) if items.len() != param.len() => {
                errors.insert(
                    result_field.clone(),
                    AvroValue::String(format!(
                        "Failed to compute because size of param: {} while size of value vector: {}",
                        param.len(),
                        items.len()
                    )),
                );
                AvroValue::Null
            }
            (_, AvroValue::Array(items)) => {
                let vector: Vec<f32> = items
                    .iter()
                    .map(|v| match v {
                        AvroValue::Float(f) => *f,
                        other => panic!("{other:?}"),
                    })
                    .collect();
                let dot: f32 = vector.iter().zip(&param).map(|(a, b)| a * b).sum();
                match operation_type {
                    0 => AvroValue::Float(dot),
                    1 => {
                        let norm = |v: &[f32]| v.iter().map(|x| x * x).sum::<f32>().sqrt();
                        AvroValue::Float(dot / (norm(&vector) * norm(&param)))
                    }
                    2 => floats(
                        &vector
                            .iter()
                            .zip(&param)
                            .map(|(a, b)| a * b)
                            .collect::<Vec<_>>(),
                    ),
                    other => panic!("operation {other}"),
                }
            }
            other => panic!("unexpected operation on {other:?}"),
        };
        results.insert(result_field, result);
    }
    let Schema::Record(record) = result_schema else {
        panic!("the result schema is a record");
    };
    let fields = record
        .fields
        .iter()
        .map(|field| {
            let value = if field.name == crate::client::compute_result::COMPUTATION_ERROR_MAP_FIELD
            {
                AvroValue::Map(errors.clone())
            } else {
                results
                    .remove(&field.name)
                    .unwrap_or_else(|| stored(&field.name))
            };
            (field.name.clone(), value)
        })
        .collect();
    AvroValue::Record(fields)
        .resolve(result_schema)
        .expect("the result fits the result schema")
}

#[async_trait]
impl TransportClient for ComputeTransport {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::KeyNotFound)
    }

    async fn post(
        &self,
        _request_path: &str,
        headers: HashMap<String, String>,
        body: Vec<u8>,
    ) -> VeniceResult<TransportClientResponse> {
        self.value_schema_ids.lock().expect("lock").push(
            headers
                .get("X-VENICE-COMPUTE-VALUE-SCHEMA-ID")
                .cloned()
                .unwrap_or_default(),
        );
        let first_post = self.posts.fetch_add(1, Ordering::SeqCst) == 0;
        let k4_unreadable = first_post || !self.k4_unreadable_once;
        let schemas = crate::schema::compute_protocol_schemas()?;
        let mut body = body.as_slice();
        let request = apache_avro::from_avro_datum(&schemas.request, &mut body, None)
            .expect("the request decodes as ComputeRequestV3");
        let AvroValue::Record(request) = request else {
            panic!("expected a record, got {request:?}");
        };
        let (AvroValue::Array(operations), AvroValue::String(result_schema)) =
            (&request[0].1, &request[1].1)
        else {
            panic!("unexpected request {request:?}");
        };
        let result_schema = Schema::parse_str(result_schema).expect("the result schema parses");
        let members = members();
        let mut records = Vec::new();
        while !body.is_empty() {
            let key = apache_avro::from_avro_datum(&schemas.router_key, &mut body, None)
                .expect("a compute request key decodes");
            let AvroValue::Record(key) = key else {
                panic!("expected a record, got {key:?}");
            };
            let (AvroValue::Int(key_index), AvroValue::Bytes(key_bytes)) = (&key[0].1, &key[1].1)
            else {
                panic!("unexpected request key {key:?}");
            };
            let AvroValue::String(key) =
                apache_avro::from_avro_datum(&Schema::String, &mut key_bytes.as_slice(), None)
                    .expect("a string key decodes")
            else {
                panic!("expected a string key");
            };
            let Some(value) = members.get(&key) else {
                continue;
            };
            let bytes = if key == "k4" && k4_unreadable {
                vec![0x03]
            } else {
                apache_avro::to_avro_datum(
                    &result_schema,
                    compute_on_server(&result_schema, operations, value),
                )
                .expect("the result encodes")
            };
            records.push((*key_index, bytes));
        }
        Ok(TransportClientResponse::new(
            1,
            CompressionStrategy::NoOp,
            crate::schema::test_schemas::encode_compute_response(&records),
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

/// A client on [`ComputeTransport`] whose latest value schema is [`MEMBER_SCHEMA`].
fn compute_client(config: ClientConfig) -> (AvroFastClient, Arc<ComputeTransport>) {
    let transport = Arc::new(ComputeTransport::default());
    let client = make_client(config, transport.clone());
    client
        .metadata()
        .insert_value_schema_str_for_test(2, MEMBER_SCHEMA.to_string());
    (client, transport)
}

fn string_keys(keys: &[&str]) -> HashSet<VeniceKey<String>> {
    keys.iter()
        .map(|key| VeniceKey::from_string(key.to_string()))
        .collect()
}

/// The builder's request goes to the servers, which compute it, and each found key comes back
/// with its projected fields and results, a null field's result as null and a server error in
/// place of the result it could not compute. With compute retry on, the request goes through the
/// retry client and comes back the same.
#[tokio::test]
async fn compute_projects_fields_and_runs_operations_on_the_servers() {
    for compute_retry in [false, true] {
        let (client, transport) =
            compute_client(config_with_retry_flags(false, false, compute_retry));
        let results = client
            .compute()
            .project(["name"])
            .count("tags", "tag_count")
            .dot_product("embedding", vec![1.0, 0.5, 2.0], "dot")
            .cosine_similarity("embedding", [2.0, 4.0, 6.0], "cosine")
            .hadamard_product("embedding", &[2.0, 2.0, 2.0][..], "product")
            .execute(string_keys(&["k1", "k2", "k3", "missing"]), &NoContext)
            .await
            .expect("the request computes");

        assert_eq!(
            results.len(),
            3,
            "retry {compute_retry}: the missing key is left out"
        );
        let k1 = &results[&VeniceKey::from_string("k1".to_string())];
        assert_eq!(k1.get_string("name").unwrap(), "ann");
        assert_eq!(k1.get_int("tag_count").unwrap(), 2);
        assert_eq!(k1.get_float("dot").unwrap(), 8.0);
        assert!((k1.get_float("cosine").unwrap() - 1.0).abs() < 1e-6);
        assert_eq!(k1.get_float_array("product").unwrap(), vec![2.0, 4.0, 6.0]);
        assert!(!k1.has_computation_error());

        let k2 = &results[&VeniceKey::from_string("k2".to_string())];
        assert_eq!(k2.get_int("tag_count").unwrap(), 0);
        assert_eq!(k2.get("dot").unwrap(), &ComputeValue::Null);

        let k3 = &results[&VeniceKey::from_string("k3".to_string())];
        let err = k3
            .get_float("dot")
            .expect_err("the server could not compute it");
        assert!(err.to_string().contains("size of param: 3"), "{err}");

        assert!(
            transport.value_schema_ids().iter().all(|id| id == "2"),
            "the request names the schema its result schema was built from: {:?}",
            transport.value_schema_ids()
        );
    }
}

/// A projected field the latest value schema does not have fails the request, unless projection
/// field validation is off, in which case the field is left out and the rest computes.
#[tokio::test]
async fn an_unknown_projected_field_fails_unless_projection_validation_is_off() {
    let (client, _) = compute_client(ClientConfig::for_test());
    let error = client
        .compute()
        .project(["name", "not_yet"])
        .execute(string_keys(&["k1"]), &NoContext)
        .await
        .expect_err("validation is on by default");
    assert!(
        matches!(&error, VeniceError::SchemaError(m) if m == "Unknown project field: not_yet"),
        "got {error:?}"
    );

    let (client, _) = compute_client(
        ClientConfig::test_builder()
            .projection_field_validation_enabled(false)
            .build()
            .expect("valid config"),
    );
    let results = client
        .compute()
        .project(["name", "not_yet"])
        .execute(string_keys(&["k1"]), &NoContext)
        .await
        .expect("the unknown field is left out");
    let k1 = &results[&VeniceKey::from_string("k1".to_string())];
    assert_eq!(k1.get_string("name").unwrap(), "ann");
    assert!(!k1.fields().contains_key("not_yet"));
}

/// The streaming forms deliver each key as it arrives and a key the store does not have with
/// `None`. A result that does not decode fails its route, so without retry its key gets no item,
/// as a failed route's keys get none in Java's partial streaming.
#[tokio::test]
async fn compute_streams_results_and_reports_missing_keys() {
    let (client, _) = compute_client(ClientConfig::for_test());
    // A field projected twice is returned once.
    let request = client
        .compute()
        .project(["name", "name"])
        .project(["name"])
        .count("tags", "tag_count");

    let response = request
        .streaming_execute(string_keys(&["k1", "k2", "missing"]), &NoContext)
        .await
        .expect("the request computes");
    assert!(response.is_full_response);
    assert_eq!(response.value_map.len(), 2);
    assert_eq!(
        response.non_existing_keys,
        vec![VeniceKey::from_string("missing".to_string())]
    );

    let mut handle = request
        .streaming_execute_with_receiver(string_keys(&["k1", "k4"]), &NoContext)
        .await
        .expect("the request is sent");
    let mut found = Vec::new();
    while let Some(item) = handle.rx.recv().await {
        match item.expect("a failed route sends no error item") {
            (key, Some(result)) => found.push((key, result)),
            (key, None) => panic!("{key:?} is stored"),
        }
    }
    handle.task.await.expect("the stream ends cleanly");
    // `k1` arrives only when the route lists it before `k4`.
    for (key, result) in &found {
        assert_eq!(key, &VeniceKey::from_string("k1".to_string()));
        assert_eq!(result.get_string("name").unwrap(), "ann");
        assert_eq!(result.fields().len(), 2, "name and tag_count");
    }

    let response = request
        .streaming_execute(string_keys(&["k1", "k4"]), &NoContext)
        .await
        .expect("a partial stream does not fail on a failed route");
    assert!(!response.is_full_response);
    assert!(
        !response
            .value_map
            .contains_key(&VeniceKey::from_string("k4".to_string()))
    );
}

/// Results are decoded inside their route, so a result that does not decode fails the route and
/// the compute retry asks for its keys again, as in Java.
#[tokio::test(start_paused = true)]
async fn a_compute_result_that_does_not_decode_is_asked_for_again_by_the_retry() {
    let transport = Arc::new(ComputeTransport {
        k4_unreadable_once: true,
        ..ComputeTransport::default()
    });
    let client = make_client(
        config_with_retry_flags(false, false, true),
        transport.clone(),
    );
    client
        .metadata()
        .insert_value_schema_str_for_test(2, MEMBER_SCHEMA.to_string());

    let results = client
        .compute()
        .project(["name"])
        .execute(string_keys(&["k1", "k4"]), &NoContext)
        .await
        .expect("the retry decodes every result");
    assert_eq!(
        results[&VeniceKey::from_string("k4".to_string())]
            .get_string("name")
            .unwrap(),
        "dee"
    );
    assert_eq!(results.len(), 2);
    assert_eq!(transport.posts.load(Ordering::SeqCst), 2);
}

/// A request that does not fit the value schema fails before anything is sent.
#[tokio::test]
async fn compute_checks_the_request_before_sending_it() {
    let (client, transport) = compute_client(ClientConfig::for_test());
    let err = client
        .compute()
        .count("name", "name_count")
        .execute(string_keys(&["k1"]), &NoContext)
        .await
        .expect_err("a count needs an array or a map");
    assert!(
        matches!(&err, VeniceError::SchemaError(m) if m == "COUNT field: name isn't 'ARRAY' or 'MAP' type"),
        "{err:?}"
    );
    assert!(transport.value_schema_ids().is_empty(), "nothing was sent");
}

/// The result schema is built once per value schema and request shape: a new value schema gets
/// a result schema built, and the request checked, against it.
#[tokio::test]
async fn compute_builds_the_result_schema_once_per_value_schema() {
    let (client, transport) = compute_client(ClientConfig::for_test());
    let keys = || string_keys(&["k1"]);
    let request = client.compute().count("tags", "tag_count");
    request.execute(keys(), &NoContext).await.expect("computes");
    request.execute(keys(), &NoContext).await.expect("computes");
    client
        .compute()
        .count("tags", "tag_count")
        .execute(keys(), &NoContext)
        .await
        .expect("computes");
    assert_eq!(client.compute_result_schemas().len(), 1);
    let prepared = request.prepare().unwrap();
    assert_eq!(prepared.value_schema_id(), 2);
    assert_eq!(prepared.source_value_schema(), MEMBER_SCHEMA);
    let result_schema = prepared.result_schema().to_owned();

    // Schema 3 drops `tags`.
    client.metadata().insert_value_schema_str_for_test(
        3,
        r#"{"type":"record","name":"Member","namespace":"com.example","fields":[
            {"name":"name","type":"string"}]}"#
            .to_string(),
    );
    assert_eq!(prepared.source_value_schema(), MEMBER_SCHEMA);
    assert_eq!(prepared.result_schema(), result_schema);
    let results = prepared.execute(keys(), &NoContext).await.unwrap();
    assert_eq!(
        results[&VeniceKey::from_string("k1".to_string())]
            .get_int("tag_count")
            .unwrap(),
        2
    );
    let err = request
        .execute(keys(), &NoContext)
        .await
        .expect_err("schema 3 has no tags");
    assert!(
        err.to_string().contains("Unknown COUNT field: tags"),
        "{err}"
    );
    client
        .compute()
        .project(["name"])
        .execute(keys(), &NoContext)
        .await
        .expect("computes");
    assert_eq!(client.compute_result_schemas().len(), 2);
    assert_eq!(transport.value_schema_ids(), vec!["2", "2", "2", "2", "3"]);
}

/// A streaming compute the store-level load controller sheds arrives as one `RateExceeded` item,
/// as a shed streaming batch get does.
#[tokio::test(start_paused = true)]
async fn a_shed_compute_stream_arrives_as_one_rate_exceeded_item() {
    let transport = FailingTransport::new(|| VeniceError::RateExceeded);
    let client = make_client(store_controller_config(true, false), transport.clone());
    let keys: HashSet<VeniceKey<String>> = HashSet::from([VeniceKey::from_string("k".to_string())]);
    let request = client.compute().project(["version"]);
    gets_all_rate_exceeded(&client, 50).await;
    tokio::time::sleep(Duration::from_secs(4)).await;

    for _ in 0..200 {
        let items = stream_items(
            request
                .streaming_execute_with_receiver(keys.clone(), &NoContext)
                .await
                .expect("a streaming compute reports failures on the stream"),
        )
        .await;
        assert!(
            matches!(items.as_slice(), [Err(VeniceError::RateExceeded)]),
            "{items:?}"
        );
    }
    let shed = 250 - transport.calls();
    assert!((140..=200).contains(&shed), "shed {shed}");
}

/// A client that has not started fails a compute request as it fails any read, before building
/// anything from schemas it does not have yet.
#[tokio::test]
async fn compute_on_a_client_that_has_not_started_fails_as_reads_do() {
    let config = ClientConfig::for_test();
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config.clone(),
        CountingTransport::new(Duration::ZERO, Some(Vec::new())),
    ));
    let transport = Arc::new(ComputeTransport::default());
    let inner = Arc::new(AvroGenericStoreClient::new_with_transport(
        metadata,
        config.clone(),
        transport.clone(),
    ));
    let client = AvroFastClient::from_store_client(inner, &config).expect("valid retry config");

    let err = client
        .compute()
        .project(["name"])
        .execute(string_keys(&["k1"]), &NoContext)
        .await
        .expect_err("the client has not started");
    assert!(matches!(err, VeniceError::MetadataError(_)), "{err:?}");
    assert!(transport.value_schema_ids().is_empty(), "nothing was sent");
}
