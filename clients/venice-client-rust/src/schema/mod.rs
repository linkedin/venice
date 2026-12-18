//! Schema handling for Venice metadata and data records
//!
//! This module provides Avro schema parsing and deserialization for Venice protocol records.

use crate::error::{VeniceError, VeniceResult};
use crate::meta::metadata_response::MetadataResponseRecord;
use apache_avro::schema::{
    ArraySchema, FixedSchema, MapSchema, Name, NamesRef, Namespace, RecordField, RecordSchema,
    ResolvedSchema, UnionSchema,
};
use apache_avro::{Schema, from_avro_datum, to_avro_datum, to_value, types::Value as AvroValue};
use serde::Serialize;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::Cursor;

pub(crate) mod avro_binary;

#[cfg(test)]
pub(crate) mod test_schemas {
    //! Minimal Avro schemas and payloads shared by `#[cfg(test)]` call sites
    //! across the crate. Kept in one place so the constants don't drift
    //! between modules. The schemas omit the annotations a server-side schema
    //! registry may attach: enough for a direct Avro roundtrip in tests, not
    //! wire-compatible with Venice.
    use apache_avro::Schema;
    use apache_avro::types::Value;
    use std::collections::HashMap;

    pub(crate) const COMPUTE_RESPONSE_RECORD_V1: &str = r#"{
        "type":"record","name":"ComputeResponseRecordV1",
        "fields":[
            {"name":"keyIndex","type":"int"},
            {"name":"value","type":"bytes"}
        ]
    }"#;

    pub(crate) const STREAMING_FOOTER_RECORD_V1: &str = r#"{
        "type":"record","name":"StreamingFooterRecordV1",
        "fields":[
            {"name":"status","type":"int"},
            {"name":"detail","type":"bytes"},
            {"name":"trailerHeaders","type":{"type":"map","values":"string"}}
        ]
    }"#;

    /// A compute response body: one `ComputeResponseRecordV1` per `(keyIndex, value)`, the wire
    /// format a Venice server returns from a compute POST.
    pub(crate) fn encode_compute_response(records: &[(i32, Vec<u8>)]) -> Vec<u8> {
        let schema = Schema::parse_str(COMPUTE_RESPONSE_RECORD_V1).unwrap();
        let mut buf = Vec::new();
        for (key_index, value) in records {
            let record = Value::Record(vec![
                ("keyIndex".to_string(), Value::Int(*key_index)),
                ("value".to_string(), Value::Bytes(value.clone())),
            ]);
            buf.extend(apache_avro::to_avro_datum(&schema, record).unwrap());
        }
        buf
    }

    /// A multi-get response body: one `MultiGetResponseRecordV1` per
    /// `(keyIndex, value, schemaId)`, the wire format a Venice server returns
    /// from a multi-get POST.
    pub(crate) fn encode_multi_get_response(records: &[(i32, Vec<u8>, i32)]) -> Vec<u8> {
        let schema = super::load_multi_get_response_schema().unwrap();
        let mut buf = Vec::new();
        for (key_index, value, schema_id) in records {
            let record = Value::Record(vec![
                ("keyIndex".to_string(), Value::Int(*key_index)),
                ("value".to_string(), Value::Bytes(value.clone())),
                ("schemaId".to_string(), Value::Int(*schema_id)),
            ]);
            buf.extend(apache_avro::to_avro_datum(&schema, record).unwrap());
        }
        buf
    }

    /// A store whose metadata response is built from synthetic values, so
    /// tests can exercise the metadata decoding path without captured data.
    pub(crate) struct SyntheticStore {
        pub(crate) current_version: i32,
        pub(crate) compression_strategy: i32,
        pub(crate) value_schema_count: usize,
        pub(crate) host_count: usize,
        pub(crate) helix_group_count: usize,
        pub(crate) partitioner_params: &'static [(&'static str, &'static str)],
    }

    impl SyntheticStore {
        pub(crate) const PARTITION_COUNT: i32 = 4;
        const REPLICAS_PER_PARTITION: usize = 3;
        const PARTITIONER_CLASS: &'static str =
            "com.linkedin.venice.partitioner.DefaultVenicePartitioner";
        /// The cluster's batch-get and compute retry thresholds, sent from v5 on.
        const RETRY_POLICY: &'static str = "1-:50";

        /// A store with two value schemas and one host per helix group.
        pub(crate) fn small() -> Self {
            Self {
                current_version: 1,
                compression_strategy: 0,
                value_schema_count: 2,
                host_count: 5,
                helix_group_count: 5,
                partitioner_params: &[],
            }
        }

        /// A ZSTD_WITH_DICT store with eight value schemas and several hosts
        /// per helix group.
        pub(crate) fn large() -> Self {
            Self {
                current_version: 78,
                compression_strategy: 3,
                value_schema_count: 8,
                host_count: 21,
                helix_group_count: 9,
                partitioner_params: &[("seed", "17")],
            }
        }

        fn host(index: usize) -> String {
            format!("https://venice-server-{index}.example.com:1690")
        }

        fn key_schema() -> String {
            r#"{"type":"record","name":"Key","namespace":"com.example.synthetic","fields":[{"name":"id","type":"string"}]}"#.to_string()
        }

        /// Value schema `id`: each later schema appends one nullable field,
        /// the way a store's schema evolves.
        fn value_schema(id: usize) -> String {
            let mut fields = vec![r#"{"name":"f1","type":"long"}"#.to_string()];
            fields.extend(
                (2..=id).map(|n| {
                    format!(r#"{{"name":"f{n}","type":["null","string"],"default":null}}"#)
                }),
            );
            format!(
                r#"{{"type":"record","name":"Value","namespace":"com.example.synthetic","fields":[{}]}}"#,
                fields.join(",")
            )
        }

        fn routing_info(&self) -> Vec<(String, Vec<String>)> {
            (0..Self::PARTITION_COUNT as usize)
                .map(|partition| {
                    let replicas = (0..Self::REPLICAS_PER_PARTITION)
                        .map(|r| {
                            Self::host(
                                (partition * Self::REPLICAS_PER_PARTITION + r) % self.host_count,
                            )
                        })
                        .collect();
                    (partition.to_string(), replicas)
                })
                .collect()
        }

        fn helix_group_info(&self) -> Vec<(String, i32)> {
            (0..self.host_count)
                .map(|i| (Self::host(i), (i % self.helix_group_count) as i32))
                .collect()
        }

        fn value_schemas(&self) -> Vec<(String, String)> {
            (1..=self.value_schema_count)
                .map(|id| (id.to_string(), Self::value_schema(id)))
                .collect()
        }

        /// Encode this store's `MetadataResponseRecord` with `schema`, one
        /// of the embedded writer schemas, and return it with the JSON that
        /// the decoded `MetadataResponseRecord` serializes back to.
        ///
        /// Fields are filled by name, so the same store encodes with every
        /// embedded schema, v2 to v6.
        pub(crate) fn encode(&self, schema: &Schema) -> (Vec<u8>, serde_json::Value) {
            fn map<V>(
                entries: impl IntoIterator<Item = (String, V)>,
                f: impl Fn(V) -> Value,
            ) -> Value {
                Value::Map(entries.into_iter().map(|(k, v)| (k, f(v))).collect())
            }
            fn present(value: Value) -> Value {
                Value::Union(1, Box::new(value))
            }

            let Schema::Record(record) = schema else {
                panic!("MetadataResponseRecord schema must be a record");
            };
            let fields = record
                .fields
                .iter()
                .map(|field| {
                    let value = match field.name.as_str() {
                        "versionMetadata" => present(self.version_properties(&field.schema)),
                        "versions" => Value::Array(vec![Value::Int(self.current_version)]),
                        "keySchema" => {
                            present(map([("1".to_string(), Self::key_schema())], Value::String))
                        }
                        "valueSchemas" => present(map(self.value_schemas(), Value::String)),
                        "latestSuperSetValueSchemaId" => present(Value::Int(-1)),
                        "routingInfo" => present(map(self.routing_info(), |replicas| {
                            Value::Array(replicas.into_iter().map(Value::String).collect())
                        })),
                        "helixGroupInfo" => present(map(self.helix_group_info(), Value::Int)),
                        "batchGetLimit" => Value::Int(500),
                        "externalStorageReadMode" => Value::Int(0),
                        "multiKeyLongTailRetryThresholdsInMs" => {
                            Value::String(Self::RETRY_POLICY.to_string())
                        }
                        "currentVersionType" => Value::Int(0),
                        other => panic!("unexpected MetadataResponseRecord field {other}"),
                    };
                    (field.name.clone(), value)
                })
                .collect();
            let bytes = apache_avro::to_avro_datum(schema, Value::Record(fields))
                .expect("synthetic metadata response must encode");
            // A schema older than v5 has no retry policy field, so the record decodes to its
            // default, the empty string.
            let retry_policy = if record
                .fields
                .iter()
                .any(|f| f.name == "multiKeyLongTailRetryThresholdsInMs")
            {
                Self::RETRY_POLICY
            } else {
                ""
            };

            let expected = serde_json::json!({
                "versionMetadata": {
                    "currentVersion": self.current_version,
                    "compressionStrategy": self.compression_strategy,
                    "partitionCount": Self::PARTITION_COUNT,
                    "partitionerClass": Self::PARTITIONER_CLASS,
                    "partitionerParams": self.partitioner_params.iter()
                        .map(|(k, v)| (k.to_string(), serde_json::Value::from(*v)))
                        .collect::<serde_json::Map<_, _>>(),
                    "amplificationFactor": 1,
                    "storageMode": 0,
                },
                "versions": [self.current_version],
                "keySchema": { "1": Self::key_schema() },
                "valueSchemas": self.value_schemas().into_iter().collect::<HashMap<_, _>>(),
                "routingInfo": self.routing_info().into_iter().collect::<HashMap<_, _>>(),
                "helixGroupInfo": self.helix_group_info().into_iter().collect::<HashMap<_, _>>(),
                "batchGetLimit": 500,
                "latestSuperSetValueSchemaId": -1,
                "externalStorageReadMode": 0,
                "multiKeyLongTailRetryThresholdsInMs": retry_policy,
            });
            (bytes, expected)
        }

        /// The `VersionProperties` record, filled by name from the union
        /// schema of the `versionMetadata` field.
        fn version_properties(&self, union_schema: &Schema) -> Value {
            let Schema::Union(union) = union_schema else {
                panic!("versionMetadata must be a union");
            };
            let Some(Schema::Record(record)) = union.variants().get(1) else {
                panic!("versionMetadata's second branch must be a record");
            };
            Value::Record(
                record
                    .fields
                    .iter()
                    .map(|field| {
                        let value = match field.name.as_str() {
                            "currentVersion" => Value::Int(self.current_version),
                            "compressionStrategy" => Value::Int(self.compression_strategy),
                            "partitionCount" => Value::Int(Self::PARTITION_COUNT),
                            "partitionerClass" => {
                                Value::String(Self::PARTITIONER_CLASS.to_string())
                            }
                            "partitionerParams" => Value::Map(
                                self.partitioner_params
                                    .iter()
                                    .map(|(k, v)| (k.to_string(), Value::String(v.to_string())))
                                    .collect(),
                            ),
                            "amplificationFactor" => Value::Int(1),
                            "storageMode" => Value::Int(0),
                            other => panic!("unexpected VersionProperties field {other}"),
                        };
                        (field.name.clone(), value)
                    })
                    .collect(),
            )
        }
    }
}

/// Serialize a key to Avro binary format using the given key schema.
///
/// # Arguments
/// * `schema` - The Avro schema to use for serialization
/// * `key` - The key to serialize
///
/// # Errors
/// Returns error if the key cannot be converted to an Avro value or serialized.
pub fn serialize_key<K: Serialize>(schema: &Schema, key: &K) -> VeniceResult<Vec<u8>> {
    let value = to_value(key).map_err(|e| {
        VeniceError::SerializationError(format!("Failed to convert key to Avro value: {}", e))
    })?;
    // A string, int or long key for a schema of exactly that type is written
    // directly: `to_avro_datum` would accept it and produce the same bytes,
    // after resolving the schema twice.
    if let Some(bytes) = avro_binary::encode_primitive(schema, &value) {
        return Ok(bytes);
    }
    // A composite key arrives from serde as a map, but Avro records are
    // positional on the wire, so it has to be resolved against the schema to
    // pick up declaration order. Resolution is deliberately restricted to the
    // map case: `resolve` also performs numeric promotion, and applying it to
    // scalars would turn an out-of-range key into a silently truncated one --
    // `Long(9_000_000_000)` against an `"int"` schema resolves to
    // `Int(410065408)`, i.e. a successful read of the wrong row.
    //
    // Resolution narrows integer fields even inside nested structures. Check
    // the original values before resolution loses their width.
    let value = match value {
        AvroValue::Map(_) => {
            let resolution_error = |e| {
                VeniceError::SerializationError(format!(
                    "Failed to resolve composite key against schema: {}",
                    e
                ))
            };
            let resolved = ResolvedSchema::try_from(schema).map_err(resolution_error)?;
            reject_out_of_range_int_fields(
                schema,
                &value,
                resolved.get_names(),
                &schema.namespace(),
                "key",
            )?;
            value.resolve(schema).map_err(resolution_error)?
        }
        other => other,
    };
    encode_key_datum(schema, value)
}

fn key_encoding_error(error: impl std::fmt::Display) -> VeniceError {
    VeniceError::SerializationError(format!("Failed to serialize key to Avro binary: {error}"))
}

fn encode_key_datum(schema: &Schema, value: AvroValue) -> VeniceResult<Vec<u8>> {
    let order_maps = contains_avro_map(&value);
    let bytes = to_avro_datum(schema, value).map_err(key_encoding_error)?;
    if !order_maps {
        return Ok(bytes);
    }

    // Rewrite the encoder's output rather than resolving values again. Re-encoding a
    // non-map field could change its bytes (for example, the case of a UUID string).
    let mut input = Cursor::new(bytes.as_slice());
    let resolved = ResolvedSchema::try_from(schema).map_err(key_encoding_error)?;
    let mut ordered = Vec::with_capacity(bytes.len());
    order_key_maps(
        &mut input,
        &mut ordered,
        schema,
        resolved.get_names(),
        &schema.namespace(),
    )?;
    if input.position() != bytes.len() as u64 {
        return Err(key_encoding_error("trailing bytes in the encoded key"));
    }
    Ok(ordered)
}

fn contains_avro_map(value: &AvroValue) -> bool {
    match value {
        AvroValue::Map(_) => true,
        AvroValue::Array(items) => items.iter().any(contains_avro_map),
        AvroValue::Record(fields) => fields.iter().any(|(_, value)| contains_avro_map(value)),
        AvroValue::Union(_, value) => contains_avro_map(value),
        _ => false,
    }
}

fn order_key_maps(
    input: &mut Cursor<&[u8]>,
    bytes: &mut Vec<u8>,
    schema: &Schema,
    names: &NamesRef<'_>,
    namespace: &Namespace,
) -> VeniceResult<()> {
    use avro_binary::{write_bytes, write_long};

    match schema {
        Schema::Ref { name } => {
            let name = name.fully_qualified_name(namespace);
            let schema = names
                .get(&name)
                .ok_or_else(|| key_encoding_error(format_args!("unknown Avro type {name:?}")))?;
            order_key_maps(input, bytes, schema, names, &name.namespace)?;
        }
        Schema::Record(record) => {
            let namespace = record.name.fully_qualified_name(namespace).namespace;
            for field in &record.fields {
                order_key_maps(input, bytes, &field.schema, names, &namespace)?;
            }
        }
        Schema::Union(union) => {
            let index = read_key_long(input)?;
            let invalid_index =
                || key_encoding_error(format_args!("invalid Avro union index {index}"));
            let branch_index = usize::try_from(index).map_err(|_| invalid_index())?;
            let branch = union
                .variants()
                .get(branch_index)
                .ok_or_else(invalid_index)?;
            write_long(bytes, index);
            order_key_maps(input, bytes, branch, names, namespace)?;
        }
        Schema::Array(array) => {
            let count = read_key_collection_size(input, bytes)?;
            for _ in 0..count {
                order_key_maps(input, bytes, &array.items, names, namespace)?;
            }
            finish_key_collection(input, bytes, count)?;
        }
        Schema::Map(map) => {
            let count = read_key_collection_size(input, bytes)?;
            let mut entries = Vec::new();
            let mut values = Vec::new();
            for _ in 0..count {
                let AvroValue::String(key) =
                    from_avro_datum(&Schema::String, input, None).map_err(key_encoding_error)?
                else {
                    return Err(key_encoding_error("expected a string map key"));
                };
                let start = values.len();
                order_key_maps(input, &mut values, &map.types, names, namespace)?;
                entries.push((key, start..values.len()));
            }
            // Venice's DeterministicMapOrderGenericDatumWriter uses Java String order.
            entries.sort_unstable_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            for (key, range) in entries {
                write_bytes(bytes, key.as_bytes());
                bytes.extend_from_slice(&values[range]);
            }
            finish_key_collection(input, bytes, count)?;
        }
        _ => {
            let start = input.position() as usize;
            from_avro_datum(schema, input, None).map_err(key_encoding_error)?;
            let end = input.position() as usize;
            bytes.extend_from_slice(&input.get_ref()[start..end]);
        }
    }
    Ok(())
}

fn read_key_long(input: &mut Cursor<&[u8]>) -> VeniceResult<i64> {
    match from_avro_datum(&Schema::Long, input, None).map_err(key_encoding_error)? {
        AvroValue::Long(value) => Ok(value),
        _ => Err(key_encoding_error("expected an Avro long")),
    }
}

// apache-avro's datum encoder writes one positive block followed by zero, or
// just zero when the array or map is empty.
fn read_key_collection_size(input: &mut Cursor<&[u8]>, output: &mut Vec<u8>) -> VeniceResult<i64> {
    let count = read_key_long(input)?;
    if count < 0 {
        return Err(key_encoding_error(
            "expected a nonnegative Avro block count",
        ));
    }
    avro_binary::write_long(output, count);
    Ok(count)
}

fn finish_key_collection(
    input: &mut Cursor<&[u8]>,
    output: &mut Vec<u8>,
    count: i64,
) -> VeniceResult<()> {
    if count > 0 {
        if read_key_long(input)? != 0 {
            return Err(key_encoding_error(
                "expected the end of the Avro collection",
            ));
        }
        avro_binary::write_long(output, 0);
    }
    Ok(())
}

/// Reject overflowing `long` to `int` conversions along the path `Value::resolve` takes.
/// The resolver itself reports incompatible shapes and missing fields.
fn reject_out_of_range_int_fields(
    schema: &Schema,
    value: &AvroValue,
    names: &NamesRef<'_>,
    namespace: &Namespace,
    field_name: &str,
) -> VeniceResult<()> {
    let value = match value {
        AvroValue::Union(_, inner) => inner.as_ref(),
        other => other,
    };

    match (schema, value) {
        (Schema::Int, AvroValue::Long(n)) if i32::try_from(*n).is_err() => {
            Err(VeniceError::SerializationError(format!(
                "Key field '{field_name}' is declared int but the value does not fit in 32 bits; \
                 resolving it would silently truncate the key"
            )))
        }
        (Schema::Record(record), _) => {
            for field in &record.fields {
                let supplied = match value {
                    AvroValue::Map(fields) => fields.get(&field.name),
                    AvroValue::Record(fields) => fields
                        .iter()
                        .rev()
                        .find(|(name, _)| name == &field.name)
                        .map(|(_, value)| value),
                    _ => None,
                };
                if let Some(supplied) = supplied {
                    reject_out_of_range_int_fields(
                        &field.schema,
                        supplied,
                        names,
                        namespace,
                        &field.name,
                    )?;
                }
            }
            Ok(())
        }
        (Schema::Array(array), AvroValue::Array(items)) => items.iter().try_for_each(|item| {
            reject_out_of_range_int_fields(&array.items, item, names, namespace, field_name)
        }),
        (Schema::Map(map), AvroValue::Map(entries)) => entries.values().try_for_each(|entry| {
            reject_out_of_range_int_fields(&map.types, entry, names, namespace, field_name)
        }),
        (Schema::Union(union), _) => {
            if let Some((_, branch)) =
                union.find_schema_with_known_schemata(value, Some(names), namespace)
            {
                reject_out_of_range_int_fields(branch, value, names, namespace, field_name)?;
            }
            Ok(())
        }
        (Schema::Ref { name }, _) => {
            let name = name.fully_qualified_name(namespace);
            if let Some(schema) = names.get(&name) {
                reject_out_of_range_int_fields(schema, value, names, &name.namespace, field_name)?;
            }
            Ok(())
        }
        // Leave other conversions and schema mismatches to the Avro resolver.
        _ => Ok(()),
    }
}

/// Deserialize an Avro-encoded store value using a schema string fetched from the
/// Venice schema registry.
///
/// This is the generic entry point for decoding Venice GET responses once the
/// caller has resolved the schema string for the record's schema ID (e.g. from
/// `RequestBasedMetadata::get_value_schema` or the `valueSchemas` map in a
/// metadata response).
///
/// # Arguments
/// * `avro_bytes` — raw Avro binary payload (e.g. the decompressed body from a
///   Venice GET response after stripping the schema-ID header)
/// * `schema_str` — Avro schema as a JSON string, exactly as stored in the
///   Venice schema registry (the string values of the `valueSchemas` map in a
///   metadata response)
///
/// # Returns
/// The decoded [`apache_avro::types::Value`] preserving full Avro type information.
/// Callers can convert it to JSON with the private `avro_value_to_json` helper or
/// deserialize it into a concrete Rust type via `apache_avro::from_value`.
///
/// # Errors
/// * [`VeniceError::SchemaError`] — the schema string is not valid Avro JSON
/// * [`VeniceError::DeserializationError`] — the bytes do not match the schema
pub fn deserialize_avro_response(avro_bytes: &[u8], schema_str: &str) -> VeniceResult<AvroValue> {
    let schema = Schema::parse_str(schema_str)
        .map_err(|e| VeniceError::SchemaError(format!("Failed to parse schema: {}", e)))?;

    let mut reader = Cursor::new(avro_bytes);
    from_avro_datum(&schema, &mut reader, None)
        .map_err(|e| VeniceError::DeserializationError(format!("Avro decode failed: {}", e)))
}

/// A reader that remembers whether the decoder ever read past the end.
///
/// apache-avro 0.17 treats a short read at the end of a datum as an absent
/// optional rather than an error, so a record whose trailing
/// `["null", "string"]` selector is missing decodes to a *valid*
/// `Union(0, Null)` -- byte-for-byte the same value an explicit null produces.
/// Neither a length check nor `validate()` can tell them apart, because at the
/// value level they are identical. The only place the difference exists is the
/// read itself, so it has to be recorded there.
struct EofTrackingReader<'a> {
    inner: Cursor<&'a [u8]>,
    hit_eof: bool,
}

impl<'a> EofTrackingReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            inner: Cursor::new(bytes),
            hit_eof: false,
        }
    }
}

impl std::io::Read for EofTrackingReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n < buf.len() {
            self.hit_eof = true;
        }
        Ok(n)
    }
}

/// Decode exactly one datum, rejecting anything the decoder would wave through.
///
/// Takes an already-parsed [`Schema`], unlike [`deserialize_avro_response`]
/// which re-parses a schema string per call — a 200-key batch turns that into
/// hundreds of JSON parses per request.
///
/// Three failure modes, all reproduced against apache-avro 0.17 rather than
/// assumed, each of which otherwise turns a damaged Venice value into a
/// successful read:
///
/// | payload | schema | decoder yields |
/// | --- | --- | --- |
/// | `[]` | `boolean` | `Ok(Null)` |
/// | `[0x02, 0x04]` | `int` | `1`, one byte unread |
/// | record missing its final union selector | record | a valid `Union(0, Null)` |
///
/// For a client whose job is to measure correctness, silently accepting these
/// is the worst direction to be wrong in.
///
/// # Errors
/// [`VeniceError::DeserializationError`] if the datum fails to decode, is
/// truncated mid-value, or leaves trailing bytes unread.
pub fn decode_avro_checked(writer_schema: &Schema, bytes: &[u8]) -> VeniceResult<AvroValue> {
    let mut reader = EofTrackingReader::new(bytes);
    let value = from_avro_datum(writer_schema, &mut reader, None)
        .map_err(|e| VeniceError::DeserializationError(format!("Avro decode failed: {e:#}")))?;

    // The decoder ran out of input mid-datum. A healthy value never does this,
    // so it means the payload was truncated even though what came back parses.
    if reader.hit_eof {
        return Err(VeniceError::DeserializationError(
            "Avro decode hit end of input mid-value; the payload is truncated".to_string(),
        ));
    }
    // Trailing bytes mean the value did not match the schema it was read with.
    let consumed = reader.inner.position() as usize;
    if consumed != bytes.len() {
        return Err(VeniceError::DeserializationError(format!(
            "Avro decode consumed {consumed} of {} bytes; the value does not match its schema",
            bytes.len(),
        )));
    }
    // No `value.validate()` here. It was tried and removed: every payload it
    // rejected was already caught by one of the two checks above, so it was
    // dead code that looked like a safety net. If a case is ever found that
    // only it catches, add it back together with that case as a test.
    Ok(value)
}

/// Parse `schema_json` with every logical type removed, so a value decodes into the type it is
/// stored as: a `uuid` string into a string and a `uuid` fixed into a fixed, a `timestamp-millis`
/// into a long, a `date` into an int, a `decimal` into bytes or a fixed. Defaults are kept as
/// written.
///
/// Removing them also keeps apache-avro from reading a 16-byte string with a `uuid` logical type
/// as the 16 raw bytes of a UUID, which turns it into a different string, and from reading a
/// `uuid` fixed with a length prefix the fixed encoding does not have.
///
/// **Java**: the fast client decodes values with fast-avro's `FastGenericDatumReader`, which
/// `FastAvroGenericDeserializer` builds without a `GenericData`, so fast-avro applies no
/// conversion, and Avro 1.10's `GenericData` registers none either.
///
/// # Errors
/// Why the schema does not parse: `schema_json` is not JSON, or is not an Avro schema once its
/// logical types are removed.
pub(crate) fn parse_without_logical_types(schema_json: &str) -> Result<Schema, String> {
    let mut json: serde_json::Value =
        serde_json::from_str(schema_json).map_err(|e| format!("the schema is not JSON: {e}"))?;
    remove_logical_types(&mut json);
    Schema::parse(&json).map_err(|e| e.to_string())
}

/// Remove every `logicalType` attribute from a schema's JSON, leaving default values alone: a
/// default is a value, not a schema.
fn remove_logical_types(json: &mut serde_json::Value) {
    match json {
        serde_json::Value::Object(object) => {
            object.remove("logicalType");
            for (key, value) in object.iter_mut() {
                if key != "default" {
                    remove_logical_types(value);
                }
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(remove_logical_types),
        _ => {}
    }
}

/// `schema` with every logical type replaced by the type it is stored as, as
/// [`parse_without_logical_types`] does to a schema's JSON. Borrowed when `schema` has none.
///
/// A `duration` becomes a 12-byte fixed with a name of its own, since apache-avro keeps no name
/// for it. A `uuid` becomes a string, since apache-avro parses a `uuid` on a 16-byte fixed as a
/// `uuid` string too.
///
/// # Errors
/// [`VeniceError::SchemaError`] if a union then has two branches of one type, such as `long` and
/// `timestamp-millis`, a union Java's parser rejects outright.
pub(crate) fn without_logical_types(schema: &Schema) -> VeniceResult<Cow<'_, Schema>> {
    if !has_logical_type(schema) {
        return Ok(Cow::Borrowed(schema));
    }
    let mut durations = 0;
    replace_logical_types(schema, &mut durations).map(Cow::Owned)
}

fn has_logical_type(schema: &Schema) -> bool {
    match schema {
        Schema::Decimal(_)
        | Schema::BigDecimal
        | Schema::Uuid
        | Schema::Date
        | Schema::TimeMillis
        | Schema::TimeMicros
        | Schema::TimestampMillis
        | Schema::TimestampMicros
        | Schema::TimestampNanos
        | Schema::LocalTimestampMillis
        | Schema::LocalTimestampMicros
        | Schema::LocalTimestampNanos
        | Schema::Duration => true,
        Schema::Array(array) => has_logical_type(&array.items),
        Schema::Map(map) => has_logical_type(&map.types),
        Schema::Union(union) => union.variants().iter().any(has_logical_type),
        Schema::Record(record) => record
            .fields
            .iter()
            .any(|field| has_logical_type(&field.schema)),
        Schema::Null
        | Schema::Boolean
        | Schema::Int
        | Schema::Long
        | Schema::Float
        | Schema::Double
        | Schema::Bytes
        | Schema::String
        | Schema::Enum(_)
        | Schema::Fixed(_)
        | Schema::Ref { .. } => false,
    }
}

fn replace_logical_types(schema: &Schema, durations: &mut usize) -> VeniceResult<Schema> {
    Ok(match schema {
        Schema::Decimal(decimal) => replace_logical_types(&decimal.inner, durations)?,
        Schema::BigDecimal => Schema::Bytes,
        Schema::Uuid => Schema::String,
        Schema::Date | Schema::TimeMillis => Schema::Int,
        Schema::TimeMicros
        | Schema::TimestampMillis
        | Schema::TimestampMicros
        | Schema::TimestampNanos
        | Schema::LocalTimestampMillis
        | Schema::LocalTimestampMicros
        | Schema::LocalTimestampNanos => Schema::Long,
        Schema::Duration => {
            *durations += 1;
            let name = Name::new(&format!("venice_client_duration_{durations}"))
                .map_err(|e| VeniceError::SchemaError(e.to_string()))?;
            Schema::Fixed(FixedSchema {
                name,
                aliases: None,
                doc: None,
                size: 12,
                default: None,
                attributes: BTreeMap::new(),
            })
        }
        Schema::Array(array) => Schema::Array(ArraySchema {
            items: Box::new(replace_logical_types(&array.items, durations)?),
            attributes: array.attributes.clone(),
        }),
        Schema::Map(map) => Schema::Map(MapSchema {
            types: Box::new(replace_logical_types(&map.types, durations)?),
            attributes: map.attributes.clone(),
        }),
        Schema::Union(union) => {
            let branches = union
                .variants()
                .iter()
                .map(|branch| replace_logical_types(branch, durations))
                .collect::<VeniceResult<Vec<_>>>()?;
            Schema::Union(UnionSchema::new(branches).map_err(|e| {
                VeniceError::SchemaError(format!(
                    "the union does not hold without its logical types: {e}"
                ))
            })?)
        }
        Schema::Record(record) => Schema::Record(RecordSchema {
            name: record.name.clone(),
            aliases: record.aliases.clone(),
            doc: record.doc.clone(),
            fields: record
                .fields
                .iter()
                .map(|field| {
                    Ok(RecordField {
                        name: field.name.clone(),
                        doc: field.doc.clone(),
                        aliases: field.aliases.clone(),
                        default: field.default.clone(),
                        schema: replace_logical_types(&field.schema, durations)?,
                        order: field.order.clone(),
                        position: field.position,
                        custom_attributes: field.custom_attributes.clone(),
                    })
                })
                .collect::<VeniceResult<_>>()?,
            lookup: record.lookup.clone(),
            attributes: record.attributes.clone(),
        }),
        other => other.clone(),
    })
}

const METADATA_RESPONSE_V2: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/resources/schema/MetadataResponseRecordV2.avsc"
));
const METADATA_RESPONSE_V3: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/resources/schema/MetadataResponseRecordV3.avsc"
));
const METADATA_RESPONSE_V4: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/resources/schema/MetadataResponseRecordV4.avsc"
));
const METADATA_RESPONSE_V5: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/resources/schema/MetadataResponseRecordV5.avsc"
));
const METADATA_RESPONSE_V6: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/resources/schema/MetadataResponseRecordV6.avsc"
));

/// The `MetadataResponseRecord` schema with this id, if the client embeds it.
///
/// Avro is untagged: the writer's schema decides the byte layout, so a response must be read with
/// the schema it was written with. Reading a v4 record with the v2 schema misaligns every field
/// after the first one v4 added, which surfaces as a union index out of bounds rather than as a
/// version error. The server reports the version it wrote. The client embeds versions 2 to 6,
/// copied from `venice-common`'s `avro/MetadataResponseRecord/v{2..6}/MetadataResponseRecord.avsc`;
/// for any other version this returns `None`, and the schema has to come from the routers, which
/// is where the Java client gets every version.
pub fn embedded_metadata_response_schema(schema_id: i32) -> VeniceResult<Option<Schema>> {
    let text = match schema_id {
        2 => METADATA_RESPONSE_V2,
        3 => METADATA_RESPONSE_V3,
        4 => METADATA_RESPONSE_V4,
        5 => METADATA_RESPONSE_V5,
        6 => METADATA_RESPONSE_V6,
        _ => return Ok(None),
    };
    parse_metadata_response_schema(text).map(Some)
}

/// The newest `MetadataResponseRecord` schema the client embeds (v6). A response written with a
/// version the client does not embed is read into this one.
pub fn newest_embedded_metadata_response_schema() -> VeniceResult<Schema> {
    parse_metadata_response_schema(METADATA_RESPONSE_V6)
}

/// The v2 schema, kept for callers that have no schema id to hand.
/// Prefer [`embedded_metadata_response_schema`], which reads what the
/// server actually wrote.
pub fn load_metadata_response_schema() -> VeniceResult<Schema> {
    parse_metadata_response_schema(METADATA_RESPONSE_V2)
}

fn parse_metadata_response_schema(text: &str) -> VeniceResult<Schema> {
    Schema::parse_str(text)
        .map_err(|e| VeniceError::SchemaError(format!("Failed to parse schema: {}", e)))
}

/// Deserialize a `MetadataResponseRecord` from Avro-encoded bytes.
///
/// `writer` is the schema the server wrote the record with, and the bytes must match it exactly,
/// as [`decode_avro_checked`] checks. With a `reader`, the record is then resolved to that schema
/// by Avro's rules: fields only the writer has are dropped, and fields only the reader has take
/// their defaults. That is how a version the client does not embed is read into the newest one it
/// does, as the Java client reads every version into the one it was built with.
///
/// # Errors
/// Returns an error if the bytes do not match `writer`, if the record cannot be resolved to
/// `reader`, or if it does not convert to [`MetadataResponseRecord`].
pub fn deserialize_metadata_response(
    data: &[u8],
    writer: &Schema,
    reader: Option<&Schema>,
) -> VeniceResult<MetadataResponseRecord> {
    let mut avro_value = decode_avro_checked(writer, data)?;
    if let Some(reader) = reader {
        avro_value = avro_value.resolve(reader).map_err(|e| {
            VeniceError::DeserializationError(format!("Avro schema resolution failed: {e}"))
        })?;
    }

    // Convert Avro Value to serde_json::Value for easier struct conversion
    let json_value = avro_value_to_json(&avro_value)?;

    // Deserialize from JSON Value to our struct
    let metadata: MetadataResponseRecord = serde_json::from_value(json_value)
        .map_err(|e| VeniceError::DeserializationError(format!("JSON decode failed: {}", e)))?;

    Ok(metadata)
}

/// Convert Avro Value to serde_json::Value
fn avro_value_to_json(avro: &AvroValue) -> VeniceResult<serde_json::Value> {
    match avro {
        AvroValue::Null => Ok(serde_json::Value::Null),
        AvroValue::Boolean(b) => Ok(serde_json::Value::Bool(*b)),
        AvroValue::Int(i) => Ok(serde_json::Value::Number((*i).into())),
        AvroValue::Long(l) => Ok(serde_json::Value::Number((*l).into())),
        AvroValue::Float(f) => serde_json::Number::from_f64(*f as f64)
            .map(serde_json::Value::Number)
            .ok_or_else(|| VeniceError::DeserializationError("Invalid float".to_string())),
        AvroValue::Double(d) => serde_json::Number::from_f64(*d)
            .map(serde_json::Value::Number)
            .ok_or_else(|| VeniceError::DeserializationError("Invalid double".to_string())),
        AvroValue::String(s) => Ok(serde_json::Value::String(s.clone())),
        AvroValue::Bytes(b) | AvroValue::Fixed(_, b) => {
            // Convert bytes to hex string for JSON representation
            let hex_string = b
                .iter()
                .map(|byte| format!("{:02x}", byte))
                .collect::<String>();
            Ok(serde_json::Value::String(hex_string))
        }
        AvroValue::Array(arr) => {
            let json_arr: Result<Vec<_>, _> = arr.iter().map(avro_value_to_json).collect();
            Ok(serde_json::Value::Array(json_arr?))
        }
        AvroValue::Map(map) => {
            let json_map: Result<serde_json::Map<String, serde_json::Value>, _> = map
                .iter()
                .map(|(k, v)| avro_value_to_json(v).map(|json_v| (k.clone(), json_v)))
                .collect();
            Ok(serde_json::Value::Object(json_map?))
        }
        AvroValue::Record(fields) => {
            let mut json_map = serde_json::Map::new();
            for (name, value) in fields {
                json_map.insert(name.clone(), avro_value_to_json(value)?);
            }
            Ok(serde_json::Value::Object(json_map))
        }
        AvroValue::Union(_idx, boxed_value) => avro_value_to_json(boxed_value),
        AvroValue::Enum(_idx, symbol) => Ok(serde_json::Value::String(symbol.clone())),
        _ => Err(VeniceError::DeserializationError(
            "Unsupported Avro type".to_string(),
        )),
    }
}

// ---------------------------------------------------------------------------
// Multi-Get protocol: request serialization and response deserialization
// ---------------------------------------------------------------------------

/// A single record parsed from a Venice multi-get response body.
///
/// **Java equivalent**: `MultiGetResponseRecordV1` schema
/// (`MultiGetResponseRecordV1.avsc`)
#[derive(Debug)]
pub struct MultiGetResponseRecord {
    /// Index of the key within the route-local request key list
    pub key_index: i32,
    /// Avro-serialized value bytes (potentially compressed)
    pub value: Vec<u8>,
    /// Schema ID used to encode this record's value
    pub schema_id: i32,
}

/// Parse the `MultiGetRouterRequestKeyV1` Avro schema from the embedded `.avsc` file.
/// (TODO: Add dependency to venice avro schema resources artifact instead of storing in source code)
///
/// The caller should invoke this once (e.g. during client construction) and
/// store the result, mirroring Java's `private static final` field:
/// ```java
/// private static final RecordSerializer<MultiGetRouterRequestKeyV1> MULTI_GET_REQUEST_SERIALIZER =
///     FastSerializerDeserializerFactory.getAvroGenericSerializer(MultiGetRouterRequestKeyV1.SCHEMA$);
/// ```
///
/// **Java equivalent**: `MultiGetRouterRequestKeyV1.SCHEMA$`
pub fn load_multi_get_request_schema() -> VeniceResult<Schema> {
    Schema::parse_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/resources/schema/MultiGetRouterRequestKeyV1.avsc"
    )))
    .map_err(|e| {
        VeniceError::SchemaError(format!(
            "Failed to parse MultiGetRouterRequestKeyV1 schema: {}",
            e
        ))
    })
}

/// Parse the `MultiGetResponseRecordV1` Avro schema from the embedded `.avsc` file.
///
/// The caller should invoke this once (e.g. during client construction) and
/// store the result, mirroring Java's static deserializer field:
/// ```java
/// private static final RecordDeserializer<MultiGetResponseRecordV1> =
///     FastSerializerDeserializerFactory.getFastAvroSpecificDeserializer(MultiGetResponseRecordV1.SCHEMA$, ...);
/// ```
///
/// **Java equivalent**: `MultiGetResponseRecordV1.SCHEMA$`
pub fn load_multi_get_response_schema() -> VeniceResult<Schema> {
    Schema::parse_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/resources/schema/MultiGetResponseRecordV1.avsc"
    )))
    .map_err(|e| {
        VeniceError::SchemaError(format!(
            "Failed to parse MultiGetResponseRecordV1 schema: {}",
            e
        ))
    })
}

/// Deserialize a multi-get response body into a list of `MultiGetResponseRecord`s.
/// (TODO: Add dependency to venice avro schema resources artifact instead of storing in source code)
///
/// Reads concatenated `MultiGetResponseRecordV1` Avro binary datums from `data`
/// until the buffer is exhausted — matching Venice's wire format.
///
/// **Java equivalent**: `deserializer.deserializeObjects(new ByteBufferOptimizedBinaryDecoder(body))`
/// (`DispatchingAvroGenericStoreClient.java` lines 694-698)
pub fn deserialize_multi_get_response(
    schema: &Schema,
    data: &[u8],
) -> VeniceResult<Vec<MultiGetResponseRecord>> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    if avro_binary::has_layout(schema, avro_binary::MULTI_GET_RESPONSE_RECORD)
        && let Some(records) = read_multi_get_response_records(data)
    {
        return Ok(records);
    }
    deserialize_multi_get_response_generic(schema, data)
}

/// Read `MultiGetResponseRecordV1` records directly, without building an Avro
/// value per record. `None` if apache-avro would reject the body, which then
/// decodes it again to report why.
fn read_multi_get_response_records(data: &[u8]) -> Option<Vec<MultiGetResponseRecord>> {
    let max_value_len = avro_binary::max_bytes_len();
    let mut reader = avro_binary::Reader::new(data);
    let mut records = Vec::new();
    while !reader.is_at_end() {
        let key_index = reader.read_int()?;
        let value = reader.read_bytes(max_value_len)?.to_vec();
        let schema_id = reader.read_int()?;
        records.push(MultiGetResponseRecord {
            key_index,
            value,
            schema_id,
        });
    }
    Some(records)
}

/// [`deserialize_multi_get_response`] through apache-avro's generic decoder,
/// for a schema without the protocol's layout or a body the direct reader
/// rejects.
fn deserialize_multi_get_response_generic(
    schema: &Schema,
    data: &[u8],
) -> VeniceResult<Vec<MultiGetResponseRecord>> {
    let mut cursor = Cursor::new(data);
    let mut records = Vec::new();

    while (cursor.position() as usize) < data.len() {
        let start_offset = cursor.position();
        let value = from_avro_datum(schema, &mut cursor, None).map_err(|e| {
            VeniceError::DeserializationError(format!(
                "Failed to decode MultiGetResponseRecordV1 at offset {}: {}",
                start_offset, e
            ))
        })?;
        match value {
            AvroValue::Record(fields) => {
                let find_field = |name: &str| {
                    fields
                        .iter()
                        .find(|(n, _)| n == name)
                        .map(|(_, v)| v)
                        .ok_or_else(|| {
                            VeniceError::DeserializationError(format!(
                                "Missing field '{}' in MultiGetResponseRecordV1",
                                name
                            ))
                        })
                };
                let key_index = match find_field("keyIndex")? {
                    AvroValue::Int(i) => *i,
                    other => {
                        return Err(VeniceError::DeserializationError(format!(
                            "Expected Int for keyIndex, got {:?}",
                            other
                        )));
                    }
                };
                let value_bytes = match find_field("value")? {
                    AvroValue::Bytes(b) => b.clone(),
                    other => {
                        return Err(VeniceError::DeserializationError(format!(
                            "Expected Bytes for value, got {:?}",
                            other
                        )));
                    }
                };
                let schema_id = match find_field("schemaId")? {
                    AvroValue::Int(i) => *i,
                    other => {
                        return Err(VeniceError::DeserializationError(format!(
                            "Expected Int for schemaId, got {:?}",
                            other
                        )));
                    }
                };
                records.push(MultiGetResponseRecord {
                    key_index,
                    value: value_bytes,
                    schema_id,
                });
            }
            other => {
                return Err(VeniceError::DeserializationError(format!(
                    "Expected Record, got {:?}",
                    other
                )));
            }
        }
    }
    Ok(records)
}

// ---------------------------------------------------------------------------
// Compute protocol: request serialization and response deserialization
// ---------------------------------------------------------------------------

/// A single record parsed from a Venice compute response body.
///
/// **Java equivalent**: `ComputeResponseRecordV1` schema
/// (`ComputeResponseRecordV1.avsc`)
#[derive(Debug)]
pub struct ComputeResponseRecord {
    /// Index of the key within the route-local request key list
    pub key_index: i32,
    /// Avro-serialized value bytes (potentially compressed)
    pub value: Vec<u8>,
}

// ---------------------------------------------------------------------------
// Streaming protocol constants and footer handling
// ---------------------------------------------------------------------------

/// Special keyIndex value used by Venice to signal a streaming footer record.
/// When the server encounters an error after starting to stream results, it
/// sends a final record with this keyIndex whose value bytes are a serialized
/// `StreamingFooterRecordV1` containing the HTTP status code and error detail.
///
/// **Java**: `StreamingConstants.KEY_ID_FOR_STREAMING_FOOTER = -1000000`
pub const KEY_ID_FOR_STREAMING_FOOTER: i32 = -1_000_000;

// `ComputeRequestV3`, `ComputeRouterRequestKeyV1`, `ComputeResponseRecordV1`, and
// `StreamingFooterRecordV1` are embedded `.avsc` copies of the Venice protocol
// schemas (`internal/venice-client-common/src/main/resources/avro/` in the
// Venice repository). Callers pass the parsed schema to the helpers below.

/// Parse an embedded protocol schema.
fn parse_protocol_schema(name: &str, schema_json: &str) -> VeniceResult<Schema> {
    Schema::parse_str(schema_json)
        .map_err(|e| VeniceError::SchemaError(format!("Failed to parse {} schema: {}", name, e)))
}

/// Parse the `ComputeRouterRequestKeyV1` Avro schema from the embedded `.avsc` file.
///
/// **Java equivalent**: `ComputeRouterRequestKeyV1.SCHEMA$`
pub fn load_compute_router_request_key_schema() -> VeniceResult<Schema> {
    parse_protocol_schema(
        "ComputeRouterRequestKeyV1",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/resources/schema/ComputeRouterRequestKeyV1.avsc"
        )),
    )
}

/// Parse the `ComputeResponseRecordV1` Avro schema from the embedded `.avsc` file.
///
/// **Java equivalent**: `ComputeResponseRecordV1.SCHEMA$`
pub fn load_compute_response_schema() -> VeniceResult<Schema> {
    parse_protocol_schema(
        "ComputeResponseRecordV1",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/resources/schema/ComputeResponseRecordV1.avsc"
        )),
    )
}

/// Parse the `StreamingFooterRecordV1` Avro schema from the embedded `.avsc` file.
///
/// **Java equivalent**: `StreamingFooterRecordV1.SCHEMA$`
pub fn load_streaming_footer_schema() -> VeniceResult<Schema> {
    parse_protocol_schema(
        "StreamingFooterRecordV1",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/resources/schema/StreamingFooterRecordV1.avsc"
        )),
    )
}

/// Parse the `ComputeRequestV3` Avro schema from the embedded `.avsc` file: the operations and
/// result schema a compute request carries ahead of its keys. Version 3 is the one on the wire.
///
/// **Java equivalent**: `ComputeRequestV3.SCHEMA$`, with
/// `ComputeRequestWrapper.LATEST_SCHEMA_VERSION_FOR_COMPUTE_REQUEST = 3`
fn load_compute_request_schema() -> VeniceResult<Schema> {
    parse_protocol_schema(
        "ComputeRequestV3",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/resources/schema/ComputeRequestV3.avsc"
        )),
    )
}

/// The parsed compute protocol schemas, shared by every compute request.
///
/// **Java equivalent**: the static `COMPUTE_REQUEST_SERIALIZER` and the
/// compute response / streaming footer deserializers in
/// `DispatchingAvroGenericStoreClient`.
#[derive(Debug)]
pub(crate) struct ComputeProtocolSchemas {
    /// `ComputeRequestV3`, the operations and result schema at the start of the request body.
    pub(crate) request: Schema,
    /// `ComputeRouterRequestKeyV1`, one datum per key in the request body.
    pub(crate) router_key: Schema,
    /// `ComputeResponseRecordV1`, one datum per key in the response body.
    pub(crate) response_record: Schema,
    /// `StreamingFooterRecordV1`, carried by the footer record of a streaming response.
    pub(crate) streaming_footer: Schema,
}

/// Parse the compute protocol schemas once per process.
pub(crate) fn compute_protocol_schemas() -> VeniceResult<std::sync::Arc<ComputeProtocolSchemas>> {
    static SCHEMAS: std::sync::OnceLock<std::sync::Arc<ComputeProtocolSchemas>> =
        std::sync::OnceLock::new();
    if let Some(schemas) = SCHEMAS.get() {
        return Ok(std::sync::Arc::clone(schemas));
    }
    let parsed = std::sync::Arc::new(ComputeProtocolSchemas {
        request: load_compute_request_schema()?,
        router_key: load_compute_router_request_key_schema()?,
        response_record: load_compute_response_schema()?,
        streaming_footer: load_streaming_footer_schema()?,
    });
    Ok(std::sync::Arc::clone(SCHEMAS.get_or_init(|| parsed)))
}

/// Deserialize a `StreamingFooterRecordV1` from Avro bytes, returning the
/// HTTP status code and the error detail string.
///
/// **Java equivalent**: `AbstractRecordStreamDecoder.getStreamingFooterRecord()`
/// → `new VeniceClientHttpException(detail, status)` in `onCompletion()`
pub fn deserialize_streaming_footer(schema: &Schema, data: &[u8]) -> VeniceResult<(i32, String)> {
    let mut cursor = Cursor::new(data);
    let value = from_avro_datum(schema, &mut cursor, None).map_err(|e| {
        VeniceError::DeserializationError(format!(
            "Failed to decode StreamingFooterRecordV1: {}",
            e
        ))
    })?;
    match value {
        AvroValue::Record(fields) => {
            let find_field = |name: &str| {
                fields
                    .iter()
                    .find(|(n, _)| n == name)
                    .map(|(_, v)| v)
                    .ok_or_else(|| {
                        VeniceError::DeserializationError(format!(
                            "Missing field '{}' in StreamingFooterRecordV1",
                            name
                        ))
                    })
            };
            let status = match find_field("status")? {
                AvroValue::Int(i) => *i,
                other => {
                    return Err(VeniceError::DeserializationError(format!(
                        "Expected Int for status, got {:?}",
                        other
                    )));
                }
            };
            // Java: new String(ByteUtils.extractByteArray(footer.detail))
            // NOTE: detail is unbounded — Venice server applies no size limit.
            // Matching Java behavior which also forwards the full bytes.
            // TODO: Should we cap detail size here? A pathological server could
            // send arbitrarily large error payloads. Java doesn't limit it either.
            let detail = match find_field("detail")? {
                AvroValue::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                other => {
                    return Err(VeniceError::DeserializationError(format!(
                        "Expected Bytes for detail, got {:?}",
                        other
                    )));
                }
            };
            Ok((status, detail))
        }
        other => Err(VeniceError::DeserializationError(format!(
            "Expected Record for StreamingFooterRecordV1, got {:?}",
            other
        ))),
    }
}

/// Deserialize a compute response body into a list of `ComputeResponseRecord`s.
///
/// Reads concatenated `ComputeResponseRecordV1` Avro binary datums from `data`
/// until the buffer is exhausted — matching Venice's wire format.
///
/// **Java equivalent**: `deserializer.deserializeObjects(new ByteBufferOptimizedBinaryDecoder(body))`
pub fn deserialize_compute_response(
    schema: &Schema,
    data: &[u8],
) -> VeniceResult<Vec<ComputeResponseRecord>> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    if avro_binary::has_layout(schema, avro_binary::COMPUTE_RESPONSE_RECORD)
        && let Some(records) = read_compute_response_records(data)
    {
        return Ok(records);
    }
    deserialize_compute_response_generic(schema, data)
}

/// Read `ComputeResponseRecordV1` records directly, without building an Avro
/// value per record. `None` if apache-avro would reject the body, which then
/// decodes it again to report why.
fn read_compute_response_records(data: &[u8]) -> Option<Vec<ComputeResponseRecord>> {
    let max_value_len = avro_binary::max_bytes_len();
    let mut reader = avro_binary::Reader::new(data);
    let mut records = Vec::new();
    while !reader.is_at_end() {
        let key_index = reader.read_int()?;
        let value = reader.read_bytes(max_value_len)?.to_vec();
        records.push(ComputeResponseRecord { key_index, value });
    }
    Some(records)
}

/// [`deserialize_compute_response`] through apache-avro's generic decoder,
/// for a schema without the protocol's layout or a body the direct reader
/// rejects.
fn deserialize_compute_response_generic(
    schema: &Schema,
    data: &[u8],
) -> VeniceResult<Vec<ComputeResponseRecord>> {
    let mut cursor = Cursor::new(data);
    let mut records = Vec::new();

    while (cursor.position() as usize) < data.len() {
        let start_offset = cursor.position();
        let value = from_avro_datum(schema, &mut cursor, None).map_err(|e| {
            VeniceError::DeserializationError(format!(
                "Failed to decode ComputeResponseRecordV1 at offset {}: {}",
                start_offset, e
            ))
        })?;
        match value {
            AvroValue::Record(fields) => {
                let find_field = |name: &str| {
                    fields
                        .iter()
                        .find(|(n, _)| n == name)
                        .map(|(_, v)| v)
                        .ok_or_else(|| {
                            VeniceError::DeserializationError(format!(
                                "Missing field '{}' in ComputeResponseRecordV1",
                                name
                            ))
                        })
                };
                let key_index = match find_field("keyIndex")? {
                    AvroValue::Int(i) => *i,
                    other => {
                        return Err(VeniceError::DeserializationError(format!(
                            "Expected Int for keyIndex, got {:?}",
                            other
                        )));
                    }
                };
                let value_bytes = match find_field("value")? {
                    AvroValue::Bytes(b) => b.clone(),
                    other => {
                        return Err(VeniceError::DeserializationError(format!(
                            "Expected Bytes for value, got {:?}",
                            other
                        )));
                    }
                };
                records.push(ComputeResponseRecord {
                    key_index,
                    value: value_bytes,
                });
            }
            other => {
                return Err(VeniceError::DeserializationError(format!(
                    "Expected Record, got {:?}",
                    other
                )));
            }
        }
    }
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Logical types are removed from the schema and not from its default values, where a
    /// `logicalType` key is data.
    #[test]
    fn removing_logical_types_leaves_default_values_alone() {
        let schema = parse_without_logical_types(
            r#"{"type":"record","name":"r","fields":[
                {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"},"default":0},
                {"name":"tags","type":{"type":"map","values":"string"},
                 "default":{"logicalType":"kept"}}]}"#,
        )
        .expect("the schema parses");

        let Schema::Record(record) = schema else {
            panic!("expected a record, got {schema:?}");
        };
        assert_eq!(record.fields[0].schema, Schema::Long);
        assert_eq!(
            record.fields[1].default,
            Some(serde_json::json!({"logicalType": "kept"}))
        );
    }

    #[test]
    fn test_load_multi_get_request_schema() {
        let s = load_multi_get_request_schema();
        assert!(s.is_ok());
        assert!(matches!(s.unwrap(), Schema::Record { .. }));
    }

    #[test]
    fn test_serialize_key_string() {
        let schema = Schema::parse_str("\"string\"").unwrap();
        let key = "hello";
        let bytes = serialize_key(&schema, &key).unwrap();
        // Avro-encode "hello": length-prefixed (zigzag 5 = 0x0a), then UTF-8 bytes
        assert!(!bytes.is_empty());
        // Round-trip: deserialize and verify
        let mut cursor = std::io::Cursor::new(&bytes);
        let value = apache_avro::from_avro_datum(&schema, &mut cursor, None).unwrap();
        assert_eq!(
            value,
            apache_avro::types::Value::String("hello".to_string())
        );
    }

    #[test]
    fn test_serialize_key_int() {
        let schema = Schema::parse_str("\"int\"").unwrap();
        let key = 42i32;
        let bytes = serialize_key(&schema, &key).unwrap();
        assert!(!bytes.is_empty());
        let mut cursor = std::io::Cursor::new(&bytes);
        let value = apache_avro::from_avro_datum(&schema, &mut cursor, None).unwrap();
        assert_eq!(value, apache_avro::types::Value::Int(42));
    }

    #[test]
    fn test_serialize_key_long() {
        let schema = Schema::parse_str("\"long\"").unwrap();
        let key = 9876543210i64;
        let bytes = serialize_key(&schema, &key).unwrap();
        assert!(!bytes.is_empty());
        let mut cursor = std::io::Cursor::new(&bytes);
        let value = apache_avro::from_avro_datum(&schema, &mut cursor, None).unwrap();
        assert_eq!(value, apache_avro::types::Value::Long(9876543210));
    }

    /// A composite key serializes as an Avro record, resolved by field name.
    #[test]
    fn test_serialize_key_record() {
        use std::collections::BTreeMap;

        let schema = Schema::parse_str(
            r#"{"type":"record","name":"AdvertiserKey",
                "namespace":"com.example.venice",
                "fields":[{"name":"advertiserId","type":"long"}]}"#,
        )
        .unwrap();

        let mut key: BTreeMap<String, i64> = BTreeMap::new();
        key.insert("advertiserId".to_string(), 123456);

        let bytes = serialize_key(&schema, &key).unwrap();
        let expected = to_avro_datum(
            &schema,
            AvroValue::Record(vec![("advertiserId".to_string(), AvroValue::Long(123456))]),
        )
        .unwrap();
        assert_eq!(
            bytes, expected,
            "a composite key must encode identically to an explicit Value::Record"
        );
    }

    /// Field order in the caller's map must not matter.
    ///
    /// Avro records are **positional** on the wire, while a `BTreeMap` iterates
    /// alphabetically. If resolution were positional rather than by name, a
    /// schema whose declaration order differs from alphabetical order would
    /// silently write each value into the wrong slot -- a successful read of
    /// the wrong row. The schema here declares `version` before `memberId`,
    /// which is the reverse of alphabetical.
    #[test]
    fn test_serialize_key_record_resolves_by_name_not_position() {
        use std::collections::BTreeMap;

        let schema = Schema::parse_str(
            r#"{"type":"record","name":"K","namespace":"n","fields":[
                 {"name":"version","type":"int"},
                 {"name":"memberId","type":"long"}]}"#,
        )
        .unwrap();

        // Serialized alphabetically by BTreeMap: memberId, then version.
        let mut key: BTreeMap<String, i64> = BTreeMap::new();
        key.insert("memberId".to_string(), 999);
        key.insert("version".to_string(), 2);

        let bytes = serialize_key(&schema, &key).unwrap();
        // Declaration order: version, then memberId.
        let expected = to_avro_datum(
            &schema,
            AvroValue::Record(vec![
                ("version".to_string(), AvroValue::Int(2)),
                ("memberId".to_string(), AvroValue::Long(999)),
            ]),
        )
        .unwrap();
        assert_eq!(bytes, expected, "fields must resolve by name, not position");
    }

    /// A nullable field selects the matching union branch.
    ///
    /// A key field declared as `["null","long"]`: union branch selection is
    /// the one place Avro encoding is not fully determined by the schema, so
    /// it is pinned explicitly.
    #[test]
    fn test_serialize_key_record_with_union_field() {
        use std::collections::BTreeMap;

        let schema = Schema::parse_str(
            r#"{"type":"record","name":"K","namespace":"n","fields":[
                 {"name":"advertiserId","type":["null","long"]}]}"#,
        )
        .unwrap();

        let mut key: BTreeMap<String, i64> = BTreeMap::new();
        key.insert("advertiserId".to_string(), 123456);

        let bytes = serialize_key(&schema, &key).unwrap();
        let expected = to_avro_datum(
            &schema,
            AvroValue::Record(vec![(
                "advertiserId".to_string(),
                AvroValue::Union(1, Box::new(AvroValue::Long(123456))),
            )]),
        )
        .unwrap();
        assert_eq!(bytes, expected, "must select the non-null union branch");
    }

    /// A `None` field selects the union's null branch.
    ///
    /// Found by a live read: four records were written to a real store with a
    /// `["null","string"]` key field, and only the two non-null ones could be
    /// read back until `PyKeyScalar` gained a null variant.
    #[test]
    fn test_serialize_key_record_with_null_union_field() {
        use std::collections::BTreeMap;

        let schema = Schema::parse_str(
            r#"{"type":"record","name":"K","namespace":"n","fields":[
                 {"name":"modelId","type":["null","string"]}]}"#,
        )
        .unwrap();

        let mut key: BTreeMap<String, Option<String>> = BTreeMap::new();
        key.insert("modelId".to_string(), None);

        let bytes = serialize_key(&schema, &key).unwrap();
        let expected = to_avro_datum(
            &schema,
            AvroValue::Record(vec![(
                "modelId".to_string(),
                AvroValue::Union(0, Box::new(AvroValue::Null)),
            )]),
        )
        .unwrap();
        assert_eq!(bytes, expected, "must select the null union branch");
    }

    /// An out-of-range value on an `"int"` field is rejected, not truncated.
    ///
    /// `Value::resolve` recurses into record fields and promotes numerics
    /// there too, so restricting the call to the top-level map is not enough on
    /// its own: `{"version": 9_000_000_000}` against `{version: int}` would
    /// otherwise serialize byte-identically to `Int(410065408)` — a successful
    /// read of a different row. Key records shaped like
    /// `{ memberId: long, version: int }` exist in practice, and a caller
    /// whose integer type does not match the field (for example a binding
    /// that tries `i32` before `i64`) can hand an out-of-range value to
    /// serialization as a `Long`.
    #[test]
    fn test_serialize_key_record_rejects_out_of_range_int_field() {
        use std::collections::BTreeMap;

        let schema = Schema::parse_str(
            r#"{"type":"record","name":"K","namespace":"n","fields":[
                 {"name":"memberId","type":"long"},{"name":"version","type":"int"}]}"#,
        )
        .unwrap();

        let mut key: BTreeMap<String, i64> = BTreeMap::new();
        key.insert("memberId".to_string(), 42);
        key.insert("version".to_string(), 9_000_000_000);

        let err = serialize_key(&schema, &key).unwrap_err().to_string();
        assert!(
            err.contains("version") && err.contains("truncate"),
            "error should name the field and the hazard, got: {err}"
        );

        // The control: a value that fits is unaffected.
        key.insert("version".to_string(), 7);
        assert!(serialize_key(&schema, &key).is_ok());
    }

    /// The same check applies through a nullable union, and widening is allowed.
    #[test]
    fn test_serialize_key_record_int_range_check_handles_unions_and_widening() {
        use std::collections::BTreeMap;

        // ["null","int"] must be checked through the union.
        let nullable = Schema::parse_str(
            r#"{"type":"record","name":"K","namespace":"n","fields":[
                 {"name":"version","type":["null","int"]}]}"#,
        )
        .unwrap();
        let mut key: BTreeMap<String, i64> = BTreeMap::new();
        key.insert("version".to_string(), 9_000_000_000);
        assert!(serialize_key(&nullable, &key).is_err());

        // Widening an i32-sized value into a "long" field is lossless.
        let widening = Schema::parse_str(
            r#"{"type":"record","name":"K","namespace":"n","fields":[
                 {"name":"memberId","type":"long"}]}"#,
        )
        .unwrap();
        let mut ok: BTreeMap<String, i32> = BTreeMap::new();
        ok.insert("memberId".to_string(), 7);
        assert!(serialize_key(&widening, &ok).is_ok());

        let int_or_long = Schema::parse_str(
            r#"{"type":"record","name":"K","fields":[
                 {"name":"version","type":["int","long"]}]}"#,
        )
        .unwrap();
        let bytes = serialize_key(&int_or_long, &key).unwrap();
        assert_eq!(
            from_avro_datum(&int_or_long, &mut Cursor::new(bytes), None).unwrap(),
            AvroValue::Record(vec![(
                "version".to_string(),
                AvroValue::Union(1, Box::new(AvroValue::Long(key["version"]))),
            )]),
        );
    }

    #[test]
    fn test_serialize_key_record_rejects_out_of_range_nested_ints() {
        #[derive(Serialize)]
        struct Part {
            version: i64,
        }

        let schema = Schema::parse_str(
            r#"{"type":"record","name":"Key","fields":[
                 {"name":"part","type":["null",{"type":"record","name":"Part","fields":[
                   {"name":"version","type":"int"}]}]}]}"#,
        )
        .unwrap();
        let map_key = |version| BTreeMap::from([("part", BTreeMap::from([("version", version)]))]);
        let struct_key = |version| BTreeMap::from([("part", Some(Part { version }))]);

        let fits = i64::from(i32::MAX);
        assert_eq!(
            serialize_key(&schema, &map_key(fits)).unwrap(),
            serialize_key(&schema, &struct_key(fits)).unwrap(),
        );
        for result in [
            serialize_key(&schema, &map_key(fits + 1)),
            serialize_key(&schema, &struct_key(i64::from(i32::MIN) - 1)),
        ] {
            assert!(matches!(
                result,
                Err(VeniceError::SerializationError(message)) if message.contains("version")
                    && message.contains("does not fit")
            ));
        }
    }

    #[test]
    fn test_serialize_key_record_rejects_out_of_range_ints_in_referenced_records() {
        let schema = Schema::parse_str(
            r#"{"type":"record","name":"Key","namespace":"test.keys","fields":[
                 {"name":"part","type":{"type":"record","name":"Part","fields":[
                   {"name":"version","type":"int"}]}},
                 {"name":"related","type":{"type":"map","values":{"type":"array","items":"Part"}}}
               ]}"#,
        )
        .unwrap();
        let key = |version| {
            serde_json::json!({
                "part": {"version": 1},
                "related": {"test": [{"version": version}]}
            })
        };

        assert!(serialize_key(&schema, &key(7)).is_ok());
        assert!(matches!(
            serialize_key(&schema, &key(i64::from(i32::MAX) + 1)),
            Err(VeniceError::SerializationError(message)) if message.contains("version")
                && message.contains("does not fit")
        ));
    }

    #[test]
    fn test_serialize_key_matches_java_nested_map_bytes() {
        let schema = Schema::parse_str(
            r#"{"type":"record","name":"Key","fields":[
                 {"name":"parts","type":{"type":"array","items":{
                   "type":"record","name":"Part","fields":[
                     {"name":"tags","type":["null",{"type":"map","values":"long"}]}]}}}]}"#,
        )
        .unwrap();
        let key = serde_json::json!({
            "parts": [{"tags": {"\u{e000}": 11, "z": 3, "\u{10000}": 7, "a": 1}}],
        });
        // Generated with Venice's DeterministicMapOrderGenericDatumWriter using String keys.
        // U+10000 comes before U+E000 in Java String order, although their UTF-8 bytes sort
        // in the opposite order.
        let java = [
            0x02, 0x02, 0x08, 0x02, 0x61, 0x02, 0x02, 0x7a, 0x06, 0x08, 0xf0, 0x90, 0x80, 0x80,
            0x0e, 0x06, 0xee, 0x80, 0x80, 0x16, 0x00, 0x00,
        ];
        for _ in 0..16 {
            assert_eq!(serialize_key(&schema, &key).unwrap(), java);
        }
    }

    #[test]
    fn test_ordering_a_key_map_preserves_other_field_bytes() {
        #[derive(Serialize)]
        struct Key<'a> {
            id: &'a str,
            labels: BTreeMap<&'a str, i64>,
        }

        let schema = Schema::parse_str(
            r#"{"type":"record","name":"Key","fields":[
                 {"name":"id","type":{"type":"string","logicalType":"uuid"}},
                 {"name":"labels","type":{"type":"map","values":"long"}}]}"#,
        )
        .unwrap();
        let key = Key {
            id: "01234567-89AB-CDEF-0123-456789ABCDEF",
            labels: BTreeMap::from([("z", 2), ("a", 1)]),
        };
        let mut expected = to_avro_datum(&Schema::String, key.id.to_string()).unwrap();
        expected.extend([0x04, 0x02, b'a', 0x02, 0x02, b'z', 0x04, 0x00]);
        assert_eq!(serialize_key(&schema, &key).unwrap(), expected);
    }

    /// A field the schema does not declare is rejected rather than dropped.
    #[test]
    fn test_serialize_key_record_rejects_unknown_field() {
        use std::collections::BTreeMap;

        let schema = Schema::parse_str(
            r#"{"type":"record","name":"K","namespace":"n","fields":[
                 {"name":"memberId","type":"long"}]}"#,
        )
        .unwrap();

        let mut key: BTreeMap<String, i64> = BTreeMap::new();
        key.insert("wrongName".to_string(), 1);

        assert!(serialize_key(&schema, &key).is_err());
    }

    /// Resolution must not silently coerce an out-of-range scalar key.
    ///
    /// `Value::resolve` also performs numeric promotion:
    /// `Long(9_000_000_000).resolve("int")` yields `Int(410065408)`, i.e. a
    /// successful read of the wrong row. Resolution is therefore applied only
    /// to the map case, and this pins that a scalar still errors.
    #[test]
    fn test_serialize_key_scalar_is_not_coerced_by_resolution() {
        let schema = Schema::parse_str("\"int\"").unwrap();
        let key = 9_000_000_000i64;
        assert!(
            serialize_key(&schema, &key).is_err(),
            "a long key must not be silently truncated into an int schema"
        );
    }

    /// A record written by a v4 server must not be read with the v2 schema.
    ///
    /// Avro is untagged, so nothing in the bytes says which version wrote them.
    /// `VersionProperties.storageMode` was added *inside* a nested record, so
    /// its bytes land mid-record and shift every field after it. Depending on
    /// the values, that shift either fails outright -- the `Union index 2 out
    /// of bounds` a 0.16.x Venice server produces for a client pinned at v2 --
    /// or, worse, decodes into silently wrong values. The test asserts the
    /// property that covers both: the two schemas disagree.
    #[test]
    fn test_v4_payload_is_not_readable_as_v2() {
        let v4 = embedded(4);
        let v2 = embedded(2);

        let encoded = encode_metadata_response(&v4);

        let mut cursor = Cursor::new(encoded.as_slice());
        let as_v4 = apache_avro::from_avro_datum(&v4, &mut cursor, None)
            .expect("reading a v4 record with the v4 schema must succeed");

        let mut cursor = Cursor::new(encoded.as_slice());
        match apache_avro::from_avro_datum(&v2, &mut cursor, None) {
            // The mis-parse errored, which is the observed production failure.
            Err(_) => {}
            // Or it "succeeded" and produced something else, which is worse.
            Ok(as_v2) => assert_ne!(
                as_v2, as_v4,
                "reading v4 bytes as v2 must not agree with reading them as v4"
            ),
        }
    }

    fn embedded(id: i32) -> Schema {
        embedded_metadata_response_schema(id)
            .unwrap()
            .unwrap_or_else(|| panic!("schema id {id} must be embedded"))
    }

    /// The schema id the server reports is what selects the writer schema. Only v2 to v6 are
    /// embedded; every other version has to come from the routers.
    #[test]
    fn test_schema_id_selects_the_writer_schema() {
        for id in [1, 7] {
            assert!(
                embedded_metadata_response_schema(id).unwrap().is_none(),
                "schema id {id} must not be embedded"
            );
        }

        let fields = |id: i32| match embedded(id) {
            Schema::Record(record) => record
                .fields
                .iter()
                .map(|f| f.name.clone())
                .collect::<Vec<_>>(),
            other => panic!("expected a record, got {other:?}"),
        };

        // externalStorageReadMode is the field v3 added, so its presence
        // distinguishes the selected schemas rather than merely asserting
        // that each id parses.
        assert!(!fields(2).contains(&"externalStorageReadMode".to_string()));
        assert!(fields(3).contains(&"externalStorageReadMode".to_string()));
        assert!(fields(4).contains(&"externalStorageReadMode".to_string()));
        // v5 added the retry policy and v6 the current version's type.
        let retry_policy = "multiKeyLongTailRetryThresholdsInMs".to_string();
        assert!(!fields(4).contains(&retry_policy));
        assert!(fields(5).contains(&retry_policy));
        assert!(!fields(5).contains(&"currentVersionType".to_string()));
        assert!(fields(6).contains(&"currentVersionType".to_string()));
        assert_eq!(
            newest_embedded_metadata_response_schema().unwrap(),
            embedded(6)
        );
    }

    /// Encode a MetadataResponseRecord, taking the non-null branch of every
    /// union so the nested `VersionProperties` is actually present. That
    /// nesting is what makes the versions incompatible: `storageMode` was
    /// added *inside* it, so its bytes land in the middle of the record and
    /// shift every field after it. The field v3 and v4 appended at the top
    /// level would simply go unread.
    fn encode_metadata_response(schema: &Schema) -> Vec<u8> {
        use apache_avro::types::Value;

        // Distinct values per field, so a one-field shift is observable
        // rather than being absorbed by everything being zero.
        fn value_for(schema: &Schema, next: &mut i32) -> Value {
            *next += 1;
            let n = *next;
            match schema {
                Schema::Null => Value::Null,
                Schema::Int => Value::Int(n),
                Schema::Long => Value::Long(i64::from(n)),
                Schema::String => Value::String(format!("s{n}")),
                Schema::Bytes => Value::Bytes(vec![n as u8]),
                Schema::Array(_) => Value::Array(Vec::new()),
                Schema::Map(_) => Value::Map(std::collections::HashMap::new()),
                Schema::Union(union) => {
                    // Prefer a concrete branch over null.
                    let variants = union.variants();
                    let idx = variants
                        .iter()
                        .position(|v| !matches!(v, Schema::Null))
                        .unwrap_or(0);
                    Value::Union(idx as u32, Box::new(value_for(&variants[idx], next)))
                }
                Schema::Record(record) => Value::Record(
                    record
                        .fields
                        .iter()
                        .map(|f| (f.name.clone(), value_for(&f.schema, next)))
                        .collect(),
                ),
                other => panic!("unhandled schema {other:?}"),
            }
        }

        let mut next = 0;
        apache_avro::to_avro_datum(schema, value_for(schema, &mut next)).expect("encode")
    }

    #[test]
    fn test_load_metadata_response_schema() {
        let schema = load_metadata_response_schema();
        assert!(schema.is_ok());

        let schema = schema.unwrap();
        // Check that it's a record schema
        assert!(matches!(schema, Schema::Record { .. }));
    }

    #[test]
    fn test_deserialize_metadata_response_with_synthetic_store() {
        let schema = load_metadata_response_schema().expect("Failed to load schema");
        let (payload, expected_json) = test_schemas::SyntheticStore::small().encode(&schema);

        let metadata = deserialize_metadata_response(&payload, &schema, None)
            .expect("Deserialization of the synthetic metadata response failed");

        let actual_json: serde_json::Value =
            serde_json::to_value(&metadata).expect("Failed to serialize to JSON");
        assert_eq!(
            actual_json, expected_json,
            "Deserialized metadata does not match the values it was encoded from"
        );
    }

    #[test]
    fn test_avro_value_to_json_basic_types() {
        // Test basic type conversions
        assert_eq!(
            avro_value_to_json(&AvroValue::Null).unwrap(),
            serde_json::Value::Null
        );
        assert_eq!(
            avro_value_to_json(&AvroValue::Boolean(true)).unwrap(),
            serde_json::Value::Bool(true)
        );
        assert_eq!(
            avro_value_to_json(&AvroValue::Int(42)).unwrap(),
            serde_json::json!(42)
        );
        assert_eq!(
            avro_value_to_json(&AvroValue::String("test".to_string())).unwrap(),
            serde_json::Value::String("test".to_string())
        );
    }

    #[test]
    fn test_avro_value_to_json_array() {
        let avro_array = AvroValue::Array(vec![AvroValue::Int(1), AvroValue::Int(2)]);
        let json_result = avro_value_to_json(&avro_array).unwrap();
        assert_eq!(json_result, serde_json::json!([1, 2]));
    }

    #[test]
    fn test_avro_value_to_json_map() {
        let mut avro_map = std::collections::HashMap::new();
        avro_map.insert("key1".to_string(), AvroValue::String("value1".to_string()));
        let avro_value = AvroValue::Map(avro_map);
        let json_result = avro_value_to_json(&avro_value).unwrap();
        assert_eq!(json_result, serde_json::json!({"key1": "value1"}));
    }

    #[test]
    fn test_avro_value_to_json_union() {
        let avro_union = AvroValue::Union(0, Box::new(AvroValue::Int(42)));
        let json_result = avro_value_to_json(&avro_union).unwrap();
        assert_eq!(json_result, serde_json::json!(42));
    }

    #[test]
    fn test_avro_value_to_json_long() {
        let avro_long = AvroValue::Long(123456789);
        let json_result = avro_value_to_json(&avro_long).unwrap();
        assert_eq!(json_result, serde_json::json!(123456789));
    }

    #[test]
    fn test_avro_value_to_json_float() {
        let avro_float = AvroValue::Float(1.23);
        let json_result = avro_value_to_json(&avro_float).unwrap();
        assert!(json_result.is_number());
    }

    #[test]
    fn test_avro_value_to_json_double() {
        let avro_double = AvroValue::Double(4.56789);
        let json_result = avro_value_to_json(&avro_double).unwrap();
        assert!(json_result.is_number());
    }

    #[test]
    fn test_avro_value_to_json_invalid_float() {
        let avro_float = AvroValue::Float(f32::NAN);
        let result = avro_value_to_json(&avro_float);
        assert!(result.is_err());
        match result {
            Err(VeniceError::DeserializationError(msg)) => {
                assert_eq!(msg, "Invalid float");
            }
            _ => panic!("Expected DeserializationError"),
        }
    }

    #[test]
    fn test_avro_value_to_json_invalid_double() {
        let avro_double = AvroValue::Double(f64::NAN);
        let result = avro_value_to_json(&avro_double);
        assert!(result.is_err());
        match result {
            Err(VeniceError::DeserializationError(msg)) => {
                assert_eq!(msg, "Invalid double");
            }
            _ => panic!("Expected DeserializationError"),
        }
    }

    #[test]
    fn test_avro_value_to_json_bytes() {
        let bytes = vec![0x01, 0x02, 0xff, 0xab];
        let avro_bytes = AvroValue::Bytes(bytes);
        let json_result = avro_value_to_json(&avro_bytes).unwrap();
        assert_eq!(
            json_result,
            serde_json::Value::String("0102ffab".to_string())
        );
    }

    #[test]
    fn test_avro_value_to_json_fixed() {
        let bytes = vec![0xde, 0xad, 0xbe, 0xef];
        let avro_fixed = AvroValue::Fixed(4, bytes);
        let json_result = avro_value_to_json(&avro_fixed).unwrap();
        assert_eq!(
            json_result,
            serde_json::Value::String("deadbeef".to_string())
        );
    }

    #[test]
    fn test_avro_value_to_json_empty_array() {
        let avro_array = AvroValue::Array(vec![]);
        let json_result = avro_value_to_json(&avro_array).unwrap();
        assert_eq!(json_result, serde_json::json!([]));
    }

    #[test]
    fn test_avro_value_to_json_empty_map() {
        let avro_map = AvroValue::Map(std::collections::HashMap::new());
        let json_result = avro_value_to_json(&avro_map).unwrap();
        assert_eq!(json_result, serde_json::json!({}));
    }

    #[test]
    fn test_avro_value_to_json_record() {
        let fields = vec![
            ("field1".to_string(), AvroValue::Int(100)),
            ("field2".to_string(), AvroValue::String("test".to_string())),
        ];
        let avro_record = AvroValue::Record(fields);
        let json_result = avro_value_to_json(&avro_record).unwrap();
        assert_eq!(
            json_result,
            serde_json::json!({
                "field1": 100,
                "field2": "test"
            })
        );
    }

    #[test]
    fn test_avro_value_to_json_empty_record() {
        let avro_record = AvroValue::Record(vec![]);
        let json_result = avro_value_to_json(&avro_record).unwrap();
        assert_eq!(json_result, serde_json::json!({}));
    }

    #[test]
    fn test_avro_value_to_json_enum() {
        let avro_enum = AvroValue::Enum(1, "RED".to_string());
        let json_result = avro_value_to_json(&avro_enum).unwrap();
        assert_eq!(json_result, serde_json::Value::String("RED".to_string()));
    }

    #[test]
    fn test_avro_value_to_json_nested_structures() {
        // Create a nested structure: map containing array of records
        let record1 = AvroValue::Record(vec![
            ("id".to_string(), AvroValue::Int(1)),
            ("name".to_string(), AvroValue::String("Alice".to_string())),
        ]);
        let record2 = AvroValue::Record(vec![
            ("id".to_string(), AvroValue::Int(2)),
            ("name".to_string(), AvroValue::String("Bob".to_string())),
        ]);
        let array = AvroValue::Array(vec![record1, record2]);

        let mut map = std::collections::HashMap::new();
        map.insert("users".to_string(), array);
        let avro_map = AvroValue::Map(map);

        let json_result = avro_value_to_json(&avro_map).unwrap();
        assert_eq!(
            json_result,
            serde_json::json!({
                "users": [
                    {"id": 1, "name": "Alice"},
                    {"id": 2, "name": "Bob"}
                ]
            })
        );
    }

    #[test]
    fn test_deserialize_metadata_response_invalid_avro_data() {
        let schema = load_metadata_response_schema().expect("Failed to load schema");
        let invalid_data = b"not valid avro data";

        let result = deserialize_metadata_response(invalid_data, &schema, None);
        assert!(result.is_err());
        match result {
            Err(VeniceError::DeserializationError(msg)) => {
                assert!(msg.contains("Avro decode failed"));
            }
            _ => panic!("Expected DeserializationError"),
        }
    }

    #[test]
    fn test_deserialize_metadata_response_empty_data() {
        let schema = load_metadata_response_schema().expect("Failed to load schema");
        let empty_data = b"";

        let result = deserialize_metadata_response(empty_data, &schema, None);
        assert!(result.is_err());
    }

    #[test]
    fn test_boolean_false() {
        let avro_bool = AvroValue::Boolean(false);
        let json_result = avro_value_to_json(&avro_bool).unwrap();
        assert_eq!(json_result, serde_json::Value::Bool(false));
    }

    #[test]
    fn test_map_with_multiple_entries() {
        let mut avro_map = std::collections::HashMap::new();
        avro_map.insert("key1".to_string(), AvroValue::Int(100));
        avro_map.insert("key2".to_string(), AvroValue::Int(200));
        avro_map.insert("key3".to_string(), AvroValue::String("value".to_string()));
        let avro_value = AvroValue::Map(avro_map);
        let json_result = avro_value_to_json(&avro_value).unwrap();

        // Verify it's an object with 3 keys
        assert!(json_result.is_object());
        let obj = json_result.as_object().unwrap();
        assert_eq!(obj.len(), 3);
        assert_eq!(obj.get("key1").unwrap(), &serde_json::json!(100));
        assert_eq!(obj.get("key2").unwrap(), &serde_json::json!(200));
        assert_eq!(obj.get("key3").unwrap(), &serde_json::json!("value"));
    }

    #[test]
    fn test_array_with_mixed_types() {
        let avro_array = AvroValue::Array(vec![
            AvroValue::Int(1),
            AvroValue::String("test".to_string()),
            AvroValue::Boolean(true),
        ]);
        let json_result = avro_value_to_json(&avro_array).unwrap();
        assert_eq!(json_result, serde_json::json!([1, "test", true]));
    }

    #[test]
    fn test_union_with_null() {
        let avro_union = AvroValue::Union(0, Box::new(AvroValue::Null));
        let json_result = avro_value_to_json(&avro_union).unwrap();
        assert_eq!(json_result, serde_json::Value::Null);
    }

    #[test]
    fn test_union_with_string() {
        let avro_union = AvroValue::Union(1, Box::new(AvroValue::String("test".to_string())));
        let json_result = avro_value_to_json(&avro_union).unwrap();
        assert_eq!(json_result, serde_json::Value::String("test".to_string()));
    }

    // -------------------------------------------------------------------------
    // deserialize_avro_response tests
    // -------------------------------------------------------------------------

    /// Round-trip: encode a string with a primitive schema, decode with
    /// `deserialize_avro_response`, and verify the result.
    #[test]
    fn test_deserialize_avro_response_string_roundtrip() {
        let schema_str = r#""string""#;
        let schema = Schema::parse_str(schema_str).unwrap();

        let bytes = to_avro_datum(&schema, AvroValue::String("hello venice".to_string())).unwrap();
        let result = deserialize_avro_response(&bytes, schema_str).unwrap();

        assert_eq!(result, AvroValue::String("hello venice".to_string()));
    }

    /// Round-trip: encode an int, decode with `deserialize_avro_response`.
    #[test]
    fn test_deserialize_avro_response_int_roundtrip() {
        let schema_str = r#""int""#;
        let schema = Schema::parse_str(schema_str).unwrap();

        let bytes = to_avro_datum(&schema, AvroValue::Int(42)).unwrap();
        let result = deserialize_avro_response(&bytes, schema_str).unwrap();

        assert_eq!(result, AvroValue::Int(42));
    }

    /// Round-trip through a value schema whose two fields are each a union
    /// of null and a nested record, the shape of a store value whose
    /// optional parts are all absent. All nullable fields are set to null,
    /// which is the minimal valid instance of this record.
    #[test]
    fn test_deserialize_avro_response_nested_nullable_records_schema() {
        let schema_str = r#"{
            "type":"record","name":"Annotations","namespace":"com.example.synthetic",
            "fields":[
                {"name":"primary","type":["null",{
                    "type":"record","name":"Primary",
                    "fields":[{"name":"tags","type":{"type":"array","items":"string"}}]
                }],"default":null},
                {"name":"secondary","type":["null",{
                    "type":"record","name":"Secondary",
                    "fields":[{"name":"labels","type":{"type":"map","values":"string"}}]
                }],"default":null}
            ]
        }"#;

        let schema = Schema::parse_str(schema_str).unwrap();

        // Build the minimal valid record: both fields are union
        // [null, <record>] so index 0 (null branch) is always valid.
        let record = AvroValue::Record(vec![
            (
                "primary".to_string(),
                AvroValue::Union(0, Box::new(AvroValue::Null)),
            ),
            (
                "secondary".to_string(),
                AvroValue::Union(0, Box::new(AvroValue::Null)),
            ),
        ]);
        let bytes = to_avro_datum(&schema, record).unwrap();

        let result = deserialize_avro_response(&bytes, schema_str).unwrap();

        // The decoded value must be a Record with the two expected field names.
        match result {
            AvroValue::Record(fields) => {
                let names: Vec<&str> = fields.iter().map(|(n, _)| n.as_str()).collect();
                assert!(names.contains(&"primary"));
                assert!(names.contains(&"secondary"));
            }
            other => panic!("expected AvroValue::Record, got {:?}", other),
        }
    }

    /// Invalid schema string → `SchemaError`.
    #[test]
    fn test_deserialize_avro_response_invalid_schema() {
        let result = deserialize_avro_response(b"anything", "not valid json schema");
        assert!(matches!(result, Err(VeniceError::SchemaError(_))));
    }

    /// Valid schema but bytes that do not conform → `DeserializationError`.
    #[test]
    fn test_deserialize_avro_response_bad_bytes() {
        let result = deserialize_avro_response(b"\xff\xff\xff", r#""string""#);
        assert!(matches!(result, Err(VeniceError::DeserializationError(_))));
    }

    // -------------------------------------------------------------------------
    // deserialize_multi_get_response tests
    // -------------------------------------------------------------------------

    #[test]
    fn test_load_multi_get_response_schema() {
        let schema = load_multi_get_response_schema();
        assert!(schema.is_ok());
        assert!(matches!(schema.unwrap(), Schema::Record { .. }));
    }

    #[test]
    fn test_deserialize_multi_get_response_empty() {
        let schema = load_multi_get_response_schema().unwrap();
        let result = deserialize_multi_get_response(&schema, b"").unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_deserialize_multi_get_response_single_record() {
        let schema = load_multi_get_response_schema().unwrap();

        let record = AvroValue::Record(vec![
            ("keyIndex".to_string(), AvroValue::Int(0)),
            (
                "value".to_string(),
                AvroValue::Bytes(vec![0x01, 0x02, 0x03]),
            ),
            ("schemaId".to_string(), AvroValue::Int(5)),
        ]);
        let bytes = to_avro_datum(&schema, record).unwrap();

        let records = deserialize_multi_get_response(&schema, &bytes).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key_index, 0);
        assert_eq!(records[0].value, vec![0x01, 0x02, 0x03]);
        assert_eq!(records[0].schema_id, 5);
    }

    #[test]
    fn test_deserialize_multi_get_response_multiple_records() {
        let schema = load_multi_get_response_schema().unwrap();

        let mut bytes = Vec::new();
        for i in 0i32..3 {
            let record = AvroValue::Record(vec![
                ("keyIndex".to_string(), AvroValue::Int(i)),
                ("value".to_string(), AvroValue::Bytes(vec![i as u8])),
                ("schemaId".to_string(), AvroValue::Int(1)),
            ]);
            bytes.extend(to_avro_datum(&schema, record).unwrap());
        }

        let records = deserialize_multi_get_response(&schema, &bytes).unwrap();
        assert_eq!(records.len(), 3);
        for (i, record) in records.iter().enumerate() {
            assert_eq!(record.key_index, i as i32);
            assert_eq!(record.value, vec![i as u8]);
            assert_eq!(record.schema_id, 1);
        }
    }

    #[test]
    fn test_deserialize_multi_get_response_invalid_data() {
        let schema = load_multi_get_response_schema().unwrap();
        let result = deserialize_multi_get_response(&schema, b"\xff\xff\xff");
        assert!(matches!(result, Err(VeniceError::DeserializationError(_))));
    }

    // -------------------------------------------------------------------------
    // Compute schema and deserialization tests
    // -------------------------------------------------------------------------

    fn compute_response_record_test_schema() -> Schema {
        Schema::parse_str(super::test_schemas::COMPUTE_RESPONSE_RECORD_V1).unwrap()
    }

    fn streaming_footer_test_schema() -> Schema {
        Schema::parse_str(super::test_schemas::STREAMING_FOOTER_RECORD_V1).unwrap()
    }

    #[test]
    fn test_deserialize_compute_response_empty() {
        let schema = compute_response_record_test_schema();
        let result = deserialize_compute_response(&schema, b"").unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_deserialize_compute_response_single_record() {
        let schema = compute_response_record_test_schema();
        let record = AvroValue::Record(vec![
            ("keyIndex".to_string(), AvroValue::Int(0)),
            (
                "value".to_string(),
                AvroValue::Bytes(vec![0x01, 0x02, 0x03]),
            ),
        ]);
        let bytes = to_avro_datum(&schema, record).unwrap();
        let records = deserialize_compute_response(&schema, &bytes).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key_index, 0);
        assert_eq!(records[0].value, vec![0x01, 0x02, 0x03]);
    }

    #[test]
    fn test_deserialize_compute_response_multiple_records() {
        let schema = compute_response_record_test_schema();
        let mut bytes = Vec::new();
        for i in 0i32..3 {
            let record = AvroValue::Record(vec![
                ("keyIndex".to_string(), AvroValue::Int(i)),
                ("value".to_string(), AvroValue::Bytes(vec![i as u8])),
            ]);
            bytes.extend(to_avro_datum(&schema, record).unwrap());
        }
        let records = deserialize_compute_response(&schema, &bytes).unwrap();
        assert_eq!(records.len(), 3);
        for (i, record) in records.iter().enumerate() {
            assert_eq!(record.key_index, i as i32);
            assert_eq!(record.value, vec![i as u8]);
        }
    }

    #[test]
    fn test_deserialize_compute_response_invalid_data() {
        let schema = compute_response_record_test_schema();
        let result = deserialize_compute_response(&schema, b"\xff\xff\xff");
        assert!(matches!(result, Err(VeniceError::DeserializationError(_))));
    }

    // -------------------------------------------------------------------------
    // Streaming footer tests
    // -------------------------------------------------------------------------

    #[test]
    fn test_key_id_for_streaming_footer_value() {
        assert_eq!(KEY_ID_FOR_STREAMING_FOOTER, -1_000_000);
    }

    #[test]
    fn test_deserialize_streaming_footer_roundtrip() {
        let schema = streaming_footer_test_schema();
        let record = AvroValue::Record(vec![
            ("status".to_string(), AvroValue::Int(503)),
            (
                "detail".to_string(),
                AvroValue::Bytes(b"server overloaded".to_vec()),
            ),
            (
                "trailerHeaders".to_string(),
                AvroValue::Map(std::collections::HashMap::new()),
            ),
        ]);
        let bytes = to_avro_datum(&schema, record).unwrap();
        let (status, detail) = deserialize_streaming_footer(&schema, &bytes).unwrap();
        assert_eq!(status, 503);
        assert_eq!(detail, "server overloaded");
    }

    #[test]
    fn test_deserialize_streaming_footer_invalid_data() {
        let schema = streaming_footer_test_schema();
        let result = deserialize_streaming_footer(&schema, b"\xff\xff");
        assert!(matches!(result, Err(VeniceError::DeserializationError(_))));
    }

    /// End-to-end: a ComputeResponseRecordV1 with keyIndex=-1000000 and
    /// value=serialized StreamingFooterRecordV1 round-trips correctly through
    /// deserialize_compute_response → deserialize_streaming_footer.
    #[test]
    fn test_footer_record_roundtrip_through_compute_response() {
        let resp_schema = compute_response_record_test_schema();
        let footer_schema = streaming_footer_test_schema();

        // Serialize a StreamingFooterRecordV1
        let footer = AvroValue::Record(vec![
            ("status".to_string(), AvroValue::Int(503)),
            (
                "detail".to_string(),
                AvroValue::Bytes(b"backend overloaded".to_vec()),
            ),
            (
                "trailerHeaders".to_string(),
                AvroValue::Map(std::collections::HashMap::new()),
            ),
        ]);
        let footer_bytes = to_avro_datum(&footer_schema, footer).unwrap();

        // Wrap in a ComputeResponseRecordV1 with the footer sentinel keyIndex
        let envelope = AvroValue::Record(vec![
            (
                "keyIndex".to_string(),
                AvroValue::Int(KEY_ID_FOR_STREAMING_FOOTER),
            ),
            ("value".to_string(), AvroValue::Bytes(footer_bytes.clone())),
        ]);
        let response_bytes = to_avro_datum(&resp_schema, envelope).unwrap();

        // Deserialize through the compute response path
        let records = deserialize_compute_response(&resp_schema, &response_bytes).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key_index, KEY_ID_FOR_STREAMING_FOOTER);

        // Then through the footer deserializer
        let (status, detail) =
            deserialize_streaming_footer(&footer_schema, &records[0].value).unwrap();
        assert_eq!(status, 503);
        assert_eq!(detail, "backend overloaded");
    }

    // -------------------------------------------------------------------------
    // Metadata response tests
    // -------------------------------------------------------------------------

    #[test]
    fn test_deserialize_metadata_response_with_many_value_schemas() {
        let schema = load_metadata_response_schema().expect("Failed to load schema");
        let (payload, expected_json) = test_schemas::SyntheticStore::large().encode(&schema);

        let metadata = deserialize_metadata_response(&payload, &schema, None)
            .expect("Failed to deserialize the synthetic metadata response");

        let actual_json: serde_json::Value =
            serde_json::to_value(&metadata).expect("Failed to serialize to JSON");
        assert_eq!(
            actual_json, expected_json,
            "Deserialized metadata does not match the values it was encoded from"
        );
    }

    // -- decode hardening
    //
    // Each of these is a payload apache-avro 0.17 accepts on its own. They are
    // what a truncated or concatenated Venice response looks like, and without
    // the checks in `decode_avro_checked` each becomes a successful read.

    fn hardening_schema(json: &str) -> Schema {
        Schema::parse_str(json).expect("schema parses")
    }

    #[test]
    fn an_empty_payload_is_rejected_rather_than_decoding_to_null() {
        // Reproduced: `from_avro_datum` returns Ok(Null) for this.
        let err = decode_avro_checked(&hardening_schema(r#""boolean""#), &[])
            .expect_err("an empty payload must not decode");
        // Caught by the EOF tracker rather than by validation: the decoder
        // reads zero bytes where it needed one.
        assert!(err.to_string().contains("truncated"), "unexpected: {err}");
    }

    #[test]
    fn trailing_bytes_are_rejected() {
        // Reproduced: decodes to Int(1) with one byte left unread, which is
        // what a concatenated or misaligned response looks like.
        let err = decode_avro_checked(&hardening_schema(r#""int""#), &[0x02, 0x04])
            .expect_err("trailing bytes must not be ignored");
        assert!(
            err.to_string().contains("consumed 1 of 2 bytes"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn a_truncated_record_is_rejected() {
        // A record whose final union selector is missing. The decoder resolves
        // it to a valid-looking `None` rather than failing.
        let record = hardening_schema(
            r#"{"type":"record","name":"e","fields":[
                 {"name":"content","type":"bytes"},
                 {"name":"tail","type":["null","string"]}]}"#,
        );
        // `content` = 1 byte, then nothing where the union selector belongs.
        //
        // This decodes to a *valid* `Union(0, Null)` -- byte-identical to what
        // an explicit null produces -- so neither the length check nor
        // `validate()` can see it. Only the EOF tracker can, which is why it
        // exists.
        let err =
            decode_avro_checked(&record, &[0x02, 0x2a]).expect_err("truncation must be caught");
        assert!(err.to_string().contains("truncated"), "unexpected: {err}");

        // The control that gives that assertion meaning: the same value with
        // its selector present must still decode.
        decode_avro_checked(&record, &[0x02, 0x2a, 0x00]).expect("an explicit null decodes");
    }

    #[test]
    fn a_well_formed_payload_still_decodes() {
        // The control: the checks must not reject what a healthy store returns.
        let record = hardening_schema(
            r#"{"type":"record","name":"entity","fields":[
                 {"name":"content","type":"bytes"},
                 {"name":"version","type":"int"}]}"#,
        );
        // content = [0x2a], version = 13
        let value =
            decode_avro_checked(&record, &[0x02, 0x2a, 0x1a]).expect("valid payload decodes");
        match value {
            AvroValue::Record(fields) => {
                assert_eq!(fields.len(), 2);
                assert_eq!(fields[1].0, "version");
            }
            other => panic!("expected a record, got {other:?}"),
        }
    }

    /// A string, int or long key encodes to apache-avro's bytes. Other pairings
    /// are not written directly and keep apache-avro's behaviour: an `i32` key
    /// for a `"long"` schema encodes as a long, an `i64` key for an `"int"`
    /// schema is rejected even when it fits.
    #[test]
    fn test_serialize_key_primitives_match_apache_avro() {
        for key in [i32::MIN, -1, 0, 1, 63, 64, i32::MAX] {
            assert_eq!(
                serialize_key(&Schema::Int, &key).unwrap(),
                to_avro_datum(&Schema::Int, AvroValue::Int(key)).unwrap()
            );
            assert_eq!(
                serialize_key(&Schema::Long, &key).unwrap(),
                to_avro_datum(&Schema::Long, AvroValue::Long(key.into())).unwrap()
            );
        }
        for key in [i64::MIN, -1, 0, 1 << 40, i64::MAX] {
            assert_eq!(
                serialize_key(&Schema::Long, &key).unwrap(),
                to_avro_datum(&Schema::Long, AvroValue::Long(key)).unwrap()
            );
        }
        for key in ["", "member:42", "héllo wörld"] {
            assert_eq!(
                serialize_key(&Schema::String, &key).unwrap(),
                to_avro_datum(&Schema::String, AvroValue::String(key.to_string())).unwrap()
            );
        }
        assert!(serialize_key(&Schema::Int, &1i64).is_err());
    }

    /// The direct response readers accept exactly the bodies apache-avro
    /// accepts and return the same records: for well-formed bodies, every
    /// truncation of them, a corrupted byte, and random bytes.
    #[test]
    fn test_response_readers_agree_with_apache_avro() {
        let multi_get = load_multi_get_response_schema().unwrap();
        let compute = load_compute_response_schema().unwrap();
        let check = |data: &[u8]| {
            let ours = read_multi_get_response_records(data).map(|records| {
                records
                    .into_iter()
                    .map(|r| (r.key_index, r.value, r.schema_id))
                    .collect::<Vec<_>>()
            });
            let theirs = deserialize_multi_get_response_generic(&multi_get, data)
                .ok()
                .map(|records| {
                    records
                        .into_iter()
                        .map(|r| (r.key_index, r.value, r.schema_id))
                        .collect::<Vec<_>>()
                });
            assert_eq!(ours, theirs, "multi-get response {data:02x?}");

            let ours = read_compute_response_records(data).map(|records| {
                records
                    .into_iter()
                    .map(|r| (r.key_index, r.value))
                    .collect::<Vec<_>>()
            });
            let theirs = deserialize_compute_response_generic(&compute, data)
                .ok()
                .map(|records| {
                    records
                        .into_iter()
                        .map(|r| (r.key_index, r.value))
                        .collect::<Vec<_>>()
                });
            assert_eq!(ours, theirs, "compute response {data:02x?}");
        };

        let mut state = 0x2545_F491_4F6C_DD1Du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let ints = [i32::MIN, -1_000_000, -1, 0, 1, 63, 64, i32::MAX];
        for _ in 0..40 {
            let mut multi_get_body = Vec::new();
            let mut compute_body = Vec::new();
            for _ in 0..next() % 4 {
                let key_index = if next() % 2 == 0 {
                    ints[(next() % 8) as usize]
                } else {
                    next() as i32
                };
                let value_len = [0, 1, 127, 128][(next() % 4) as usize];
                let value: Vec<u8> = (0..value_len).map(|_| next() as u8).collect();
                let schema_id = ints[(next() % 8) as usize];
                let multi_get_record = AvroValue::Record(vec![
                    ("keyIndex".to_string(), AvroValue::Int(key_index)),
                    ("value".to_string(), AvroValue::Bytes(value.clone())),
                    ("schemaId".to_string(), AvroValue::Int(schema_id)),
                ]);
                multi_get_body.extend(to_avro_datum(&multi_get, multi_get_record).unwrap());
                let compute_record = AvroValue::Record(vec![
                    ("keyIndex".to_string(), AvroValue::Int(key_index)),
                    ("value".to_string(), AvroValue::Bytes(value)),
                ]);
                compute_body.extend(to_avro_datum(&compute, compute_record).unwrap());
            }
            for body in [multi_get_body, compute_body] {
                for end in 0..=body.len() {
                    check(&body[..end]);
                }
                if !body.is_empty() {
                    let mut corrupted = body.clone();
                    corrupted[next() as usize % body.len()] = next() as u8;
                    check(&corrupted);
                }
            }
            let random: Vec<u8> = (0..next() % 48).map(|_| next() as u8).collect();
            check(&random);
        }
    }
}
