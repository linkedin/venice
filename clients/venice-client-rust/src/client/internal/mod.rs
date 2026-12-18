pub mod avro_generic_store_client;
pub mod types;

pub use avro_generic_store_client::AvroGenericStoreClient;
pub use types::{EntityResponse, VeniceResponseMap};

use crate::client::request_context::KeyInfo;
use crate::error::{VeniceError, VeniceResult};
use crate::schema::avro_binary;
use apache_avro::{Schema, to_avro_datum, types::Value as AvroValue};

/// Serialize a list of [`KeyInfo`] entries into a multi-get request body.
///
/// For each key, writes a `MultiGetRouterRequestKeyV1` Avro record with:
///   - `keyIndex`   — the position of the key within this route's list
///   - `keyBytes`   — the serialized key bytes from [`KeyInfo::get_serialized_key`]
///   - `partitionId`— the partition the key maps to from [`KeyInfo::get_partition_id`]
///
/// Records are concatenated as raw Avro binary datums (no object-container
/// framing) — matching Venice's wire format.
///
/// **Java method**: `private byte[] serializeMultiGetRequest(List<KeyInfo<K>> keyList)`
/// (`DispatchingAvroGenericStoreClient.java` lines 964-977)
///
/// The caller is expected to hold the parsed schema (via
/// [`crate::schema::load_multi_get_request_schema`]) and pass it in — mirroring
/// Java's `private static final MULTI_GET_REQUEST_SERIALIZER`.
///
/// # Arguments
/// * `key_list` — keys dispatched to a single route; the index within the
///   slice becomes the `keyIndex` field in each record
///
/// # Errors
/// Returns `VeniceError::SerializationError` if Avro encoding fails for any key.
pub(crate) fn serialize_multi_get_request<K>(
    schema: &Schema,
    key_list: &[KeyInfo<K>],
) -> VeniceResult<Vec<u8>> {
    let mut buf = Vec::with_capacity(router_request_keys_max_len(key_list));
    append_router_request_keys(&mut buf, schema, "MultiGetRouterRequestKeyV1", key_list)?;
    // Java: return MULTI_GET_REQUEST_SERIALIZER.serializeObjects(routerRequestKeys);
    Ok(buf)
}

/// An upper bound on the encoded size of the router request key records: each
/// record is its key bytes, at most five bytes for each of its two ints and at
/// most ten for the key's length.
fn router_request_keys_max_len<K>(key_list: &[KeyInfo<K>]) -> usize {
    key_list
        .iter()
        .map(|key_info| key_info.get_serialized_key().len() + 20)
        .sum()
}

/// Append one router request key record per key to `buf`.
///
/// `MultiGetRouterRequestKeyV1` and `ComputeRouterRequestKeyV1` have the same
/// fields in the same order (`keyIndex`, `keyBytes`, `partitionId`), so both
/// request bodies are built the same way; `record_name` only labels errors.
///
/// The records are written directly, without apache-avro (see
/// [`avro_binary`]). A schema without exactly those fields goes through
/// apache-avro instead, which reports how it differs.
fn append_router_request_keys<K>(
    buf: &mut Vec<u8>,
    schema: &Schema,
    record_name: &str,
    key_list: &[KeyInfo<K>],
) -> VeniceResult<()> {
    if !avro_binary::has_layout(schema, avro_binary::ROUTER_REQUEST_KEY) {
        return append_router_request_keys_generic(buf, schema, record_name, key_list);
    }
    for (i, key_info) in key_list.iter().enumerate() {
        write_router_request_key(buf, key_index(i, record_name)?, key_info);
    }
    Ok(())
}

/// Write one router request key record.
fn write_router_request_key<K>(buf: &mut Vec<u8>, key_index: i32, key_info: &KeyInfo<K>) {
    // Java: routerRequestKey.keyIndex = i;
    //       routerRequestKey.keyBytes = ByteBuffer.wrap(keyInfo.getSerializedKey());
    //       routerRequestKey.partitionId = keyInfo.getPartitionId();
    avro_binary::write_long(buf, i64::from(key_index));
    avro_binary::write_bytes(buf, key_info.get_serialized_key());
    avro_binary::write_long(buf, i64::from(key_info.get_partition_id()));
}

/// `keyIndex` is an Avro `int`, so a route can carry at most `i32::MAX + 1` keys.
fn key_index(i: usize, record_name: &str) -> VeniceResult<i32> {
    i32::try_from(i).map_err(|_| {
        VeniceError::SerializationError(format!(
            "Key index {} exceeds i32::MAX in {}",
            i, record_name
        ))
    })
}

/// [`append_router_request_keys`] through apache-avro: each record is built as
/// an Avro value and validated against `schema` before it is encoded.
fn append_router_request_keys_generic<K>(
    buf: &mut Vec<u8>,
    schema: &Schema,
    record_name: &str,
    key_list: &[KeyInfo<K>],
) -> VeniceResult<()> {
    for (i, key_info) in key_list.iter().enumerate() {
        let record = AvroValue::Record(vec![
            (
                "keyIndex".to_string(),
                AvroValue::Int(key_index(i, record_name)?),
            ),
            (
                "keyBytes".to_string(),
                AvroValue::Bytes(key_info.get_serialized_key().to_vec()),
            ),
            (
                "partitionId".to_string(),
                AvroValue::Int(key_info.get_partition_id()),
            ),
        ]);
        let datum = to_avro_datum(schema, record).map_err(|e| {
            VeniceError::SerializationError(format!(
                "Failed to serialize {} at index {}: {}",
                record_name, i, e
            ))
        })?;
        buf.extend_from_slice(&datum);
    }
    Ok(())
}

/// Serialize a compute request body: `ComputeRequestV3` prefix followed by
/// `ComputeRouterRequestKeyV1` Avro datums for each key.
///
/// **Wire format**: `[compute_request_bytes] ++ [key_record_0] ++ [key_record_1] ++ ...`
///
/// Matches Java's `COMPUTE_REQUEST_SERIALIZER.serializeObjects(routerRequestKeys, prefix)`.
///
/// # Arguments
/// * `router_key_schema` — the `ComputeRouterRequestKeyV1` schema
///   ([`crate::schema::load_compute_router_request_key_schema`])
/// * `compute_request_bytes` — pre-serialized `ComputeRequestV3` Avro datum
/// * `key_list` — keys dispatched to a single route
pub(crate) fn serialize_compute_request<K>(
    router_key_schema: &Schema,
    compute_request_bytes: &[u8],
    key_list: &[KeyInfo<K>],
) -> VeniceResult<Vec<u8>> {
    let mut buf =
        Vec::with_capacity(compute_request_bytes.len() + router_request_keys_max_len(key_list));
    buf.extend_from_slice(compute_request_bytes);
    append_router_request_keys(
        &mut buf,
        router_key_schema,
        "ComputeRouterRequestKeyV1",
        key_list,
    )?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::load_multi_get_request_schema;
    use apache_avro::from_avro_datum;
    use std::io::Cursor;

    /// Helper: build a `KeyInfo<Vec<u8>>` with identical key and serialized_key bytes.
    fn key_info(key: &[u8], partition_id: i32) -> KeyInfo<Vec<u8>> {
        KeyInfo::new(key.to_vec(), key.to_vec(), partition_id)
    }

    /// Helper: load the schema once per test.
    fn schema() -> Schema {
        load_multi_get_request_schema().unwrap()
    }

    #[test]
    fn test_serialize_multi_get_request_encodes_all_keys() {
        let s = schema();
        let keys = vec![key_info(b"key1", 0), key_info(b"key2", 3)];
        let bytes = serialize_multi_get_request(&s, &keys).unwrap();
        assert!(!bytes.is_empty());

        // Round-trip: read back both records
        let mut cursor = Cursor::new(&bytes);
        let r1 = from_avro_datum(&s, &mut cursor, None).unwrap();
        let r2 = from_avro_datum(&s, &mut cursor, None).unwrap();
        assert_eq!(cursor.position(), bytes.len() as u64, "no trailing bytes");

        match r1 {
            AvroValue::Record(fields) => {
                assert_eq!(fields[0].1, AvroValue::Int(0)); // keyIndex
                assert_eq!(fields[1].1, AvroValue::Bytes(b"key1".to_vec())); // keyBytes
                assert_eq!(fields[2].1, AvroValue::Int(0)); // partitionId
            }
            _ => panic!("expected Record"),
        }
        match r2 {
            AvroValue::Record(fields) => {
                assert_eq!(fields[0].1, AvroValue::Int(1)); // keyIndex
                assert_eq!(fields[1].1, AvroValue::Bytes(b"key2".to_vec())); // keyBytes
                assert_eq!(fields[2].1, AvroValue::Int(3)); // partitionId
            }
            _ => panic!("expected Record"),
        }
    }

    #[test]
    fn test_serialize_multi_get_request_empty_keys() {
        let s = schema();
        let keys: Vec<KeyInfo<Vec<u8>>> = vec![];
        let bytes = serialize_multi_get_request(&s, &keys).unwrap();
        assert!(bytes.is_empty());
    }

    /// Single key produces exactly one Avro datum that is fully consumed.
    #[test]
    fn test_serialize_multi_get_request_single_key() {
        let s = schema();
        let keys = vec![key_info(b"only", 7)];
        let bytes = serialize_multi_get_request(&s, &keys).unwrap();

        let mut cursor = Cursor::new(&bytes);
        let r = from_avro_datum(&s, &mut cursor, None).unwrap();
        assert_eq!(cursor.position(), bytes.len() as u64);

        match r {
            AvroValue::Record(fields) => {
                assert_eq!(fields[0].1, AvroValue::Int(0));
                assert_eq!(fields[1].1, AvroValue::Bytes(b"only".to_vec()));
                assert_eq!(fields[2].1, AvroValue::Int(7));
            }
            _ => panic!("expected Record"),
        }
    }

    /// keyIndex is the list position, not the partition id.
    #[test]
    fn test_serialize_multi_get_request_key_index_is_position() {
        let s = schema();
        let keys = vec![key_info(b"a", 99), key_info(b"b", 99), key_info(b"c", 99)];
        let bytes = serialize_multi_get_request(&s, &keys).unwrap();

        let mut cursor = Cursor::new(&bytes);
        for expected_index in 0..3 {
            let r = from_avro_datum(&s, &mut cursor, None).unwrap();
            match r {
                AvroValue::Record(fields) => {
                    assert_eq!(fields[0].1, AvroValue::Int(expected_index));
                    // All share the same partition
                    assert_eq!(fields[2].1, AvroValue::Int(99));
                }
                _ => panic!("expected Record"),
            }
        }
    }

    /// Binary keys (non-UTF-8) are preserved byte-for-byte through serialization.
    #[test]
    fn test_serialize_multi_get_request_binary_key_bytes() {
        let s = schema();
        let binary_key: Vec<u8> = vec![0x00, 0xFF, 0x80, 0xDE, 0xAD];
        let keys = vec![KeyInfo::new(binary_key.clone(), binary_key.clone(), 42)];
        let bytes = serialize_multi_get_request(&s, &keys).unwrap();

        let mut cursor = Cursor::new(&bytes);
        let r = from_avro_datum(&s, &mut cursor, None).unwrap();
        match r {
            AvroValue::Record(fields) => {
                assert_eq!(fields[1].1, AvroValue::Bytes(binary_key));
            }
            _ => panic!("expected Record"),
        }
    }

    /// serialized_key (not key) is what gets encoded as keyBytes.
    #[test]
    fn test_serialize_multi_get_request_uses_serialized_key() {
        let s = schema();
        // key and serialized_key differ
        let ki = KeyInfo::new(b"original".to_vec(), b"serialized".to_vec(), 0);
        let bytes = serialize_multi_get_request(&s, &[ki]).unwrap();

        let mut cursor = Cursor::new(&bytes);
        let r = from_avro_datum(&s, &mut cursor, None).unwrap();
        match r {
            AvroValue::Record(fields) => {
                // keyBytes should contain the serialized_key, not key
                assert_eq!(fields[1].1, AvroValue::Bytes(b"serialized".to_vec()));
            }
            _ => panic!("expected Record"),
        }
    }

    /// `ComputeRouterRequestKeyV1` has the same fields in the same order as
    /// `MultiGetRouterRequestKeyV1`, so the per-key records of a compute body
    /// must be byte-identical to a multi-get body for the same keys.
    #[test]
    fn test_compute_router_keys_match_multi_get_router_keys() {
        let compute_schema = crate::schema::load_compute_router_request_key_schema().unwrap();
        let keys = vec![
            key_info(b"key1", 0),
            KeyInfo::new(vec![0x00, 0xFF], vec![0x00, 0xFF, 0x80], 42),
            key_info(b"key3", 7),
        ];

        let multi_get = serialize_multi_get_request(&schema(), &keys).unwrap();
        let compute = serialize_compute_request(&compute_schema, &[], &keys).unwrap();

        assert!(!multi_get.is_empty());
        assert_eq!(compute, multi_get);
    }

    /// The compute body is the `ComputeRequestV3` prefix followed by the key records.
    #[test]
    fn test_serialize_compute_request_prefixes_request_bytes() {
        let compute_schema = crate::schema::load_compute_router_request_key_schema().unwrap();
        let keys = vec![key_info(b"k", 3)];
        let prefix = [0xCA, 0xFE, 0x01];

        let body = serialize_compute_request(&compute_schema, &prefix, &keys).unwrap();

        assert_eq!(&body[..prefix.len()], &prefix);
        let mut cursor = Cursor::new(&body[prefix.len()..]);
        match from_avro_datum(&compute_schema, &mut cursor, None).unwrap() {
            AvroValue::Record(fields) => {
                assert_eq!(fields[0], ("keyIndex".to_string(), AvroValue::Int(0)));
                assert_eq!(
                    fields[1],
                    ("keyBytes".to_string(), AvroValue::Bytes(b"k".to_vec()))
                );
                assert_eq!(fields[2], ("partitionId".to_string(), AvroValue::Int(3)));
            }
            other => panic!("expected Record, got {other:?}"),
        }
        assert_eq!(cursor.position() as usize, body.len() - prefix.len());
    }

    /// A deterministic sequence, so a failing input can be reproduced.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }
    }

    const BOUNDARY_INTS: [i32; 9] = [i32::MIN, -65, -64, -1, 0, 1, 63, 64, i32::MAX];

    /// Each record is byte-identical to apache-avro's encoding of the same
    /// record, for both protocol schemas, with each field at values where its
    /// encoding changes length.
    #[test]
    fn test_router_request_key_record_matches_apache_avro() {
        let schemas = [
            schema(),
            crate::schema::load_compute_router_request_key_schema().unwrap(),
        ];
        let key_indexes = [
            0,
            1,
            63,
            64,
            8191,
            8192,
            (1 << 20) - 1,
            1 << 20,
            (1 << 27) - 1,
            1 << 27,
            i32::MAX,
        ];
        for key_index in key_indexes {
            for partition_id in BOUNDARY_INTS {
                for key_len in [0, 1, 63, 64, 8191, 8192] {
                    let key: Vec<u8> = (0..key_len).map(|i| (i * 7) as u8).collect();
                    let mut ours = Vec::new();
                    write_router_request_key(
                        &mut ours,
                        key_index,
                        &KeyInfo::new((), key.clone(), partition_id),
                    );
                    let record = AvroValue::Record(vec![
                        ("keyIndex".to_string(), AvroValue::Int(key_index)),
                        ("keyBytes".to_string(), AvroValue::Bytes(key)),
                        ("partitionId".to_string(), AvroValue::Int(partition_id)),
                    ]);
                    for schema in &schemas {
                        assert_eq!(
                            ours,
                            to_avro_datum(schema, record.clone()).unwrap(),
                            "keyIndex {key_index}, partitionId {partition_id}, key length {key_len}"
                        );
                    }
                }
            }
        }
    }

    /// Whole request bodies are byte-identical to the apache-avro path: random
    /// key lists, and one long enough for keyIndex to need three bytes.
    #[test]
    fn test_request_bodies_match_apache_avro() {
        let multi_get_schema = schema();
        let compute_schema = crate::schema::load_compute_router_request_key_schema().unwrap();
        let mut rng = Lcg(1);
        let mut random_keys = |count: usize| -> Vec<KeyInfo<()>> {
            (0..count)
                .map(|_| {
                    let len = match rng.next() % 4 {
                        0 => 0,
                        1 => 1 + (rng.next() % 5) as usize,
                        2 => 120 + (rng.next() % 16) as usize,
                        _ => (rng.next() % 300) as usize,
                    };
                    let key = (0..len).map(|_| rng.next() as u8).collect();
                    let partition_id = match rng.next() % 3 {
                        0 => BOUNDARY_INTS[(rng.next() % 9) as usize],
                        1 => (rng.next() % 1024) as i32,
                        _ => rng.next() as i32,
                    };
                    KeyInfo::new((), key, partition_id)
                })
                .collect()
        };
        let mut lists: Vec<Vec<KeyInfo<()>>> = (0..300).map(|n| random_keys(n % 40)).collect();
        lists.push(random_keys(8193));

        for keys in &lists {
            let mut expected = Vec::new();
            append_router_request_keys_generic(
                &mut expected,
                &multi_get_schema,
                "MultiGetRouterRequestKeyV1",
                keys,
            )
            .unwrap();
            assert_eq!(
                serialize_multi_get_request(&multi_get_schema, keys).unwrap(),
                expected,
                "{} keys",
                keys.len()
            );

            let prefix = [0x02, 0xAB];
            let mut expected_compute = prefix.to_vec();
            append_router_request_keys_generic(
                &mut expected_compute,
                &compute_schema,
                "ComputeRouterRequestKeyV1",
                keys,
            )
            .unwrap();
            assert_eq!(
                serialize_compute_request(&compute_schema, &prefix, keys).unwrap(),
                expected_compute,
                "{} keys",
                keys.len()
            );
        }
    }

    /// A schema without the protocol's fields is not encoded directly:
    /// apache-avro validates against it and the mismatch is reported.
    #[test]
    fn test_request_with_other_schema_reports_apache_avro_error() {
        let keys = vec![key_info(b"k", 0)];
        match serialize_multi_get_request(&Schema::String, &keys) {
            Err(VeniceError::SerializationError(message)) => assert!(
                message.starts_with("Failed to serialize MultiGetRouterRequestKeyV1 at index 0: "),
                "{message}"
            ),
            other => panic!("expected SerializationError, got {other:?}"),
        }
    }

    /// A key index that does not fit in an Avro `int` fails the request.
    #[test]
    fn test_key_index_must_fit_in_an_int() {
        assert_eq!(
            key_index(i32::MAX as usize, "MultiGetRouterRequestKeyV1").unwrap(),
            i32::MAX
        );
        match key_index(i32::MAX as usize + 1, "MultiGetRouterRequestKeyV1") {
            Err(VeniceError::SerializationError(message)) => assert_eq!(
                message,
                "Key index 2147483648 exceeds i32::MAX in MultiGetRouterRequestKeyV1"
            ),
            other => panic!("expected SerializationError, got {other:?}"),
        }
    }
}
