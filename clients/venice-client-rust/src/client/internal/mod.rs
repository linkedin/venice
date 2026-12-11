pub mod avro_generic_store_client;
pub mod types;

pub use avro_generic_store_client::AvroGenericStoreClient;
pub use types::{EntityResponse, VeniceResponseMap};

use crate::client::request_context::KeyInfo;
use crate::error::{VeniceError, VeniceResult};
use apache_avro::{Schema, to_avro_datum, types::Value as AvroValue};

/// Serialize a list of [`KeyInfo`] entries into a multi-get request body.
///
/// For each key, builds a `MultiGetRouterRequestKeyV1` Avro record with:
///   - `keyIndex`   — the position of the key within this route's list
///   - `keyBytes`   — the serialized key bytes from [`KeyInfo::get_serialized_key`]
///   - `partitionId`— the partition the key maps to from [`KeyInfo::get_partition_id`]
///
/// Records are concatenated as raw Avro binary datums (no object-container
/// framing) — matching Venice's wire format.
///
/// **Java method**: `private byte[] serializeMultiGetRequest(List<KeyInfo<K>> keyList)`
/// (`DispatchingAvroGenericStoreClient.java` lines 721–734)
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
    let mut buf = Vec::with_capacity(key_list.len() * 16);
    append_router_request_keys(&mut buf, schema, "MultiGetRouterRequestKeyV1", key_list)?;
    // Java: return MULTI_GET_REQUEST_SERIALIZER.serializeObjects(routerRequestKeys);
    Ok(buf)
}

/// Append one router request key record per key to `buf`.
///
/// `MultiGetRouterRequestKeyV1` and `ComputeRouterRequestKeyV1` have the same
/// fields in the same order (`keyIndex`, `keyBytes`, `partitionId`), so both
/// request bodies are built the same way; `record_name` only labels errors.
fn append_router_request_keys<K>(
    buf: &mut Vec<u8>,
    schema: &Schema,
    record_name: &str,
    key_list: &[KeyInfo<K>],
) -> VeniceResult<()> {
    for (i, key_info) in key_list.iter().enumerate() {
        // Java: MultiGetRouterRequestKeyV1 routerRequestKey = new MultiGetRouterRequestKeyV1();
        //       routerRequestKey.keyBytes = ByteBuffer.wrap(keyInfo.getSerializedKey());
        //       routerRequestKey.keyIndex = i;
        //       routerRequestKey.partitionId = keyInfo.getPartitionId();
        let record = AvroValue::Record(vec![
            (
                "keyIndex".to_string(),
                AvroValue::Int(i32::try_from(i).map_err(|_| {
                    VeniceError::SerializationError(format!(
                        "Key index {} exceeds i32::MAX in {}",
                        i, record_name
                    ))
                })?),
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
    let mut buf = Vec::with_capacity(compute_request_bytes.len() + key_list.len() * 16);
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
}
