//! Avro binary encoding and decoding without apache-avro's `Value` model, for
//! records whose layout is fixed.
//!
//! A batch-get or compute request body holds one small record per key, and its
//! response one record per value. Going through apache-avro costs about thirty
//! allocations per request record: three field-name `String`s, a copy of the
//! key, the record, and two schema resolutions that each build a hash map of
//! the schema's names. Java avoids that cost with avro-fastserde, which
//! generates a serializer per schema at runtime. Rust cannot generate code at
//! runtime, but these protocol schemas do not change, so their records are
//! written and read here directly.
//!
//! Callers take these paths only for a schema with exactly the protocol's
//! fields, and fall back to apache-avro for any other schema and for any input
//! [`Reader`] rejects, so results and error messages are apache-avro's.
//!
//! **Java equivalent**: the avro-fastserde serializers and deserializer that
//! `DispatchingAvroGenericStoreClient` gets from
//! `FastSerializerDeserializerFactory` for the two request key records and
//! `MultiGetResponseRecordV1`, and the hand-written
//! `ComputeResponseRecordV1ChunkedDeserializer` for compute responses.

use apache_avro::Schema;
use apache_avro::types::Value as AvroValue;

/// The type of one field of a fixed record layout.
#[derive(Debug, Clone, Copy)]
pub(crate) enum FieldType {
    Int,
    Bytes,
}

/// `MultiGetRouterRequestKeyV1` and `ComputeRouterRequestKeyV1`.
pub(crate) const ROUTER_REQUEST_KEY: &[(&str, FieldType)] = &[
    ("keyIndex", FieldType::Int),
    ("keyBytes", FieldType::Bytes),
    ("partitionId", FieldType::Int),
];

/// `MultiGetResponseRecordV1`.
pub(crate) const MULTI_GET_RESPONSE_RECORD: &[(&str, FieldType)] = &[
    ("keyIndex", FieldType::Int),
    ("value", FieldType::Bytes),
    ("schemaId", FieldType::Int),
];

/// `ComputeResponseRecordV1`.
pub(crate) const COMPUTE_RESPONSE_RECORD: &[(&str, FieldType)] =
    &[("keyIndex", FieldType::Int), ("value", FieldType::Bytes)];

/// Whether `schema` is a record with exactly these fields, in this order.
pub(crate) fn has_layout(schema: &Schema, layout: &[(&str, FieldType)]) -> bool {
    let Schema::Record(record) = schema else {
        return false;
    };
    record.fields.len() == layout.len()
        && record
            .fields
            .iter()
            .zip(layout)
            .all(|(field, (name, field_type))| {
                field.name == *name
                    && match field_type {
                        FieldType::Int => matches!(field.schema, Schema::Int),
                        FieldType::Bytes => matches!(field.schema, Schema::Bytes),
                    }
            })
}

/// Append an Avro `int` or `long`: zigzag, then a base-128 varint.
pub(crate) fn write_long(buf: &mut Vec<u8>, n: i64) {
    let mut z = ((n << 1) ^ (n >> 63)) as u64;
    while z > 0x7F {
        buf.push((z & 0x7F) as u8 | 0x80);
        z >>= 7;
    }
    buf.push(z as u8);
}

/// Append an Avro `bytes` or `string`: its length, then its bytes.
pub(crate) fn write_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
    write_long(buf, bytes.len() as i64);
    buf.extend_from_slice(bytes);
}

/// Encode a value whose type is exactly its primitive schema's, as
/// `apache_avro::to_avro_datum` would. `None` for any other pairing, including
/// those apache-avro accepts by promotion, such as an `Int` for a `"long"`.
pub(crate) fn encode_primitive(schema: &Schema, value: &AvroValue) -> Option<Vec<u8>> {
    match (schema, value) {
        (Schema::Int, AvroValue::Int(n)) => {
            let mut buf = Vec::with_capacity(5);
            write_long(&mut buf, i64::from(*n));
            Some(buf)
        }
        (Schema::Long, AvroValue::Long(n)) => {
            let mut buf = Vec::with_capacity(10);
            write_long(&mut buf, *n);
            Some(buf)
        }
        (Schema::String, AvroValue::String(s)) => {
            let mut buf = Vec::with_capacity(s.len() + 10);
            write_bytes(&mut buf, s.as_bytes());
            Some(buf)
        }
        _ => None,
    }
}

/// The largest `bytes` length apache-avro will decode.
pub(crate) fn max_bytes_len() -> usize {
    // apache-avro fixes its limit on the first call to `max_allocation_bytes`,
    // which its decoder makes with its 512 MiB default the first time it reads
    // a length, unless the application set a limit before that. Passing the
    // same default reads the limit in force without changing it.
    apache_avro::max_allocation_bytes(512 * 1024 * 1024)
}

/// Reads Avro `int`, `long` and `bytes` from a slice, accepting exactly what
/// apache-avro's decoder accepts. Every read returns `None` where apache-avro
/// would return an error.
pub(crate) struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    pub(crate) fn is_at_end(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    /// A zigzag varint of at most ten bytes. As in apache-avro, bits that do
    /// not fit in 64 are dropped rather than rejected.
    pub(crate) fn read_long(&mut self) -> Option<i64> {
        let mut z = 0u64;
        for group in 0..10 {
            let byte = *self.bytes.get(self.pos)?;
            self.pos += 1;
            z |= u64::from(byte & 0x7F) << (group * 7);
            if byte & 0x80 == 0 {
                return Some(if z & 1 == 0 {
                    (z >> 1) as i64
                } else {
                    !(z >> 1) as i64
                });
            }
        }
        None
    }

    pub(crate) fn read_int(&mut self) -> Option<i32> {
        i32::try_from(self.read_long()?).ok()
    }

    /// A length-prefixed byte string, borrowed from the input. The length must
    /// be non-negative, at most `max_len` and within the input.
    pub(crate) fn read_bytes(&mut self, max_len: usize) -> Option<&'a [u8]> {
        let len = usize::try_from(self.read_long()?).ok()?;
        if len > max_len {
            return None;
        }
        let end = self.pos.checked_add(len)?;
        let bytes = self.bytes.get(self.pos..end)?;
        self.pos = end;
        Some(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::{from_avro_datum, to_avro_datum};

    /// Every power of two, its neighbours and their negations: each varint
    /// length boundary for both widths.
    fn edge_longs() -> Vec<i64> {
        let mut values = vec![0, i64::MIN, i64::MAX];
        for bit in 0..63 {
            let p = 1i64 << bit;
            values.extend([p - 1, p, p + 1, -p, -p - 1, 1 - p]);
        }
        values
    }

    #[test]
    fn write_long_matches_apache_avro_for_every_length_boundary() {
        for n in edge_longs() {
            let mut buf = Vec::new();
            write_long(&mut buf, n);
            assert_eq!(
                buf,
                to_avro_datum(&Schema::Long, AvroValue::Long(n)).unwrap(),
                "long {n}"
            );
            if let Ok(i) = i32::try_from(n) {
                assert_eq!(
                    buf,
                    to_avro_datum(&Schema::Int, AvroValue::Int(i)).unwrap(),
                    "int {i}"
                );
            }
        }
    }

    /// The reader and apache-avro read the same value from `input`, and stop at
    /// the same byte, or both reject it.
    fn assert_reads_like_apache_avro(schema: &Schema, input: &[u8]) {
        let mut reader = Reader::new(input);
        let ours = match schema {
            Schema::Int => reader.read_int().map(i64::from),
            _ => reader.read_long(),
        }
        .map(|n| (n, reader.pos));
        let mut cursor = std::io::Cursor::new(input);
        let theirs = match from_avro_datum(schema, &mut cursor, None) {
            Ok(AvroValue::Int(n)) => Some((i64::from(n), cursor.position() as usize)),
            Ok(AvroValue::Long(n)) => Some((n, cursor.position() as usize)),
            Ok(other) => panic!("unexpected {other:?}"),
            Err(_) => None,
        };
        assert_eq!(ours, theirs, "{schema:?} {input:02x?}");
    }

    #[test]
    fn read_long_and_read_int_agree_with_apache_avro() {
        let mut inputs: Vec<Vec<u8>> = edge_longs()
            .into_iter()
            .map(|n| to_avro_datum(&Schema::Long, AvroValue::Long(n)).unwrap())
            .collect();
        inputs.extend([
            vec![],                               // nothing to read
            vec![0x80],                           // truncated
            vec![0xFF; 9],                        // truncated after nine continuation bytes
            [vec![0xFF; 9], vec![0x7F]].concat(), // ten bytes, bits past the 64th dropped
            vec![0xFF; 10],                       // continues past the tenth byte
            vec![0x80, 0x00],                     // zero in two bytes
            vec![0x80, 0x80, 0x80, 0x80, 0x10],   // 2^31: fits a long, not an int
        ]);
        for input in &inputs {
            for schema in [Schema::Int, Schema::Long] {
                assert_reads_like_apache_avro(&schema, input);
            }
        }
    }

    #[test]
    fn read_bytes_agrees_with_apache_avro() {
        let max = max_bytes_len();
        let len = |n: i64| to_avro_datum(&Schema::Long, AvroValue::Long(n)).unwrap();
        let cases: Vec<Vec<u8>> = vec![
            len(0),
            [len(3), vec![1, 2, 3]].concat(),
            [len(3), vec![1, 2]].concat(), // past the end
            len(-1),
            len(i64::MAX),
            len(max as i64 + 1), // over apache-avro's allocation limit
        ];
        for input in &cases {
            let mut reader = Reader::new(input);
            let ours = reader.read_bytes(max).map(<[u8]>::to_vec);
            let theirs = match from_avro_datum(&Schema::Bytes, &mut &input[..], None) {
                Ok(AvroValue::Bytes(b)) => Some(b),
                Ok(other) => panic!("unexpected {other:?}"),
                Err(_) => None,
            };
            assert_eq!(ours, theirs, "{input:02x?}");
        }
        assert_eq!(Reader::new(&[0x06, 1, 2, 3]).read_bytes(2), None);
    }

    #[test]
    fn has_layout_requires_the_exact_fields_in_order() {
        let protocol = crate::schema::load_multi_get_request_schema().unwrap();
        assert!(has_layout(&protocol, ROUTER_REQUEST_KEY));
        assert!(!has_layout(&protocol, MULTI_GET_RESPONSE_RECORD));
        assert!(!has_layout(&Schema::String, ROUTER_REQUEST_KEY));

        let variants = [
            // reordered
            r#"[{"name":"keyBytes","type":"bytes"},{"name":"keyIndex","type":"int"},{"name":"partitionId","type":"int"}]"#,
            // retyped
            r#"[{"name":"keyIndex","type":"long"},{"name":"keyBytes","type":"bytes"},{"name":"partitionId","type":"int"}]"#,
            // renamed
            r#"[{"name":"index","type":"int"},{"name":"keyBytes","type":"bytes"},{"name":"partitionId","type":"int"}]"#,
            // one field more
            r#"[{"name":"keyIndex","type":"int"},{"name":"keyBytes","type":"bytes"},{"name":"partitionId","type":"int"},{"name":"x","type":"int"}]"#,
        ];
        for fields in variants {
            let schema = Schema::parse_str(&format!(
                r#"{{"type":"record","name":"R","fields":{fields}}}"#
            ))
            .unwrap();
            assert!(!has_layout(&schema, ROUTER_REQUEST_KEY), "{fields}");
        }
    }
}
