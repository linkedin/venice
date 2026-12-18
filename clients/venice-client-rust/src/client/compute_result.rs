use std::collections::HashMap;

use crate::error::{VeniceError, VeniceResult};

/// Sentinel field name in Venice compute response records that carries per-field error messages.
#[doc(hidden)]
pub const COMPUTATION_ERROR_MAP_FIELD: &str = "__veniceComputationError__";

/// Crate-owned value enum that replaces `apache_avro::types::Value` in the
/// public API so callers are fully decoupled from the Avro library.
///
/// Covers every value a compute result can hold. A projected field keeps the type it has in
/// the value schema, so a result can carry any Avro value: a union arrives as the value of its
/// branch, and a logical type as the type it is stored as, as from Java, which applies no
/// logical-type conversion (`date` and `time-millis` as [`Int`](Self::Int), `time-micros` and the
/// timestamps as [`Long`](Self::Long), `decimal` as the [`Bytes`](Self::Bytes) or
/// [`Fixed`](Self::Fixed) of its unscaled value, `big-decimal` as its [`Bytes`](Self::Bytes),
/// `duration` as its 12 [`Fixed`](Self::Fixed) bytes, `uuid` as the [`String`](Self::String) or
/// 16-byte [`Fixed`](Self::Fixed) it is stored as).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ComputeValue {
    Null,
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Bool(bool),
    String(String),
    Bytes(Vec<u8>),
    Array(Vec<ComputeValue>),
    Map(HashMap<String, ComputeValue>),
    /// A record's fields, in schema order.
    Record(Vec<(String, ComputeValue)>),
    /// An enum's symbol.
    Enum(String),
    Fixed(Vec<u8>),
}

/// Wrapper around a single Venice compute response record.
///
/// Provides typed accessors that check the error map before returning values,
/// so callers get a clear `Err` when the server reports a computation error
/// for a particular field.
#[derive(Debug, Clone)]
pub struct ComputeResult {
    fields: HashMap<String, ComputeValue>,
    errors: HashMap<String, String>,
}

impl ComputeResult {
    /// Build a `ComputeResult` from the raw Avro record fields returned by Venice.
    ///
    /// Converts `AvroValue` → `ComputeValue` (unwrapping unions) so the Avro
    /// library does not leak into the public type. Extracts the
    /// `__veniceComputationError__` map (if present) into `errors`.
    #[doc(hidden)]
    pub fn from_avro_record(record: Vec<(String, apache_avro::types::Value)>) -> Self {
        use apache_avro::types::Value as AvroValue;

        let mut fields = HashMap::with_capacity(record.len());
        let mut errors = HashMap::new();

        for (name, value) in record {
            if name == COMPUTATION_ERROR_MAP_FIELD {
                let map_val = match &value {
                    AvroValue::Map(m) => Some(m),
                    AvroValue::Union(_, inner) => {
                        if let AvroValue::Map(m) = inner.as_ref() {
                            Some(m)
                        } else {
                            None
                        }
                    }
                    _ => None,
                };
                if let Some(map) = map_val {
                    for (k, v) in map {
                        if let AvroValue::String(s) = v {
                            errors.insert(k.clone(), s.clone());
                        }
                    }
                }
                continue;
            }
            fields.insert(name, from_avro(value));
        }

        Self { fields, errors }
    }

    /// Construct a `ComputeResult` from plain field values for use in mocks/tests.
    pub fn from_fields(fields: HashMap<String, ComputeValue>) -> Self {
        Self {
            fields,
            errors: HashMap::new(),
        }
    }

    // ---- error accessors ----

    /// All computation errors keyed by field name.
    pub fn computation_errors(&self) -> &HashMap<String, String> {
        &self.errors
    }

    /// Whether any field has a computation error.
    pub fn has_computation_error(&self) -> bool {
        !self.errors.is_empty()
    }

    /// All field values returned by the server, keyed by field name.
    ///
    /// This includes both projected fields (from `project()`) and operation
    /// result fields (from `dot_product`, `cosine_similarity`, etc.). The
    /// companion accessor [`computation_errors`](Self::computation_errors)
    /// reports any per-field errors.
    ///
    /// Use the typed accessors ([`get_float`](Self::get_float), etc.) when
    /// you know the expected type of a specific field — they validate the
    /// type and check for per-field errors. Use this method when you need
    /// to iterate the full result (e.g., when marshaling to a different
    /// type system, such as an FFI boundary).
    pub fn fields(&self) -> &HashMap<String, ComputeValue> {
        &self.fields
    }

    /// The value of `field`, or an error when the server reports a computation error for it.
    ///
    /// **Java equivalent**: `ComputeGenericRecord.get(String)`, which throws for a field in the
    /// error map.
    pub fn get(&self, field: &str) -> VeniceResult<&ComputeValue> {
        self.check_error(field)?;
        self.require_field(field)
    }

    // ---- typed accessors ----

    /// Extract an `f32`.
    pub fn get_float(&self, field: &str) -> VeniceResult<f32> {
        self.check_error(field)?;
        match self.require_field(field)? {
            ComputeValue::Float(f) => Ok(*f),
            ComputeValue::Null => Err(null_err(field)),
            other => Err(type_err(field, "float", other)),
        }
    }

    /// Extract an `f64`.
    pub fn get_double(&self, field: &str) -> VeniceResult<f64> {
        self.check_error(field)?;
        match self.require_field(field)? {
            ComputeValue::Double(d) => Ok(*d),
            ComputeValue::Null => Err(null_err(field)),
            other => Err(type_err(field, "double", other)),
        }
    }

    /// Extract an `i32`.
    pub fn get_int(&self, field: &str) -> VeniceResult<i32> {
        self.check_error(field)?;
        match self.require_field(field)? {
            ComputeValue::Int(i) => Ok(*i),
            ComputeValue::Null => Err(null_err(field)),
            other => Err(type_err(field, "int", other)),
        }
    }

    /// Extract an `i64`.
    pub fn get_long(&self, field: &str) -> VeniceResult<i64> {
        self.check_error(field)?;
        match self.require_field(field)? {
            ComputeValue::Long(l) => Ok(*l),
            ComputeValue::Null => Err(null_err(field)),
            other => Err(type_err(field, "long", other)),
        }
    }

    /// Extract a `String`.
    pub fn get_string(&self, field: &str) -> VeniceResult<String> {
        self.check_error(field)?;
        match self.require_field(field)? {
            ComputeValue::String(s) => Ok(s.clone()),
            ComputeValue::Null => Err(null_err(field)),
            other => Err(type_err(field, "string", other)),
        }
    }

    /// Extract a `Vec<f32>` from an array of floats.
    pub fn get_float_array(&self, field: &str) -> VeniceResult<Vec<f32>> {
        self.check_error(field)?;
        match self.require_field(field)? {
            ComputeValue::Array(items) => items
                .iter()
                .map(|v| match v {
                    ComputeValue::Float(f) => Ok(*f),
                    other => Err(type_err(field, "float array element", other)),
                })
                .collect(),
            ComputeValue::Null => Err(null_err(field)),
            other => Err(type_err(field, "float array", other)),
        }
    }

    // ---- internal helpers ----

    fn check_error(&self, field: &str) -> VeniceResult<()> {
        if let Some(msg) = self.errors.get(field) {
            return Err(VeniceError::ClientException(format!(
                "computation error for field '{field}': {msg}"
            )));
        }
        Ok(())
    }

    fn require_field(&self, field: &str) -> VeniceResult<&ComputeValue> {
        self.fields
            .get(field)
            .ok_or_else(|| VeniceError::ClientException(format!("field not found: {field}")))
    }
}

// ---------------------------------------------------------------------------
// AvroValue → ComputeValue conversion (crate-internal)
// ---------------------------------------------------------------------------

/// Convert an `AvroValue` to `ComputeValue`, unwrapping unions.
fn from_avro(value: apache_avro::types::Value) -> ComputeValue {
    use apache_avro::types::Value as AV;
    match value {
        AV::Null => ComputeValue::Null,
        AV::Boolean(b) => ComputeValue::Bool(b),
        AV::Int(i) => ComputeValue::Int(i),
        AV::Long(l) => ComputeValue::Long(l),
        AV::Float(f) => ComputeValue::Float(f),
        AV::Double(d) => ComputeValue::Double(d),
        AV::String(s) => ComputeValue::String(s),
        AV::Bytes(b) => ComputeValue::Bytes(b),
        AV::Array(arr) => ComputeValue::Array(arr.into_iter().map(from_avro).collect()),
        AV::Map(map) => {
            ComputeValue::Map(map.into_iter().map(|(k, v)| (k, from_avro(v))).collect())
        }
        AV::Record(fields) => {
            ComputeValue::Record(fields.into_iter().map(|(k, v)| (k, from_avro(v))).collect())
        }
        AV::Enum(_, symbol) => ComputeValue::Enum(symbol),
        AV::Fixed(_, bytes) => ComputeValue::Fixed(bytes),
        // Unwrap unions — the union index is not meaningful to callers.
        AV::Union(_, inner) => from_avro(*inner),
        // Logical types arrive as the Avro type underneath them.
        AV::Date(i) | AV::TimeMillis(i) => ComputeValue::Int(i),
        AV::TimeMicros(l)
        | AV::TimestampMillis(l)
        | AV::TimestampMicros(l)
        | AV::TimestampNanos(l)
        | AV::LocalTimestampMillis(l)
        | AV::LocalTimestampMicros(l)
        | AV::LocalTimestampNanos(l) => ComputeValue::Long(l),
        // The bytes a decoded decimal came from, so this cannot fail.
        AV::Decimal(d) => ComputeValue::Bytes(Vec::<u8>::try_from(d).unwrap_or_default()),
        AV::BigDecimal(d) => ComputeValue::String(d.to_string()),
        AV::Duration(d) => ComputeValue::Fixed(<[u8; 12]>::from(d).to_vec()),
        AV::Uuid(u) => ComputeValue::String(u.to_string()),
    }
}

fn type_err(field: &str, expected: &str, actual: &ComputeValue) -> VeniceError {
    VeniceError::ClientException(format!(
        "field '{field}': expected {expected}, got {actual:?}"
    ))
}

fn null_err(field: &str) -> VeniceError {
    VeniceError::ClientException(format!("field '{field}' is null"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::types::Value as AvroValue;

    fn make_record(pairs: Vec<(&str, AvroValue)>) -> Vec<(String, AvroValue)> {
        pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
    }

    #[test]
    fn test_fields_accessor_returns_all_values() {
        let mut fields = HashMap::new();
        fields.insert("dp_score".to_string(), ComputeValue::Float(0.87));
        fields.insert("tag_count".to_string(), ComputeValue::Int(42));
        fields.insert("label".to_string(), ComputeValue::String("hello".into()));

        let result = ComputeResult::from_fields(fields);
        let got = result.fields();

        assert_eq!(got.len(), 3);
        assert!(matches!(got.get("dp_score"), Some(ComputeValue::Float(_))));
        assert_eq!(got.get("tag_count"), Some(&ComputeValue::Int(42)));
        assert!(matches!(got.get("label"), Some(ComputeValue::String(_))));
    }

    #[test]
    fn test_fields_accessor_empty_when_no_fields() {
        let result = ComputeResult::from_fields(HashMap::new());
        assert!(result.fields().is_empty());
    }

    #[test]
    fn test_float_union() {
        let record = make_record(vec![(
            "score",
            AvroValue::Union(1, Box::new(AvroValue::Float(0.95))),
        )]);
        let result = ComputeResult::from_avro_record(record);
        assert!(!result.has_computation_error());
        let val = result.get_float("score").unwrap();
        assert!((val - 0.95).abs() < 1e-6);
    }

    #[test]
    fn test_null_union() {
        let record = make_record(vec![(
            "score",
            AvroValue::Union(0, Box::new(AvroValue::Null)),
        )]);
        let result = ComputeResult::from_avro_record(record);
        assert!(result.get_float("score").is_err());
    }

    #[test]
    fn test_missing_field() {
        let record = make_record(vec![("other", AvroValue::Int(1))]);
        let result = ComputeResult::from_avro_record(record);
        assert!(result.get_float("score").is_err());
        assert!(result.get_int("score").is_err());
    }

    #[test]
    fn test_int() {
        let record = make_record(vec![("count", AvroValue::Int(42))]);
        let result = ComputeResult::from_avro_record(record);
        assert_eq!(result.get_int("count").unwrap(), 42);
    }

    #[test]
    fn test_int_union() {
        let record = make_record(vec![(
            "count",
            AvroValue::Union(1, Box::new(AvroValue::Int(99))),
        )]);
        let result = ComputeResult::from_avro_record(record);
        assert_eq!(result.get_int("count").unwrap(), 99);
    }

    #[test]
    fn test_double() {
        let record = make_record(vec![("val", AvroValue::Double(1.234))]);
        let result = ComputeResult::from_avro_record(record);
        assert!((result.get_double("val").unwrap() - 1.234).abs() < 1e-10);
    }

    #[test]
    fn test_long() {
        let record = make_record(vec![("big", AvroValue::Long(9_999_999_999))]);
        let result = ComputeResult::from_avro_record(record);
        assert_eq!(result.get_long("big").unwrap(), 9_999_999_999);
    }

    #[test]
    fn test_float_array() {
        let arr = AvroValue::Array(vec![
            AvroValue::Float(1.0),
            AvroValue::Float(2.0),
            AvroValue::Float(3.0),
        ]);
        let record = make_record(vec![("embedding", arr)]);
        let result = ComputeResult::from_avro_record(record);
        assert_eq!(
            result.get_float_array("embedding").unwrap(),
            vec![1.0, 2.0, 3.0]
        );
    }

    #[test]
    fn test_float_array_union() {
        let arr = AvroValue::Union(
            1,
            Box::new(AvroValue::Array(vec![
                AvroValue::Float(4.0),
                AvroValue::Float(5.0),
            ])),
        );
        let record = make_record(vec![("embedding", arr)]);
        let result = ComputeResult::from_avro_record(record);
        assert_eq!(result.get_float_array("embedding").unwrap(), vec![4.0, 5.0]);
    }

    #[test]
    fn test_projected_field() {
        let record = make_record(vec![("name", AvroValue::String("hello".into()))]);
        let result = ComputeResult::from_avro_record(record);
        assert_eq!(result.get_string("name").unwrap(), "hello");
    }

    #[test]
    fn test_error_blocks_accessor() {
        let mut error_map = HashMap::new();
        error_map.insert(
            "score".to_string(),
            AvroValue::String("division by zero".into()),
        );

        let record = make_record(vec![
            ("score", AvroValue::Union(0, Box::new(AvroValue::Null))),
            (COMPUTATION_ERROR_MAP_FIELD, AvroValue::Map(error_map)),
        ]);
        let result = ComputeResult::from_avro_record(record);
        assert!(result.has_computation_error());
        assert!(result.computation_errors().contains_key("score"));

        let err = result.get_float("score").unwrap_err();
        assert!(err.to_string().contains("computation error"));
        assert!(err.to_string().contains("division by zero"));

        // get_int also blocked
        assert!(result.get_int("score").is_err());
    }

    #[test]
    fn test_empty_errors() {
        let record = make_record(vec![
            ("val", AvroValue::Float(1.0)),
            (COMPUTATION_ERROR_MAP_FIELD, AvroValue::Map(HashMap::new())),
        ]);
        let result = ComputeResult::from_avro_record(record);
        assert!(!result.has_computation_error());
        assert!(result.get_float("val").is_ok());
    }

    #[test]
    fn test_bare_float() {
        let record = make_record(vec![("x", AvroValue::Float(2.5))]);
        let result = ComputeResult::from_avro_record(record);
        assert!((result.get_float("x").unwrap() - 2.5).abs() < 1e-6);
    }

    #[test]
    fn test_from_fields() {
        let mut fields = HashMap::new();
        fields.insert("score".to_string(), ComputeValue::Float(0.5));
        fields.insert("count".to_string(), ComputeValue::Int(7));
        let result = ComputeResult::from_fields(fields);
        assert!((result.get_float("score").unwrap() - 0.5).abs() < 1e-6);
        assert_eq!(result.get_int("count").unwrap(), 7);
    }

    /// A projected field keeps its type, so record, enum, fixed and logical values come through
    /// whole instead of as debug strings.
    #[test]
    fn test_every_avro_value_converts_losslessly() {
        let decimal_bytes = vec![0x01, 0x02];
        let record = make_record(vec![
            (
                "nested",
                AvroValue::Record(vec![
                    ("a".to_string(), AvroValue::Int(1)),
                    (
                        "b".to_string(),
                        AvroValue::Union(1, Box::new(AvroValue::String("x".into()))),
                    ),
                ]),
            ),
            ("color", AvroValue::Enum(2, "BLUE".into())),
            ("md5", AvroValue::Fixed(2, vec![7, 8])),
            ("day", AvroValue::Date(19_000)),
            ("at", AvroValue::TimestampMillis(1_700_000_000_000)),
            (
                "amount",
                AvroValue::Decimal(apache_avro::Decimal::from(decimal_bytes.clone())),
            ),
            (
                "id",
                AvroValue::Uuid(
                    apache_avro::Uuid::parse_str("67e55044-10b1-426f-9247-bb680e5fe0c8").unwrap(),
                ),
            ),
        ]);

        let result = ComputeResult::from_avro_record(record);

        assert_eq!(
            result.get("nested").unwrap(),
            &ComputeValue::Record(vec![
                ("a".to_string(), ComputeValue::Int(1)),
                ("b".to_string(), ComputeValue::String("x".into())),
            ])
        );
        assert_eq!(
            result.get("color").unwrap(),
            &ComputeValue::Enum("BLUE".into())
        );
        assert_eq!(result.get("md5").unwrap(), &ComputeValue::Fixed(vec![7, 8]));
        assert_eq!(result.get("day").unwrap(), &ComputeValue::Int(19_000));
        assert_eq!(
            result.get("at").unwrap(),
            &ComputeValue::Long(1_700_000_000_000)
        );
        assert_eq!(
            result.get("amount").unwrap(),
            &ComputeValue::Bytes(decimal_bytes)
        );
        assert_eq!(
            result.get("id").unwrap(),
            &ComputeValue::String("67e55044-10b1-426f-9247-bb680e5fe0c8".into())
        );
    }

    /// **Java equivalent**: `ComputeGenericRecord.get(String)` throws for a field in the error
    /// map and returns the value otherwise.
    #[test]
    fn test_get_checks_the_error_map() {
        let record = make_record(vec![
            ("score", AvroValue::Union(0, Box::new(AvroValue::Null))),
            ("label", AvroValue::String("ok".into())),
            (
                COMPUTATION_ERROR_MAP_FIELD,
                AvroValue::Map(HashMap::from([(
                    "score".to_string(),
                    AvroValue::String("vector too short".into()),
                )])),
            ),
        ]);
        let result = ComputeResult::from_avro_record(record);

        let err = result.get("score").unwrap_err();
        assert!(err.to_string().contains("vector too short"), "{err}");
        assert_eq!(
            result.get("label").unwrap(),
            &ComputeValue::String("ok".into())
        );
        assert!(result.get("missing").is_err());
    }

    #[test]
    fn test_error_map_union_wrapping() {
        let mut error_map = HashMap::new();
        error_map.insert("f1".to_string(), AvroValue::String("oops".into()));
        let record = make_record(vec![(
            COMPUTATION_ERROR_MAP_FIELD,
            AvroValue::Union(1, Box::new(AvroValue::Map(error_map))),
        )]);
        let result = ComputeResult::from_avro_record(record);
        assert!(result.has_computation_error());
        assert_eq!(result.computation_errors().get("f1").unwrap(), "oops");
    }
}
