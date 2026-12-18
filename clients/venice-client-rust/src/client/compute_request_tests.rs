use super::*;

fn op(kind: OperationKind, field: &str, param: &[f32], result_field: &str) -> Operation {
    Operation {
        kind,
        field: field.to_string(),
        param: param.to_vec(),
        result_field: result_field.to_string(),
    }
}

fn result_schema(
    value_schema: &str,
    projections: &[&str],
    operations: &[Operation],
) -> VeniceResult<Json> {
    result_schema_with_validation(value_schema, projections, true, operations)
}

fn result_schema_with_validation(
    value_schema: &str,
    projections: &[&str],
    validate_projections: bool,
    operations: &[Operation],
) -> VeniceResult<Json> {
    let value_schema = ValueSchema::parse(value_schema)?;
    let projections: Vec<String> = projections.iter().map(|p| p.to_string()).collect();
    build_result_schema(
        "my-store",
        &value_schema,
        &projections,
        validate_projections,
        &in_request_order(operations),
    )
}

/// The type the result schema gives each projected field, by name.
fn projected_types(schema: &Json) -> HashMap<String, Json> {
    schema["fields"]
        .as_array()
        .expect("fields")
        .iter()
        .map(|field| {
            (
                field["name"].as_str().expect("name").to_string(),
                field["type"].clone(),
            )
        })
        .collect()
}

const VECTORS: &str = r#"{"type":"record","name":"Value","namespace":"com.example","fields":[
    {"name":"name","type":{"type":"string","avro.java.string":"String"},"doc":"a name","default":"x"},
    {"name":"embedding","type":{"type":"array","items":"float"}},
    {"name":"nullable_embedding","type":["null",{"type":"array","items":"float"}]},
    {"name":"embedding_then_null","type":[{"type":"array","items":"float"},"null"]},
    {"name":"ints","type":{"type":"array","items":"int"}},
    {"name":"tags","type":{"type":"array","items":"string"}},
    {"name":"attributes","type":{"type":"map","values":"long"}},
    {"name":"nullable_tags","type":["null",{"type":"array","items":"string"}]},
    {"name":"score","type":"float"},
    {"name":"day","type":{"type":"int","logicalType":"date"}}
]}"#;

/// **Java**: `AvroComputeRequestBuilderV3.getResultSchema()` lists the projected fields, then the
/// dot product, cosine similarity and Hadamard product results, the error map, and the count
/// results, whatever order the request named them in.
#[test]
fn the_result_schema_lists_its_fields_in_javas_order() {
    let schema = result_schema(
        VECTORS,
        &["name", "day"],
        &[
            op(OperationKind::Count, "tags", &[], "tag_count"),
            op(
                OperationKind::HadamardProduct,
                "embedding",
                &[1.0],
                "product",
            ),
            op(OperationKind::DotProduct, "embedding", &[1.0], "dot"),
            op(
                OperationKind::CosineSimilarity,
                "embedding",
                &[1.0],
                "cosine",
            ),
            op(OperationKind::Count, "attributes", &[], "attribute_count"),
        ],
    )
    .expect("a valid request");

    assert_eq!(
        schema,
        json!({
            "type": "record",
            "name": "my_store_VeniceComputeResult",
            "fields": [
                {"name": "name", "type": {"type": "string", "avro.java.string": "String"}},
                {"name": "day", "type": {"type": "int", "logicalType": "date"}},
                {"name": "dot", "type": ["null", "float"]},
                {"name": "cosine", "type": ["null", "float"]},
                {"name": "product", "type": ["null", {"type": "array", "items": "float"}]},
                {"name": COMPUTATION_ERROR_MAP_FIELD, "type": {"type": "map", "values": "string"}},
                {"name": "tag_count", "type": ["null", "int"]},
                {"name": "attribute_count", "type": ["null", "int"]},
            ],
        })
    );
    Schema::parse_str(&schema.to_string()).expect("the result schema parses");
}

/// The server accepts a projected field only if its schema equals the value schema's, named types
/// by full name, so each named type is defined in full where the result schema first uses it,
/// whichever field defined it in the value schema, and referred to by full name after that.
#[test]
fn named_types_are_defined_where_the_result_schema_first_uses_them() {
    let value_schema = r#"{"type":"record","name":"Value","namespace":"com.example","fields":[
        {"name":"home","type":{"type":"record","name":"Address","fields":[
            {"name":"city","type":"string","default":"Paris","order":"descending"},
            {"name":"kind","type":{"type":"enum","name":"Kind","namespace":"com.other","symbols":["A","B"]}}]}},
        {"name":"work","type":"Address"},
        {"name":"kinds","type":{"type":"array","items":"com.other.Kind"}},
        {"name":"next","type":["null","Value"]}
    ]}"#;
    let address = json!({
        "type": "record",
        "name": "Address",
        "namespace": "com.example",
        "fields": [
            {"name": "city", "type": "string", "default": "Paris", "order": "descending"},
            {"name": "kind", "type": {
                "type": "enum", "name": "Kind", "namespace": "com.other", "symbols": ["A", "B"],
            }},
        ],
    });

    // `work` only refers to Address, which `home` defines in the value schema.
    let schema = result_schema(value_schema, &["work", "home", "kinds"], &[]).expect("valid");
    let types = projected_types(&schema);
    assert_eq!(types["work"], address);
    assert_eq!(types["home"], json!("com.example.Address"));
    assert_eq!(
        types["kinds"],
        json!({"type": "array", "items": "com.other.Kind"})
    );
    Schema::parse_str(&schema.to_string()).expect("the result schema parses");

    // A recursive type refers to itself by full name.
    let schema = result_schema(value_schema, &["next"], &[]).expect("valid");
    let next = &projected_types(&schema)["next"];
    assert_eq!(next[1]["name"], json!("Value"));
    assert_eq!(next[1]["namespace"], json!("com.example"));
    let fields = next[1]["fields"].as_array().expect("fields");
    assert_eq!(fields[0]["type"], address);
    assert_eq!(fields[1]["type"], json!("com.example.Address"));
    assert_eq!(fields[3]["type"], json!(["null", "com.example.Value"]));
    Schema::parse_str(&schema.to_string()).expect("the result schema parses");
}

/// **Java**: `Schema.Names.get(...)` resolves a name in the enclosing namespace first and then with
/// no namespace, a dotted name carries its own namespace, and an empty `"namespace"` means none.
#[test]
fn references_resolve_as_javas_parser_resolves_them() {
    let value_schema = r#"{"type":"record","name":"Value","namespace":"com.example","fields":[
        {"name":"plain","type":{"type":"record","name":"Plain","namespace":"","fields":[{"name":"a","type":"int"}]}},
        {"name":"same","type":"Plain"},
        {"name":"dotted","type":{"type":"fixed","name":"com.dotted.Hash","namespace":"ignored","size":2}},
        {"name":"hashes","type":{"type":"map","values":"com.dotted.Hash"}}
    ]}"#;

    let schema = result_schema(value_schema, &["same", "hashes", "plain"], &[]).expect("valid");
    let types = projected_types(&schema);
    assert_eq!(
        types["same"],
        json!({"type": "record", "name": "Plain", "namespace": "", "fields": [{"name": "a", "type": "int"}]})
    );
    assert_eq!(types["plain"], json!("Plain"));
    assert_eq!(
        types["hashes"],
        json!({"type": "map", "values": {"type": "fixed", "name": "Hash", "namespace": "com.dotted", "size": 2}})
    );
    Schema::parse_str(&schema.to_string()).expect("the result schema parses");
}

/// With projection field validation off, only projections are relaxed: an unknown projected field
/// is left out of the result schema, as Java leaves it out, and an operation is still checked.
#[test]
fn without_projection_validation_an_unknown_projected_field_is_left_out() {
    let schema = result_schema_with_validation(VECTORS, &["name", "missing"], false, &[])
        .expect("the result schema builds");
    let types = projected_types(&schema);
    assert!(types.contains_key("name"));
    assert!(!types.contains_key("missing"));

    let dot_product = op(OperationKind::DotProduct, "missing", &[1.0], "r");
    let error = result_schema_with_validation(VECTORS, &[], false, &[dot_product])
        .expect_err("operations are still checked");
    assert!(
        matches!(&error, VeniceError::SchemaError(m) if m == "Unknown DOT_PRODUCT field: missing"),
        "got {error:?}"
    );
}

/// Each check fails as Java's builder fails it, with its message.
#[test]
fn requests_that_do_not_fit_the_value_schema_fail_with_javas_messages() {
    use OperationKind::*;
    let cases: Vec<(&[&str], Vec<Operation>, &str)> = vec![
        (&["missing"], vec![], "Unknown project field: missing"),
        (
            &[],
            vec![op(DotProduct, "missing", &[1.0], "r")],
            "Unknown DOT_PRODUCT field: missing",
        ),
        (
            &[],
            vec![op(CosineSimilarity, "score", &[1.0], "r")],
            "COSINE_SIMILARITY field: score isn't an 'ARRAY' type. Got: FLOAT",
        ),
        (
            &[],
            vec![op(HadamardProduct, "ints", &[1.0], "r")],
            "HADAMARD_PRODUCT field: ints isn't an 'ARRAY' of 'FLOAT'",
        ),
        (
            &[],
            vec![op(DotProduct, "nullable_tags", &[1.0], "r")],
            "DOT_PRODUCT field: nullable_tags isn't an 'ARRAY' type. Got: UNION",
        ),
        (
            &[],
            vec![op(Count, "score", &[], "r")],
            "COUNT field: score isn't 'ARRAY' or 'MAP' type",
        ),
        (
            &[],
            vec![op(Count, "nullable_tags", &[], "r")],
            "COUNT field: nullable_tags isn't 'ARRAY' or 'MAP' type",
        ),
        (
            &[],
            vec![
                op(DotProduct, "embedding", &[1.0], "r"),
                op(Count, "tags", &[], "r"),
            ],
            "COUNT result field: r has been specified more than once",
        ),
        (
            &[],
            vec![op(DotProduct, "embedding", &[1.0], "score")],
            "DOT_PRODUCT result field: score collides with the fields defined in value schema",
        ),
        (
            &[],
            vec![op(
                DotProduct,
                "embedding",
                &[1.0],
                COMPUTATION_ERROR_MAP_FIELD,
            )],
            "Field name: __veniceComputationError__ is reserved, please choose a different name",
        ),
        (
            &[],
            vec![op(Count, "tags", &[], "tag-count")],
            "COUNT result field: tag-count isn't a legal Avro field name",
        ),
    ];
    for (projections, operations, message) in cases {
        let err = result_schema(VECTORS, projections, &operations)
            .expect_err(message)
            .to_string();
        assert!(err.contains(message), "expected {message:?}, got {err:?}");
    }

    // The nullable float arrays Java accepts, with null in either position.
    result_schema(
        VECTORS,
        &[],
        &[
            op(DotProduct, "nullable_embedding", &[1.0], "a"),
            op(CosineSimilarity, "embedding_then_null", &[1.0], "b"),
            op(Count, "attributes", &[], "c"),
        ],
    )
    .expect("nullable float arrays, arrays and maps are accepted");
}

/// **Java**: the builder refuses a value schema that is not a record, or that has a field named
/// like the error map.
#[test]
fn the_value_schema_has_to_be_a_record_without_the_error_map_field() {
    let err = result_schema(r#""string""#, &[], &[]).expect_err("not a record");
    assert!(
        err.to_string()
            .contains("Only value schema with 'RECORD' type is supported"),
        "{err}"
    );
    let err = result_schema(
        r#"{"type":"record","name":"V","fields":[{"name":"__veniceComputationError__","type":"int"}]}"#,
        &[],
        &[],
    )
    .expect_err("reserved field");
    assert!(
        err.to_string()
            .contains("Field name: __veniceComputationError__ is reserved"),
        "{err}"
    );
}

/// **Java**: `ComputeUtils.removeAvroIllegalCharacter(storeName) + "_VeniceComputeResult"`.
/// A result decodes into the types its logical types are stored as, as Java decodes it: a
/// 16-byte `uuid` string stays that string, where reading it as the 16 raw bytes of a UUID would
/// turn it into a different one, and a `uuid` fixed is read without a length prefix.
#[test]
fn a_result_decodes_into_the_types_its_logical_types_are_stored_as() {
    let value_schema = r#"{"type":"record","name":"Value","fields":[
        {"name":"id","type":{"type":"string","logicalType":"uuid"}},
        {"name":"raw_id","type":{"type":"fixed","name":"RawId","size":16,"logicalType":"uuid"}}]}"#;
    let json = result_schema(value_schema, &["id", "raw_id"], &[])
        .expect("the result schema builds")
        .to_string();
    // id: a 16-byte string; raw_id: 16 fixed bytes; the error map: empty.
    let mut bytes = vec![0x20];
    bytes.extend_from_slice(b"ABCDEFGHIJKLMNOP");
    bytes.extend(0..16u8);
    bytes.push(0x00);

    let result = ResultSchema::parse(Arc::new(value_schema.to_owned()), json)
        .expect("the result schema parses")
        .decode(&bytes)
        .expect("the result decodes");

    assert_eq!(result.get_string("id").unwrap(), "ABCDEFGHIJKLMNOP");
    assert_eq!(
        result.get("raw_id").unwrap(),
        &crate::client::compute_result::ComputeValue::Fixed((0..16).collect())
    );
}

#[test]
fn the_result_record_is_named_after_the_store() {
    assert_eq!(
        result_schema_name("Store_V2"),
        "Store_V2_VeniceComputeResult"
    );
    assert_eq!(
        result_schema_name("my-store.v2"),
        "my_store_v2_VeniceComputeResult"
    );
    // Java fails here, as an Avro name cannot start with a digit.
    assert_eq!(result_schema_name("1store"), "_1store_VeniceComputeResult");
}

/// The request decodes against `ComputeRequestV3` with each operation in the union branch its
/// `operationType` names, its vector, and the result schema text.
#[test]
fn the_request_encodes_as_compute_request_v3() {
    let operations = [
        op(OperationKind::Count, "tags", &[], "tag_count"),
        op(OperationKind::DotProduct, "embedding", &[0.5, -2.0], "dot"),
        op(
            OperationKind::HadamardProduct,
            "embedding",
            &[3.0],
            "product",
        ),
        op(
            OperationKind::CosineSimilarity,
            "embedding",
            &[1.5],
            "cosine",
        ),
    ];
    let bytes =
        encode_request(&in_request_order(&operations), r#"{"result":"schema"}"#).expect("encodes");

    let schemas = schema::compute_protocol_schemas().expect("schemas");
    let decoded = schema::decode_avro_checked(&schemas.request, &bytes).expect("decodes");
    let floats =
        |values: &[f32]| AvroValue::Array(values.iter().map(|&v| AvroValue::Float(v)).collect());
    let string = |s: &str| AvroValue::String(s.to_string());
    let operation = |wire_type: u32, fields: Vec<(&str, AvroValue)>| {
        AvroValue::Union(
            0,
            Box::new(AvroValue::Record(vec![
                (
                    "operationType".to_string(),
                    AvroValue::Int(wire_type as i32),
                ),
                (
                    "operation".to_string(),
                    AvroValue::Union(
                        wire_type,
                        Box::new(AvroValue::Record(
                            fields
                                .into_iter()
                                .map(|(name, value)| (name.to_string(), value))
                                .collect(),
                        )),
                    ),
                ),
            ])),
        )
    };
    let expected_operations = vec![
        operation(
            0,
            vec![
                ("field", string("embedding")),
                ("dotProductParam", floats(&[0.5, -2.0])),
                ("resultFieldName", string("dot")),
            ],
        ),
        operation(
            1,
            vec![
                ("field", string("embedding")),
                ("cosSimilarityParam", floats(&[1.5])),
                ("resultFieldName", string("cosine")),
            ],
        ),
        operation(
            2,
            vec![
                ("field", string("embedding")),
                ("hadamardProductParam", floats(&[3.0])),
                ("resultFieldName", string("product")),
            ],
        ),
        operation(
            3,
            vec![
                ("field", string("tags")),
                ("resultFieldName", string("tag_count")),
            ],
        ),
    ];
    assert_eq!(
        decoded,
        AvroValue::Record(vec![
            (
                "operations".to_string(),
                AvroValue::Array(expected_operations)
            ),
            (
                "resultSchemaStr".to_string(),
                string(r#"{"result":"schema"}"#)
            ),
        ])
    );
}
