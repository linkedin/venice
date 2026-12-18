//! Read compute: projections and vector operations that run on the Venice servers.
//!
//! [`AvroFastClient::compute`] starts a [`ComputeRequestBuilder`]. The builder names the value
//! fields to return and the operations to run on them. Executing it builds the result schema from
//! the store's latest value schema, checks the request as Java's builder does, sends it, and decodes
//! each key's result into a [`ComputeResult`].
//!
//! **Java equivalent**: `AvroComputeRequestBuilderV3` and `AbstractAvroComputeRequestBuilder`.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use apache_avro::Schema;
use apache_avro::types::Value as AvroValue;
use dashmap::DashMap;
use serde_json::{Map, Value as Json, json};

use crate::client::avro_fast_client::AvroFastClient;
use crate::client::compute_result::{COMPUTATION_ERROR_MAP_FIELD, ComputeResult};
use crate::client::internal::types::ValueRead;
use crate::client::types::{ResponseMap, StreamingHandle, VeniceKeyBound};
use crate::error::{VeniceError, VeniceResult};
use crate::schema;
use crate::transport::RequestExtension;

/// A read compute request against one store: the value fields to return and the operations to run
/// on the servers. Start one with [`AvroFastClient::compute`].
///
/// [`project`](Self::project) returns value fields as they are stored. The operations read a field
/// of the value and write their result into a new field of the result:
/// [`dot_product`](Self::dot_product) and [`cosine_similarity`](Self::cosine_similarity) a float,
/// [`hadamard_product`](Self::hadamard_product) an array of floats, and [`count`](Self::count) an
/// int. A result field holds null when the value's field is null, and when the server cannot
/// compute it, [`ComputeResult::get`] and the typed accessors return the server's error for that
/// field.
///
/// The request is checked against, and its result schema built from, the store's latest value
/// schema when it is executed, as Java's builder does: every field it reads has to exist, a vector
/// operation needs an array of floats or a nullable one, a count needs an array or a map, and a
/// result field needs a name of its own. A request that fails the check fails with
/// [`VeniceError::SchemaError`] before anything is sent. The result schema is built once per value
/// schema and request shape, and reused.
///
/// A builder can be executed any number of times, and cloned to vary a request.
///
/// # Example
///
/// ```no_run
/// use std::collections::HashSet;
/// use venice_client::client::{AvroFastClient, VeniceKey};
/// use venice_client::transport::NoContext;
///
/// # async fn example(client: &AvroFastClient) -> venice_client::VeniceResult<()> {
/// let keys: HashSet<_> = ["member1", "member2"]
///     .into_iter()
///     .map(|key| VeniceKey::new(key.to_string()))
///     .collect();
/// let results = client
///     .compute()
///     .project(["name"])
///     .dot_product("embedding", vec![0.1, 0.2, 0.3], "score")
///     .execute(keys, &NoContext)
///     .await?;
/// for (key, result) in &results {
///     println!("{}: {} {}", key.inner(), result.get_string("name")?, result.get_float("score")?);
/// }
/// # Ok(())
/// # }
/// ```
///
/// **Java equivalent**: `ComputeRequestBuilder`, from `AvroGenericReadComputeStoreClient.compute()`
#[derive(Clone)]
#[must_use = "a compute request does nothing until it is executed"]
pub struct ComputeRequestBuilder<'a> {
    client: &'a AvroFastClient,
    projections: Vec<String>,
    operations: Vec<Operation>,
}

impl fmt::Debug for ComputeRequestBuilder<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeRequestBuilder")
            .field("store_name", &self.client.store_name())
            .field("projections", &self.projections)
            .field("operations", &self.operations)
            .finish()
    }
}

impl<'a> ComputeRequestBuilder<'a> {
    pub(crate) fn new(client: &'a AvroFastClient) -> Self {
        Self {
            client,
            projections: Vec::new(),
            operations: Vec::new(),
        }
    }

    /// Return these value fields with each result, as they are stored. A field named more than
    /// once is returned once. A field the store's latest value schema does not have fails the
    /// request, unless projection field validation is turned off in the client config
    /// ([`projection_field_validation_enabled`](crate::config::ClientConfigBuilder::projection_field_validation_enabled)),
    /// in which case the field is left out of the request and its results.
    ///
    /// **Java equivalent**: `ComputeRequestBuilder.project(String...)`
    pub fn project<I, S>(mut self, fields: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for field in fields {
            let field = field.into();
            if !self.projections.contains(&field) {
                self.projections.push(field);
            }
        }
        self
    }

    /// Compute the dot product of `field`, an array of floats, with `param`, into `result_field`, a
    /// float.
    ///
    /// **Java equivalent**: `ComputeRequestBuilder.dotProduct(...)`
    pub fn dot_product(
        self,
        field: impl Into<String>,
        param: impl Into<Vec<f32>>,
        result_field: impl Into<String>,
    ) -> Self {
        self.operation(OperationKind::DotProduct, field, param.into(), result_field)
    }

    /// Compute the cosine similarity of `field`, an array of floats, and `param`, into
    /// `result_field`, a float.
    ///
    /// **Java equivalent**: `ComputeRequestBuilder.cosineSimilarity(...)`
    pub fn cosine_similarity(
        self,
        field: impl Into<String>,
        param: impl Into<Vec<f32>>,
        result_field: impl Into<String>,
    ) -> Self {
        self.operation(
            OperationKind::CosineSimilarity,
            field,
            param.into(),
            result_field,
        )
    }

    /// Multiply `field`, an array of floats, by `param` element by element, into `result_field`, an
    /// array of floats.
    ///
    /// **Java equivalent**: `ComputeRequestBuilder.hadamardProduct(...)`
    pub fn hadamard_product(
        self,
        field: impl Into<String>,
        param: impl Into<Vec<f32>>,
        result_field: impl Into<String>,
    ) -> Self {
        self.operation(
            OperationKind::HadamardProduct,
            field,
            param.into(),
            result_field,
        )
    }

    /// Count the elements of `field`, an array or a map, into `result_field`, an int.
    ///
    /// **Java equivalent**: `ComputeRequestBuilder.count(...)`
    pub fn count(self, field: impl Into<String>, result_field: impl Into<String>) -> Self {
        self.operation(OperationKind::Count, field, Vec::new(), result_field)
    }

    fn operation(
        mut self,
        kind: OperationKind,
        field: impl Into<String>,
        param: Vec<f32>,
        result_field: impl Into<String>,
    ) -> Self {
        self.operations.push(Operation {
            kind,
            field: field.into(),
            param,
            result_field: result_field.into(),
        });
        self
    }

    /// Run the request for `keys` and return the result of each key the store has.
    ///
    /// Partial success is NOT allowed: if any route fails, the call fails. Uses the retry client
    /// when long-tail retry is enabled.
    ///
    /// Each result is decoded inside the route that fetched it, as in Java: a result that does not
    /// decode fails its route, and its keys are retried when long-tail retry is enabled.
    ///
    /// # Errors
    /// * [`VeniceError::SchemaError`] — the request does not fit the store's latest value schema
    /// * [`VeniceError::DeserializationError`] — a result does not decode against the result schema
    /// * [`VeniceError::RateExceeded`] — the store is over its read quota, or the store-level load
    ///   controller shed the request before sending it
    /// * any routing or transport failure, as for [`AvroFastClient::batch_get`]
    ///
    /// **Java equivalent**: `ComputeRequestBuilder.execute(Set<K>)`
    pub async fn execute<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, ComputeResult>> {
        self.prepare()?.execute(keys, ctx).await
    }

    /// Run the request for `keys`, delivering each key's result on the receiver as its route
    /// completes. A key the store does not have arrives with `None`.
    ///
    /// Partial success IS allowed, as for
    /// [`AvroFastClient::stream_batch_get_entities_with_receiver`], so a failed route leaves its
    /// keys without an item, also when the server reports an error in its response; compare the
    /// keys that arrived with the keys you asked for. A route the servers reject for read quota,
    /// or a request the store-level load controller sheds, arrives as a single
    /// [`VeniceError::RateExceeded`] item.
    ///
    /// Results are decoded inside their route, as in Java: a result that does not decode fails its
    /// route like any other route failure. The results decoded before it still arrive, and with
    /// long-tail retry enabled the route's other keys are asked for again.
    ///
    /// **Java equivalent**: `ComputeRequestBuilder.streamingExecute(Set<K>, StreamingCallback)`
    pub async fn streaming_execute_with_receiver<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, ComputeResult>> {
        self.prepare()?
            .streaming_execute_with_receiver(keys, ctx)
            .await
    }

    /// [`streaming_execute_with_receiver`](Self::streaming_execute_with_receiver), collected into a
    /// [`ResponseMap`]: the results found, the keys the store does not have, and whether every key
    /// got an answer, which is false when a failed route left keys without one. As in Java, a
    /// failed route does not fail the call, a read-quota rejection or an error the server reports
    /// in its response included; a request the store-level load controller sheds does.
    ///
    /// **Java equivalent**: `ComputeRequestBuilder.streamingExecute(Set<K>)`
    pub async fn streaming_execute<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<ResponseMap<K, ComputeResult>> {
        self.prepare()?.streaming_execute(keys, ctx).await
    }

    /// Validate and encode a request against the current value schema, without sending it.
    ///
    /// Use the returned request when the caller needs its source and result schemas. A
    /// subsequent metadata refresh does not change those schemas or the encoded request.
    ///
    /// # Errors
    ///
    /// Returns an error when the client is not ready or the request does not fit the store's
    /// current value schema.
    pub fn prepare(&self) -> VeniceResult<PreparedComputeRequest<'a>> {
        // Java builds the request from the schema its metadata holds, so a client that has not
        // started fails here as any read does.
        self.client.store_client().verify_metadata_initialized()?;
        let metadata = self.client.metadata();
        let value_schema_id = metadata.get_latest_value_schema_id();

        let operations = in_request_order(&self.operations);
        let key = ResultSchemaKey {
            value_schema_id,
            projections: self.projections.clone(),
            operations: operations
                .iter()
                .map(|op| (op.kind, op.field.clone(), op.result_field.clone()))
                .collect(),
        };
        let result_schema = self.client.compute_result_schemas().get_or_build(key, || {
            let source_schema =
                metadata
                    .get_value_schema_str(value_schema_id)
                    .ok_or_else(|| {
                        VeniceError::SchemaError(format!(
                            "Invalid value schema ID: {value_schema_id}"
                        ))
                    })?;
            let value_schema = ValueSchema::parse(&source_schema)?;
            let json = build_result_schema(
                self.client.store_name(),
                &value_schema,
                &self.projections,
                self.client.projection_field_validation_enabled(),
                &operations,
            )?
            .to_string();
            ResultSchema::parse(source_schema, json).map_err(|e| {
                VeniceError::SchemaError(format!(
                    "the compute result schema does not parse: {e} (value schema id \
                     {value_schema_id})"
                ))
            })
        })?;
        let request = encode_request(&operations, &result_schema.json)?;
        Ok(PreparedComputeRequest {
            client: self.client,
            value_schema_id,
            result_schema,
            request,
        })
    }
}

/// A compute operation's type.
///
/// **Java equivalent**: `ComputeOperationType`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum OperationKind {
    DotProduct,
    CosineSimilarity,
    HadamardProduct,
    Count,
}

impl OperationKind {
    /// The `operationType` on the wire, which is also the operation's branch of the `operation`
    /// union in `ComputeRequestV3`.
    fn wire_type(self) -> i32 {
        match self {
            Self::DotProduct => 0,
            Self::CosineSimilarity => 1,
            Self::HadamardProduct => 2,
            Self::Count => 3,
        }
    }

    /// The name Java's checks use in their messages.
    fn java_name(self) -> &'static str {
        match self {
            Self::DotProduct => "DOT_PRODUCT",
            Self::CosineSimilarity => "COSINE_SIMILARITY",
            Self::HadamardProduct => "HADAMARD_PRODUCT",
            Self::Count => "COUNT",
        }
    }

    /// The field of the operation's record that carries its vector. A count takes none.
    fn param_field(self) -> Option<&'static str> {
        match self {
            Self::DotProduct => Some("dotProductParam"),
            Self::CosineSimilarity => Some("cosSimilarityParam"),
            Self::HadamardProduct => Some("hadamardProductParam"),
            Self::Count => None,
        }
    }

    /// The type of the result field the operation writes.
    fn result_type(self) -> Json {
        match self {
            Self::DotProduct | Self::CosineSimilarity => json!(["null", "float"]),
            Self::HadamardProduct => json!(["null", {"type": "array", "items": "float"}]),
            Self::Count => json!(["null", "int"]),
        }
    }
}

#[derive(Debug, Clone)]
struct Operation {
    kind: OperationKind,
    field: String,
    /// Empty for a count.
    param: Vec<f32>,
    result_field: String,
}

/// The operations grouped by type, dot products first and counts last, keeping the order within
/// each type. Java groups them so, both in the request and in the result schema.
fn in_request_order(operations: &[Operation]) -> Vec<&Operation> {
    let mut operations: Vec<&Operation> = operations.iter().collect();
    operations.sort_by_key(|operation| operation.kind.wire_type());
    operations
}

/// A read compute request ready to send, with the schemas used to prepare it.
///
/// Created by [`ComputeRequestBuilder::prepare`]. The schemas belong to the request, not
/// to each result, and remain the same even if the client's metadata refreshes.
#[must_use = "a prepared compute request does nothing until it is executed"]
pub struct PreparedComputeRequest<'a> {
    client: &'a AvroFastClient,
    value_schema_id: i32,
    result_schema: Arc<ResultSchema>,
    /// The encoded `ComputeRequestV3`.
    request: Vec<u8>,
}

impl PreparedComputeRequest<'_> {
    /// The ID of the value schema the request was built against.
    pub fn value_schema_id(&self) -> i32 {
        self.value_schema_id
    }

    /// The Avro JSON of the source value schema used to prepare the request.
    pub fn source_value_schema(&self) -> &str {
        &self.result_schema.source_json
    }

    /// The Avro JSON of the result schema sent to the server.
    pub fn result_schema(&self) -> &str {
        &self.result_schema.json
    }

    /// Send the prepared request, with the strict result handling of
    /// [`ComputeRequestBuilder::execute`].
    pub async fn execute<K: VeniceKeyBound>(
        self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, ComputeResult>> {
        self.client
            .compute_read(
                keys,
                self.request,
                self.value_schema_id,
                0,
                ctx,
                self.result_schema.read(),
            )
            .await
    }

    /// Send the prepared request, with the streaming result handling of
    /// [`ComputeRequestBuilder::streaming_execute_with_receiver`].
    pub async fn streaming_execute_with_receiver<K: VeniceKeyBound>(
        self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, ComputeResult>> {
        self.client
            .stream_compute_read(
                keys,
                self.request,
                self.value_schema_id,
                0,
                ctx,
                self.result_schema.read(),
            )
            .await
    }

    /// Send and collect the prepared request, as in [`ComputeRequestBuilder::streaming_execute`].
    pub async fn streaming_execute<K: VeniceKeyBound>(
        self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<ResponseMap<K, ComputeResult>> {
        self.client
            .collect_compute_read(
                keys,
                self.request,
                self.value_schema_id,
                0,
                ctx,
                self.result_schema.read(),
            )
            .await
    }
}

/// A compute result schema, parsed, and as the JSON text the request carries.
#[derive(Debug)]
pub(crate) struct ResultSchema {
    /// What results are decoded with: the schema without its logical types.
    schema: Schema,
    source_json: Arc<String>,
    json: String,
}

impl ResultSchema {
    /// Parse the JSON text a request carries. Results are decoded without its logical types, so
    /// a projected field comes back as the type it is stored as (see
    /// [`schema::parse_without_logical_types`]).
    ///
    /// **Java**: `DispatchingAvroGenericStoreClient.getComputeResultRecordDeserializer`, which
    /// decodes with fast-avro's generic deserializer, as values are.
    fn parse(source_json: Arc<String>, json: String) -> Result<Self, String> {
        let schema = schema::parse_without_logical_types(&json)?;
        Ok(Self {
            schema,
            source_json,
            json,
        })
    }

    /// A read that decodes each result inside its route.
    fn read(self: &Arc<Self>) -> ValueRead<Vec<u8>, ComputeResult> {
        let result_schema = Arc::clone(self);
        Arc::new(move |bytes: Vec<u8>| result_schema.decode(&bytes))
    }

    /// Decode one key's result.
    fn decode(&self, bytes: &[u8]) -> VeniceResult<ComputeResult> {
        match schema::decode_avro_checked(&self.schema, bytes)? {
            AvroValue::Record(fields) => Ok(ComputeResult::from_avro_record(fields)),
            other => Err(VeniceError::DeserializationError(format!(
                "a compute result decoded to {other:?}, not a record"
            ))),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ResultSchemaKey {
    value_schema_id: i32,
    projections: Vec<String>,
    /// Type, value field and result field of each operation, in request order.
    operations: Vec<(OperationKind, String, String)>,
}

/// The result schemas a client has built, by value schema id and the names in the request.
///
/// **Java**: `AbstractAvroComputeRequestBuilder.RESULT_SCHEMA_CACHE`, which Java keys by the names
/// in the request alone. Keying by the value schema id as well means a new schema version gets a
/// result schema built, and the request checked, against it.
#[derive(Default)]
pub(crate) struct ResultSchemaCache(DashMap<ResultSchemaKey, Arc<ResultSchema>>);

impl ResultSchemaCache {
    fn get_or_build(
        &self,
        key: ResultSchemaKey,
        build: impl FnOnce() -> VeniceResult<ResultSchema>,
    ) -> VeniceResult<Arc<ResultSchema>> {
        if let Some(found) = self.0.get(&key) {
            return Ok(Arc::clone(found.value()));
        }
        let built = Arc::new(build()?);
        Ok(Arc::clone(self.0.entry(key).or_insert(built).value()))
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
}

/// Encode a `ComputeRequestV3` carrying `operations` and the result schema.
///
/// **Java equivalent**: `ComputeRequestWrapper.serialize()`
fn encode_request(operations: &[&Operation], result_schema: &str) -> VeniceResult<Vec<u8>> {
    let schemas = schema::compute_protocol_schemas()?;
    let operations = operations
        .iter()
        .map(|op| {
            let mut fields = vec![("field".to_string(), AvroValue::String(op.field.clone()))];
            if let Some(param_field) = op.kind.param_field() {
                let param = op.param.iter().map(|&v| AvroValue::Float(v)).collect();
                fields.push((param_field.to_string(), AvroValue::Array(param)));
            }
            fields.push((
                "resultFieldName".to_string(),
                AvroValue::String(op.result_field.clone()),
            ));
            let wire_type = op.kind.wire_type();
            // The array's items are a union whose only branch is `ComputeOperation`.
            AvroValue::Union(
                0,
                Box::new(AvroValue::Record(vec![
                    ("operationType".to_string(), AvroValue::Int(wire_type)),
                    (
                        "operation".to_string(),
                        AvroValue::Union(wire_type as u32, Box::new(AvroValue::Record(fields))),
                    ),
                ])),
            )
        })
        .collect();
    let request = AvroValue::Record(vec![
        ("operations".to_string(), AvroValue::Array(operations)),
        (
            "resultSchemaStr".to_string(),
            AvroValue::String(result_schema.to_string()),
        ),
    ]);
    apache_avro::to_avro_datum(&schemas.request, request).map_err(|e| {
        VeniceError::SerializationError(format!("Failed to encode the compute request: {e}"))
    })
}

/// Check the request against the value schema and build the result schema, as Java's
/// `AvroComputeRequestBuilderV3.getResultSchema()` does: the projected fields as the value schema
/// defines them, then the dot product, cosine similarity and Hadamard product results, the
/// computation error map, and the count results. Without `validate_projections`, a projected
/// field the value schema does not have is left out rather than failing the request, as Java's
/// `getCommonResultFields` leaves it out when `projectionFieldValidation` is off.
fn build_result_schema(
    store_name: &str,
    value_schema: &ValueSchema,
    projections: &[String],
    validate_projections: bool,
    operations: &[&Operation],
) -> VeniceResult<Json> {
    if value_schema.field(COMPUTATION_ERROR_MAP_FIELD).is_some() {
        return Err(VeniceError::SchemaError(format!(
            "Field name: {COMPUTATION_ERROR_MAP_FIELD} is reserved, please don't use it in value \
             schema"
        )));
    }
    let mut projected = Vec::with_capacity(projections.len());
    for projection in projections {
        match value_schema.field(projection) {
            Some(field_type) => projected.push((projection, field_type)),
            None if validate_projections => {
                return Err(VeniceError::SchemaError(format!(
                    "Unknown project field: {projection}"
                )));
            }
            None => {}
        }
    }
    let mut result_fields = HashSet::new();
    for op in operations {
        check_operation(value_schema, op, &mut result_fields)?;
    }

    // The server checks that each projected field has exactly the schema the value schema gives
    // it, so the field types are copied from the value schema text, properties and all, with each
    // named type defined where the result schema first uses it.
    let mut emitted = HashSet::new();
    let mut fields = Vec::new();
    for (name, field_type) in projected {
        fields.push(json!({"name": name, "type": value_schema.emit(field_type, &mut emitted)}));
    }
    let result_field =
        |op: &&Operation| json!({"name": op.result_field, "type": op.kind.result_type()});
    let (counts, vector_operations): (Vec<&&Operation>, Vec<&&Operation>) = operations
        .iter()
        .partition(|op| op.kind == OperationKind::Count);
    fields.extend(vector_operations.into_iter().map(result_field));
    fields.push(json!({
        "name": COMPUTATION_ERROR_MAP_FIELD,
        "type": {"type": "map", "values": "string"},
    }));
    fields.extend(counts.into_iter().map(result_field));
    Ok(json!({
        "type": "record",
        "name": result_schema_name(store_name),
        "fields": fields,
    }))
}

/// **Java equivalent**: `AbstractAvroComputeRequestBuilder.checkComputeFieldValidity(...)`, with
/// Java's messages, plus a check that the result field name is a legal Avro name, where Java
/// fails building the schema instead.
fn check_operation(
    value_schema: &ValueSchema,
    op: &Operation,
    result_fields: &mut HashSet<String>,
) -> VeniceResult<()> {
    let kind = op.kind.java_name();
    let (field, result_field) = (&op.field, &op.result_field);
    let field_type = value_schema
        .field(field)
        .ok_or_else(|| VeniceError::SchemaError(format!("Unknown {kind} field: {field}")))?;
    let type_kind = value_schema.kind(field_type);
    if op.kind == OperationKind::Count {
        if !matches!(type_kind, TypeKind::Array(_) | TypeKind::Map) {
            return Err(VeniceError::SchemaError(format!(
                "{kind} field: {field} isn't 'ARRAY' or 'MAP' type"
            )));
        }
    } else if let TypeKind::Array(items) = type_kind {
        if !value_schema.is_float(items) {
            return Err(VeniceError::SchemaError(format!(
                "{kind} field: {field} isn't an 'ARRAY' of 'FLOAT'"
            )));
        }
    } else if !value_schema.is_nullable_float_array(field_type) {
        return Err(VeniceError::SchemaError(format!(
            "{kind} field: {field} isn't an 'ARRAY' type. Got: {}",
            type_kind.java_name()
        )));
    }
    if result_fields.contains(result_field) {
        return Err(VeniceError::SchemaError(format!(
            "{kind} result field: {result_field} has been specified more than once"
        )));
    }
    if value_schema.field(result_field).is_some() {
        return Err(VeniceError::SchemaError(format!(
            "{kind} result field: {result_field} collides with the fields defined in value schema"
        )));
    }
    if result_field == COMPUTATION_ERROR_MAP_FIELD {
        return Err(VeniceError::SchemaError(format!(
            "Field name: {result_field} is reserved, please choose a different name to store the \
             computed result"
        )));
    }
    if !is_avro_name(result_field) {
        return Err(VeniceError::SchemaError(format!(
            "{kind} result field: {result_field} isn't a legal Avro field name"
        )));
    }
    result_fields.insert(result_field.clone());
    Ok(())
}

/// **Java equivalent**: `ComputeUtils.removeAvroIllegalCharacter(storeName) +
/// "_VeniceComputeResult"`. A store name that starts with a digit also gets a leading `_`, since
/// an Avro name cannot start with one; Java fails on such a store instead.
fn result_schema_name(store_name: &str) -> String {
    let sanitized: String = store_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let name = format!("{sanitized}_VeniceComputeResult");
    if name.starts_with(|c: char| c.is_ascii_digit()) {
        format!("_{name}")
    } else {
        name
    }
}

/// Whether `name` is a legal Avro name: `[A-Za-z_][A-Za-z0-9_]*`.
fn is_avro_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

const PRIMITIVE_TYPES: [&str; 8] = [
    "null", "boolean", "int", "long", "float", "double", "bytes", "string",
];

fn is_primitive(name: &str) -> bool {
    PRIMITIVE_TYPES.contains(&name)
}

/// A store's value schema, with each named type pulled out by its full name.
///
/// In [`types`](Self::types) and in the field types, every named type is referred to by its full
/// name, and each definition carries its own name and namespace, so a type can be defined
/// wherever the result schema first uses it, whichever field defined it in the value schema.
struct ValueSchema {
    /// Named type definitions by full name.
    types: HashMap<String, Map<String, Json>>,
    /// The value record's fields, name and type, in order.
    fields: Vec<(String, Json)>,
}

impl ValueSchema {
    fn parse(text: &str) -> VeniceResult<Self> {
        let root: Json = serde_json::from_str(text)
            .map_err(|e| VeniceError::SchemaError(format!("value schema is not JSON: {e}")))?;
        let mut types = HashMap::new();
        let root = flatten(&root, None, &mut types)?;
        let record = root
            .as_str()
            .and_then(|name| types.get(name))
            .filter(|definition| {
                matches!(
                    definition.get("type").and_then(Json::as_str),
                    Some("record" | "error")
                )
            })
            .ok_or_else(|| {
                VeniceError::SchemaError(
                    "Only value schema with 'RECORD' type is supported".to_string(),
                )
            })?;
        let fields = record
            .get("fields")
            .and_then(Json::as_array)
            .into_iter()
            .flatten()
            .filter_map(|field| {
                let name = field.get("name")?.as_str()?;
                Some((name.to_string(), field.get("type")?.clone()))
            })
            .collect();
        Ok(Self { types, fields })
    }

    fn field(&self, name: &str) -> Option<&Json> {
        self.fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, field_type)| field_type)
    }

    fn kind<'s>(&'s self, schema: &'s Json) -> TypeKind<'s> {
        match schema {
            Json::String(name) if is_primitive(name) => TypeKind::Primitive(name),
            Json::String(name) => TypeKind::Named(
                self.types
                    .get(name)
                    .and_then(|definition| definition.get("type"))
                    .and_then(Json::as_str)
                    .unwrap_or("record"),
            ),
            Json::Array(branches) => TypeKind::Union(branches),
            Json::Object(object) => match object.get("type").and_then(Json::as_str) {
                Some("array") => TypeKind::Array(object.get("items").unwrap_or(&Json::Null)),
                Some("map") => TypeKind::Map,
                other => TypeKind::Primitive(other.unwrap_or("")),
            },
            _ => TypeKind::Primitive(""),
        }
    }

    fn is_float(&self, schema: &Json) -> bool {
        matches!(self.kind(schema), TypeKind::Primitive("float"))
    }

    /// Whether `schema` is a union of null and an array of floats, in either order.
    ///
    /// **Java equivalent**: `AbstractAvroComputeRequestBuilder.isFieldNullableList(...)`
    fn is_nullable_float_array(&self, schema: &Json) -> bool {
        let TypeKind::Union([first, second]) = self.kind(schema) else {
            return false;
        };
        let (null_branch, array_branch) = if matches!(self.kind(first), TypeKind::Primitive("null"))
        {
            (first, second)
        } else {
            (second, first)
        };
        matches!(self.kind(null_branch), TypeKind::Primitive("null"))
            && matches!(self.kind(array_branch), TypeKind::Array(items) if self.is_float(items))
    }

    /// `schema` as the result schema carries it. Each named type is defined in full where the
    /// result schema first uses it, and referred to by full name after that.
    fn emit(&self, schema: &Json, emitted: &mut HashSet<String>) -> Json {
        match schema {
            Json::String(name) if is_primitive(name) || emitted.contains(name) => schema.clone(),
            Json::String(name) => {
                let Some(definition) = self.types.get(name) else {
                    return schema.clone();
                };
                emitted.insert(name.clone());
                let mut definition = definition.clone();
                if let Some(Json::Array(fields)) = definition.get_mut("fields") {
                    for field in fields.iter_mut().filter_map(Json::as_object_mut) {
                        if let Some(field_type) = field.get("type") {
                            let field_type = self.emit(field_type, emitted);
                            field.insert("type".to_string(), field_type);
                        }
                    }
                }
                Json::Object(definition)
            }
            Json::Array(branches) => Json::Array(
                branches
                    .iter()
                    .map(|branch| self.emit(branch, emitted))
                    .collect(),
            ),
            Json::Object(object) => {
                let mut object = object.clone();
                let inner = match object.get("type").and_then(Json::as_str) {
                    Some("array") => "items",
                    Some("map") => "values",
                    _ => return Json::Object(object),
                };
                if let Some(inner_type) = object.get(inner) {
                    let inner_type = self.emit(inner_type, emitted);
                    object.insert(inner.to_string(), inner_type);
                }
                Json::Object(object)
            }
            other => other.clone(),
        }
    }
}

/// What kind of type a schema is, after following a named type reference.
enum TypeKind<'s> {
    Primitive(&'s str),
    /// An array, with its item type.
    Array(&'s Json),
    Map,
    Union(&'s [Json]),
    /// A record, enum or fixed type, by its `"type"`.
    Named(&'s str),
}

impl TypeKind<'_> {
    /// The type's name as Java's `Schema.Type` spells it.
    fn java_name(&self) -> String {
        match self {
            Self::Primitive(name) => name.to_uppercase(),
            Self::Array(_) => "ARRAY".to_string(),
            Self::Map => "MAP".to_string(),
            Self::Union(_) => "UNION".to_string(),
            Self::Named("error") => "RECORD".to_string(),
            Self::Named(kind) => kind.to_uppercase(),
        }
    }
}

/// `schema` with each named type moved into `types` by full name and replaced by that name.
///
/// Definitions and references are resolved as Java's `Schema.Parser` resolves them, in document
/// order: a named type takes the namespace it is defined in unless it names its own, and a
/// reference resolves in its namespace first and then as written.
fn flatten(
    schema: &Json,
    namespace: Option<&str>,
    types: &mut HashMap<String, Map<String, Json>>,
) -> VeniceResult<Json> {
    match schema {
        Json::String(name) if is_primitive(name) => Ok(schema.clone()),
        Json::String(name) => resolve(name, namespace, types).map(Json::String),
        Json::Array(branches) => branches
            .iter()
            .map(|branch| flatten(branch, namespace, types))
            .collect::<VeniceResult<Vec<_>>>()
            .map(Json::Array),
        Json::Object(object) => {
            let type_name = object
                .get("type")
                .and_then(Json::as_str)
                .ok_or_else(|| invalid_schema(schema))?;
            match type_name {
                "record" | "error" | "enum" | "fixed" => {
                    let (full_name, own_namespace, short_name) =
                        definition_name(object, namespace)?;
                    if types.contains_key(&full_name) {
                        return Err(VeniceError::SchemaError(format!(
                            "Can't redefine: {full_name}"
                        )));
                    }
                    let mut definition = object.clone();
                    definition.insert("name".to_string(), Json::String(short_name));
                    definition.insert(
                        "namespace".to_string(),
                        Json::String(own_namespace.clone().unwrap_or_default()),
                    );
                    if matches!(type_name, "record" | "error") {
                        let fields = object
                            .get("fields")
                            .and_then(Json::as_array)
                            .ok_or_else(|| invalid_schema(schema))?;
                        // Registered before its fields, so that a field can refer to it.
                        types.insert(full_name.clone(), definition.clone());
                        let mut flattened = Vec::with_capacity(fields.len());
                        for field in fields {
                            let mut field = field
                                .as_object()
                                .cloned()
                                .ok_or_else(|| invalid_schema(field))?;
                            let field_type =
                                field.get("type").ok_or_else(|| invalid_schema(schema))?;
                            let field_type = flatten(field_type, own_namespace.as_deref(), types)?;
                            field.insert("type".to_string(), field_type);
                            flattened.push(Json::Object(field));
                        }
                        definition.insert("fields".to_string(), Json::Array(flattened));
                    }
                    types.insert(full_name.clone(), definition);
                    Ok(Json::String(full_name))
                }
                "array" | "map" => {
                    let inner = if type_name == "array" {
                        "items"
                    } else {
                        "values"
                    };
                    let inner_type = object.get(inner).ok_or_else(|| invalid_schema(schema))?;
                    let mut flattened = object.clone();
                    flattened.insert(inner.to_string(), flatten(inner_type, namespace, types)?);
                    Ok(Json::Object(flattened))
                }
                name if is_primitive(name) => Ok(schema.clone()),
                name => resolve(name, namespace, types).map(Json::String),
            }
        }
        _ => Err(invalid_schema(schema)),
    }
}

fn invalid_schema(schema: &Json) -> VeniceError {
    VeniceError::SchemaError(format!("not a valid Avro schema: {schema}"))
}

/// A named type's full name, its namespace and its name within the namespace.
///
/// **Java equivalent**: `Schema.Name`: a dotted name carries its own namespace, an explicit
/// `"namespace"` comes next, and otherwise the type takes the namespace it is defined in. An empty
/// namespace is no namespace.
fn definition_name(
    object: &Map<String, Json>,
    enclosing: Option<&str>,
) -> VeniceResult<(String, Option<String>, String)> {
    let name = object
        .get("name")
        .and_then(Json::as_str)
        .ok_or_else(|| VeniceError::SchemaError("No name in schema".to_string()))?;
    let (namespace, short_name) = match name.rfind('.') {
        Some(dot) => (Some(&name[..dot]), &name[dot + 1..]),
        None => (
            object.get("namespace").and_then(Json::as_str).or(enclosing),
            name,
        ),
    };
    let namespace = namespace.filter(|ns| !ns.is_empty()).map(str::to_string);
    let full_name = match &namespace {
        Some(namespace) => format!("{namespace}.{short_name}"),
        None => short_name.to_string(),
    };
    Ok((full_name, namespace, short_name.to_string()))
}

/// The full name a reference to `name` in `namespace` resolves to: `name` in `namespace` if that
/// is defined, otherwise `name` with no namespace.
///
/// **Java equivalent**: `Schema.Names.get(String)`
fn resolve(
    name: &str,
    namespace: Option<&str>,
    types: &HashMap<String, Map<String, Json>>,
) -> VeniceResult<String> {
    [namespace, None]
        .into_iter()
        .map(|namespace| full_name(name, namespace))
        .find(|full_name| types.contains_key(full_name))
        .ok_or_else(|| VeniceError::SchemaError(format!("Undefined name: {name}")))
}

/// `name`'s full name in `namespace`. **Java equivalent**: `new Schema.Name(name, namespace)`
fn full_name(name: &str, namespace: Option<&str>) -> String {
    match name.rfind('.') {
        Some(0) => name[1..].to_string(),
        Some(_) => name.to_string(),
        None => match namespace.filter(|ns| !ns.is_empty()) {
            Some(namespace) => format!("{namespace}.{name}"),
            None => name.to_string(),
        },
    }
}

#[cfg(test)]
#[path = "compute_request_tests.rs"]
mod tests;
