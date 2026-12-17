use crate::error::VeniceResult;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

/// Response returned by [`super::avro_generic_store_client::AvroGenericStoreClient::get`].
///
/// Bundles the three pieces of information available after a successful Venice
/// single-get: the Avro-encoded key, the writer schema ID (needed to
/// deserialize `avro_value`), and the decompressed Avro-encoded value bytes.
#[derive(Debug, PartialEq)]
pub struct EntityResponse {
    /// The Avro-encoded key bytes that were used to fetch this value.
    pub avro_key: Vec<u8>,
    /// Avro writer schema ID — identifies which value schema was used to encode `avro_value`.
    pub venice_avro_schema_id: i32,
    /// Decompressed, Avro-encoded value bytes. `Bytes` (refcounted, zero-copy)
    /// to avoid heap copies along the response path — the `decompress_record`
    /// NoOp branch returns the transport body's `Bytes` directly via refcount
    /// bump, eliminating the per-request 10 KiB-class allocation that drove
    /// the BenchMediumStore deep-tail cgroup memory pressure.
    pub avro_value: Bytes,
}

/// Reads a value a replica returned into the caller's type, inside the attempt that fetched it.
///
/// The built-in readers decode Avro here instead of after the call, so a value that does not
/// read fails its attempt before that attempt can win a long-tail retry race or count as a
/// success. Java's dispatching client deserializes the value at the same point. The raw entity
/// methods use [`raw_entity`] and leave decoding to the caller.
pub(crate) type ValueRead<In, Out> = Arc<dyn Fn(In) -> VeniceResult<Out> + Send + Sync>;

/// The read of the raw entity methods: the value as fetched.
pub(crate) fn raw_entity() -> ValueRead<EntityResponse, EntityResponse> {
    static RAW_ENTITY: LazyLock<ValueRead<EntityResponse, EntityResponse>> =
        LazyLock::new(|| Arc::new(Ok));
    Arc::clone(&RAW_ENTITY)
}

/// The read of the raw compute methods: the result bytes as fetched.
pub(crate) fn raw_bytes() -> ValueRead<Vec<u8>, Vec<u8>> {
    static RAW_BYTES: LazyLock<ValueRead<Vec<u8>, Vec<u8>>> = LazyLock::new(|| Arc::new(Ok));
    Arc::clone(&RAW_BYTES)
}

/// Response from a batch-get or streaming batch-get operation.
///
/// Contains found values, non-existing keys, and whether all keys received
/// a response (found or not found).
///
/// **Java equivalent**: `VeniceResponseMap<K, V>`
/// (`VeniceResponseMapImpl.java`)
#[derive(Debug)]
pub struct VeniceResponseMap<K> {
    /// Keys with values found — maps original key to its response.
    ///
    /// **Java**: `Map<K, V> valueMap`
    pub value_map: HashMap<K, EntityResponse>,

    /// Keys not found in the store (server returned null/no value).
    ///
    /// **Java**: `Collection<K> nonExistingKeys`
    pub non_existing_keys: Vec<K>,

    /// Whether all keys got a response (found or not found).
    /// `true` if `value_map.len() + non_existing_keys.len() == total_key_count`.
    ///
    /// **Java**: `boolean isFullResponse`
    pub is_full_response: bool,
}
