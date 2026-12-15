//! High-level Avro client: [`AvroGenericStoreClient`] plus optional long-tail retry.
//!
//! [`AvroFastClient`] is the single entry point for reading a Venice store with
//! Avro values. It builds the store metadata and the dispatching client from a
//! [`ClientConfig`], wraps them with [`RetriableAvroGenericStoreClient`] when
//! any long-tail retry flag is enabled, and routes each operation through the
//! retry client only when that operation's flag is set.
//!
//! # Usage
//!
//! ```no_run
//! use venice_client::client::{AvroFastClient, VeniceKey};
//! use venice_client::config::ClientConfig;
//! use venice_client::transport::{NoContext, ServiceTransportFactory};
//! use std::sync::Arc;
//!
//! # async fn example(discovery: Arc<dyn ServiceTransportFactory>) -> venice_client::VeniceResult<()> {
//! let config = ClientConfig::builder()
//!     .store_name("my_store")
//!     .service_transport_factory(discovery)
//!     .build()
//!     .expect("valid config");
//! let client = AvroFastClient::new(config).await?;
//! client.start().await?;
//!
//! let value = client
//!     .get(&VeniceKey::from_string("my_key".to_string()), &NoContext)
//!     .await?;
//! println!("{value:?}");
//!
//! client.close().await?;
//! # Ok(())
//! # }
//! ```

use crate::client::internal::{AvroGenericStoreClient, EntityResponse, VeniceResponseMap};
use crate::client::retriable_client::RetriableAvroGenericStoreClient;
use crate::client::types::{StreamingHandle, VeniceKeyBound};
use crate::config::ClientConfig;
use crate::error::{VeniceError, VeniceResult};
use crate::meta::RequestBasedMetadata;
use crate::schema;
use crate::transport::RequestExtension;
use apache_avro::Schema;
use apache_avro::types::Value as AvroValue;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Venice store client returning Avro values.
///
/// Wraps [`AvroGenericStoreClient`] and, when any long-tail retry flag is
/// enabled, a [`RetriableAvroGenericStoreClient`] around it.
///
/// **Java equivalent**: client decoration chain in `ClientFactory.java` (lines 66-97):
/// `DispatchingAvroGenericStoreClient → (optional) RetriableAvroGenericStoreClient → ...`
pub struct AvroFastClient {
    /// The underlying dispatching client.
    inner: Arc<AvroGenericStoreClient>,
    /// Retry wrapper — present when any long-tail retry flag is enabled.
    ///
    /// **Java**: `RetriableAvroGenericStoreClient` wraps the dispatching client
    /// when `isLongTailRetryEnabledForSingleGet || isLongTailRetryEnabledForBatchGet
    /// || isLongTailRetryEnabledForCompute` (ClientFactory.java lines 71-72).
    /// Per-operation gating happens inside the retry client (threshold is zero
    /// for disabled ops, no retry manager created).
    retry_client: Option<RetriableAvroGenericStoreClient>,
    /// Per-operation retry flags from config.
    long_tail_retry_enabled_for_single_get: bool,
    long_tail_retry_enabled_for_batch_get: bool,
    long_tail_retry_enabled_for_compute: bool,
}

impl AvroFastClient {
    /// Create a client from `config`: builds the store metadata (which creates
    /// the cluster discovery transport through the configured
    /// [`ServiceTransportFactory`](crate::transport::ServiceTransportFactory))
    /// and the dispatching client.
    ///
    /// Call [`start`](Self::start) before issuing any reads.
    pub async fn new(config: impl Into<ClientConfig>) -> VeniceResult<Self> {
        let config = config.into();
        let metadata = Arc::new(RequestBasedMetadata::from_config(config.clone()).await?);
        let inner = Arc::new(AvroGenericStoreClient::new(metadata, config.clone())?);
        Ok(Self::from_store_client(inner, &config))
    }

    /// Wrap an existing dispatching client, adding the retry client when any
    /// long-tail retry flag in `config` is enabled.
    ///
    /// **Java**: ClientFactory.java lines 71-80
    pub fn from_store_client(inner: Arc<AvroGenericStoreClient>, config: &ClientConfig) -> Self {
        let retry_client = if config.long_tail_retry_enabled_for_single_get
            || config.long_tail_retry_enabled_for_batch_get
            || config.long_tail_retry_enabled_for_compute
        {
            Some(RetriableAvroGenericStoreClient::new(
                Arc::clone(&inner),
                config,
            ))
        } else {
            None
        };

        Self {
            inner,
            retry_client,
            long_tail_retry_enabled_for_single_get: config.long_tail_retry_enabled_for_single_get,
            long_tail_retry_enabled_for_batch_get: config.long_tail_retry_enabled_for_batch_get,
            long_tail_retry_enabled_for_compute: config.long_tail_retry_enabled_for_compute,
        }
    }

    /// Returns the retry client if single-get retry is enabled.
    fn retry_for_single_get(&self) -> Option<&RetriableAvroGenericStoreClient> {
        if self.long_tail_retry_enabled_for_single_get {
            self.retry_client.as_ref()
        } else {
            None
        }
    }

    /// Returns the retry client if batch-get retry is enabled.
    fn retry_for_batch_get(&self) -> Option<&RetriableAvroGenericStoreClient> {
        if self.long_tail_retry_enabled_for_batch_get {
            self.retry_client.as_ref()
        } else {
            None
        }
    }

    /// Returns the retry client if compute retry is enabled.
    fn retry_for_compute(&self) -> Option<&RetriableAvroGenericStoreClient> {
        if self.long_tail_retry_enabled_for_compute {
            self.retry_client.as_ref()
        } else {
            None
        }
    }

    /// Start the client — performs service discovery and the initial metadata
    /// fetch, then starts the background refresh. Returns a configuration error when the
    /// servers refuse the store's metadata, as they do for a store without storage-node read
    /// quota.
    #[tracing::instrument(skip(self), fields(store_name = %self.inner.get_store_name(), operation = "start"))]
    pub async fn start(&self) -> VeniceResult<()> {
        self.inner.start().await
    }

    /// Close the client and stop background tasks.
    #[tracing::instrument(skip(self), fields(store_name = %self.inner.get_store_name(), operation = "close"))]
    pub async fn close(&self) -> VeniceResult<()> {
        self.inner.close().await
    }

    /// The store metadata this client routes with.
    pub fn metadata(&self) -> &Arc<RequestBasedMetadata> {
        self.inner.metadata()
    }

    /// Name of the store this client reads.
    pub fn store_name(&self) -> &str {
        self.inner.get_store_name()
    }

    /// The underlying dispatching client.
    #[doc(hidden)]
    pub fn store_client(&self) -> &Arc<AvroGenericStoreClient> {
        &self.inner
    }

    /// Read one key and return the value decoded against the writer schema the
    /// server reported. Returns `Ok(None)` when the key does not exist.
    ///
    /// This is the layer Java's fast client stops at:
    /// `AvroGenericStoreClient<K, GenericRecord>` returns a deserialized
    /// `GenericRecord`.
    ///
    /// # Errors
    /// * [`VeniceError::SchemaError`] — metadata holds no writer schema for the
    ///   id the server reported
    /// * [`VeniceError::DeserializationError`] — the value does not decode
    ///   cleanly against that schema
    /// * anything [`get_entity`](Self::get_entity) returns for routing or
    ///   transport failures
    #[tracing::instrument(skip(self, key, ctx), fields(store_name = %self.inner.get_store_name(), operation = "get"))]
    pub async fn get<K: VeniceKeyBound>(
        &self,
        key: &K,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<Option<AvroValue>> {
        let Some(response) = self.get_entity(key, ctx).await? else {
            return Ok(None);
        };
        decode_entity_response(self.inner.metadata(), &response).map(Some)
    }

    /// Batch counterpart of [`get`](Self::get).
    ///
    /// Keys not found in the store are absent from the returned map. Partial
    /// success is NOT allowed: if any route fails, the call fails, and a single
    /// undecodable value fails the whole call.
    #[tracing::instrument(skip(self, keys, ctx), fields(store_name = %self.inner.get_store_name(), num_keys = keys.len(), operation = "batch_get"))]
    pub async fn batch_get<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, AvroValue>> {
        let raw = self.batch_get_entities(keys, ctx).await?;
        let mut out = HashMap::with_capacity(raw.len());
        for (key, response) in raw {
            out.insert(
                key,
                decode_entity_response(self.inner.metadata(), &response)?,
            );
        }
        Ok(out)
    }

    /// Single-key get returning the raw [`EntityResponse`] (undecoded Avro
    /// bytes plus the writer schema id). Uses the retry client when single-get
    /// long-tail retry is enabled.
    pub async fn get_entity<K: VeniceKeyBound>(
        &self,
        key: &K,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<Option<EntityResponse>> {
        match self.retry_for_single_get() {
            Some(retry) => retry.get(key, ctx).await,
            None => self.inner.get(key, ctx).await,
        }
    }

    /// Batch get returning raw [`EntityResponse`]s. Partial success is NOT
    /// allowed. Uses the retry client when batch-get long-tail retry is enabled.
    pub async fn batch_get_entities<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, EntityResponse>> {
        match self.retry_for_batch_get() {
            Some(retry) => retry.batch_get(keys, ctx).await,
            None => self.inner.batch_get(keys, ctx).await,
        }
    }

    /// Streaming batch get collecting raw [`EntityResponse`]s into a
    /// [`VeniceResponseMap`]. Partial success IS allowed. Uses the retry client
    /// when batch-get long-tail retry is enabled.
    pub async fn stream_batch_get_entities<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<VeniceResponseMap<K>> {
        match self.retry_for_batch_get() {
            Some(retry) => retry.stream_batch_get(keys, ctx).await,
            None => self.inner.stream_batch_get(keys, ctx).await,
        }
    }

    /// Streaming batch get returning a receiver of raw [`EntityResponse`]s as
    /// routes complete. Partial success IS allowed. Uses the retry client when
    /// batch-get long-tail retry is enabled.
    pub async fn stream_batch_get_entities_with_receiver<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, EntityResponse>> {
        match self.retry_for_batch_get() {
            Some(retry) => retry.stream_batch_get_with_receiver(keys, ctx).await,
            None => self.inner.stream_batch_get_with_receiver(keys, ctx).await,
        }
    }

    /// Server-side compute: dispatches the caller-built, Avro-encoded
    /// `ComputeRequestV3` (`compute_request_bytes`) for `value_schema_id` and
    /// returns the raw Avro result bytes per key, to be decoded with the result
    /// schema named in the request. `body_transcode_time_ns` is the time the
    /// caller spent transcoding the request body (pass 0 if none); it is
    /// reported through
    /// [`MetadataExtension::on_request_transcoded`](crate::meta::MetadataExtension::on_request_transcoded).
    /// Uses the retry client when compute long-tail retry is enabled.
    ///
    /// See [`AvroGenericStoreClient::compute`].
    #[doc(hidden)]
    pub async fn compute<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, Vec<u8>>> {
        // Per-request hang protection lives at the transport layer
        // (`HyperHttpClient` enforces `request_timeout` on each POST).
        match self.retry_for_compute() {
            Some(retry) => {
                retry
                    .compute(
                        keys,
                        compute_request_bytes,
                        value_schema_id,
                        body_transcode_time_ns,
                        ctx,
                    )
                    .await
            }
            None => {
                self.inner
                    .compute(
                        keys,
                        compute_request_bytes,
                        value_schema_id,
                        body_transcode_time_ns,
                        ctx,
                    )
                    .await
            }
        }
    }
}

/// Decode one [`EntityResponse`] against the writer schema the server named.
///
/// The schema id travels with the response because Avro is untagged: a value
/// written under one schema version cannot be read with another, and reading it
/// that way misaligns every field after the first difference rather than
/// failing outright. So the id is looked up rather than assumed.
fn decode_entity_response(
    metadata: &RequestBasedMetadata,
    response: &EntityResponse,
) -> VeniceResult<AvroValue> {
    decode_with_writer_schema(
        metadata.get_value_schema(response.venice_avro_schema_id),
        response.venice_avro_schema_id,
        response.avro_value.as_ref(),
    )
}

/// The half of [`decode_entity_response`] that does not need a client.
///
/// Split out so it can be tested: building a [`RequestBasedMetadata`] needs a
/// live Venice, and the two cases worth pinning — a schema id metadata does not
/// know, and bytes that do not match the schema it does know — are exactly the
/// ones a healthy cluster never produces.
fn decode_with_writer_schema(
    writer_schema: Option<Arc<Schema>>,
    schema_id: i32,
    bytes: &[u8],
) -> VeniceResult<AvroValue> {
    let writer_schema = writer_schema.ok_or_else(|| {
        VeniceError::SchemaError(format!("no writer schema for value schema id {schema_id}"))
    })?;
    schema::decode_avro_checked(&writer_schema, bytes).map_err(|e| {
        VeniceError::DeserializationError(format!("{e} (value schema id {schema_id})"))
    })
}

#[cfg(test)]
#[path = "avro_fast_client_tests.rs"]
mod tests;
