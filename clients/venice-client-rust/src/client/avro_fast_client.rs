//! High-level Avro client: [`AvroGenericStoreClient`] plus optional long-tail retry and
//! store-level load shedding.
//!
//! [`AvroFastClient`] is the single entry point for reading a Venice store with
//! Avro values. It builds the store metadata and the dispatching client from a
//! [`ClientConfig`], wraps them with [`RetriableAvroGenericStoreClient`] when
//! any long-tail retry flag is enabled, and routes each operation through the
//! retry client only when that operation's flag is set. When the store-level load
//! controller is enabled, every read passes through it first, so a read it sheds fails with
//! [`VeniceError::RateExceeded`] without reaching a server or the retry client.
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
use crate::client::request_context::RequestType;
use crate::client::retriable_client::RetriableAvroGenericStoreClient;
use crate::client::types::{StreamingHandle, VeniceKeyBound};
use crate::config::ClientConfig;
use crate::error::{VeniceError, VeniceResult};
use crate::meta::RequestBasedMetadata;
use crate::meta::load_controller::StoreLoadController;
use crate::metrics::{RejectionReason, RequestOutcome, SC_TOO_MANY_REQUESTS};
use crate::schema;
use crate::transport::RequestExtension;
use apache_avro::Schema;
use apache_avro::types::Value as AvroValue;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::mpsc;

/// Venice store client returning Avro values.
///
/// Wraps [`AvroGenericStoreClient`] and, when any long-tail retry flag is
/// enabled, a [`RetriableAvroGenericStoreClient`] around it. The store-level load
/// controller, when enabled, sits in front of both.
///
/// **Java equivalent**: client decoration chain in `ClientFactory.java` (lines 66-97):
/// `DispatchingAvroGenericStoreClient → (optional) RetriableAvroGenericStoreClient →
/// (optional) LoadControlledAvroGenericStoreClient → ...`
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
    /// Store-level load shedding — present when `store_load_controller_enabled` is set.
    ///
    /// **Java**: `LoadControlledAvroGenericStoreClient` wraps the retry client when
    /// `isStoreLoadControllerEnabled` (ClientFactory.java).
    store_load_controller: Option<Arc<StoreLoadController>>,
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
            store_load_controller: StoreLoadController::from_config(config).map(Arc::new),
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
    /// * [`VeniceError::RateExceeded`] — the store is over its read quota, or the
    ///   store-level load controller shed the read before sending it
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
        self.load_controlled(RequestType::SingleGet, 1, async {
            match self.retry_for_single_get() {
                Some(retry) => retry.get(key, ctx).await,
                None => self.inner.get(key, ctx).await,
            }
        })
        .await
    }

    /// Batch get returning raw [`EntityResponse`]s. Partial success is NOT
    /// allowed. Uses the retry client when batch-get long-tail retry is enabled.
    pub async fn batch_get_entities<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, EntityResponse>> {
        let key_count = keys.len();
        self.load_controlled(RequestType::MultiGetStreaming, key_count, async move {
            match self.retry_for_batch_get() {
                Some(retry) => retry.batch_get(keys, ctx).await,
                None => self.inner.batch_get(keys, ctx).await,
            }
        })
        .await
    }

    /// Streaming batch get collecting raw [`EntityResponse`]s into a
    /// [`VeniceResponseMap`]. Partial success IS allowed. Uses the retry client
    /// when batch-get long-tail retry is enabled.
    pub async fn stream_batch_get_entities<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<VeniceResponseMap<K>> {
        let key_count = keys.len();
        self.load_controlled(RequestType::MultiGetStreaming, key_count, async move {
            match self.retry_for_batch_get() {
                Some(retry) => retry.stream_batch_get(keys, ctx).await,
                None => self.inner.stream_batch_get(keys, ctx).await,
            }
        })
        .await
    }

    /// Streaming batch get returning a receiver of raw [`EntityResponse`]s as
    /// routes complete. Partial success IS allowed. Uses the retry client when
    /// batch-get long-tail retry is enabled.
    ///
    /// A read the store-level load controller sheds arrives the way a server's `429`
    /// does: as a single [`VeniceError::RateExceeded`] item on the stream.
    pub async fn stream_batch_get_entities_with_receiver<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, EntityResponse>> {
        let Some(controller) = &self.store_load_controller else {
            return self
                .dispatch_stream_batch_get_with_receiver(keys, ctx)
                .await;
        };
        let capacity = keys.len().max(1) + 1;
        if let Err(shed) =
            self.shed_if_overloaded(controller, RequestType::MultiGetStreaming, keys.len())
        {
            // Java completes the streaming callback with the exception instead of throwing.
            let (tx, rx) = mpsc::channel(1);
            let _ = tx.try_send(Err(shed));
            return Ok(StreamingHandle::new(rx, tokio::spawn(async {})));
        }
        let recorder = ResponseRecorder::new(Arc::clone(controller));
        let StreamingHandle {
            rx: mut source,
            task: producer,
        } = match self
            .dispatch_stream_batch_get_with_receiver(keys, ctx)
            .await
        {
            Ok(handle) => handle,
            Err(e) => {
                recorder.record(matches!(e, VeniceError::RateExceeded));
                return Err(e);
            }
        };
        let (tx, rx) = mpsc::channel(capacity);
        let task = tokio::spawn(async move {
            // Java's completion callback receives the first error the request saw.
            let mut first_error_was_rate_exceeded = None;
            let mut caller_listening = true;
            while let Some(item) = source.recv().await {
                if let Err(e) = &item {
                    first_error_was_rate_exceeded
                        .get_or_insert(matches!(e, VeniceError::RateExceeded));
                }
                // Keep draining after the caller drops its receiver, so the outcome is still
                // recorded when the request finishes, as Java's completion callback still runs.
                if caller_listening && tx.send(item).await.is_err() {
                    caller_listening = false;
                }
            }
            recorder.record(first_error_was_rate_exceeded.unwrap_or(false));
            drop(tx);
            // This task holds the producer's handle, so a producer panic has to resurface through
            // this task's handle, or the caller could not tell a crash from a clean end.
            if let Err(e) = producer.await
                && e.is_panic()
            {
                std::panic::resume_unwind(e.into_panic());
            }
        });
        Ok(StreamingHandle::new(rx, task))
    }

    async fn dispatch_stream_batch_get_with_receiver<K: VeniceKeyBound>(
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
        let key_count = keys.len();
        self.load_controlled(RequestType::ComputeStreaming, key_count, async move {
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
        })
        .await
    }

    /// Run one request through the store-level load controller when it is enabled: shed it as a
    /// `429` before it reaches a server, or send it and record how it went.
    ///
    /// **Java**: `LoadControlledAvroGenericStoreClient`, which wraps the retry client, so a request
    /// is admitted or shed once, however many attempts the retry client then makes.
    async fn load_controlled<T>(
        &self,
        request_type: RequestType,
        key_count: usize,
        request: impl Future<Output = VeniceResult<T>>,
    ) -> VeniceResult<T> {
        let Some(controller) = &self.store_load_controller else {
            return request.await;
        };
        self.shed_if_overloaded(controller, request_type, key_count)?;
        let recorder = ResponseRecorder::new(Arc::clone(controller));
        let result = request.await;
        recorder.record(matches!(result, Err(VeniceError::RateExceeded)));
        result
    }

    /// Ask the store-level controller whether to send a request, recording what Java records for
    /// it: the ratio in force for every request, and for a shed one a rejection and a `429` call
    /// that reached no server.
    ///
    /// **Java**: `LoadControlledAvroGenericStoreClient` fails a shed request with
    /// `RATE_EXCEEDED_EXCEPTION`, and `StatsAvroGenericStoreClient`, which wraps it, records it.
    fn shed_if_overloaded(
        &self,
        controller: &StoreLoadController,
        request_type: RequestType,
        key_count: usize,
    ) -> VeniceResult<()> {
        let admission = controller.admit();
        let metrics = self.inner.client_metrics();
        metrics.record_request_rejection_ratio(request_type, admission.rejection_ratio);
        if !admission.rejected {
            return Ok(());
        }
        metrics.record_request_rejection(request_type, RejectionReason::ThrottledByLoadController);
        metrics
            .start_request(request_type, None)
            .complete(RequestOutcome {
                is_healthy: false,
                http_status: SC_TOO_MANY_REQUESTS as u16,
                request_key_count: key_count as u64,
                response_key_count: 0,
            });
        Err(VeniceError::RateExceeded)
    }
}

/// Reports a sent request's outcome to the store-level controller exactly once: as the caller
/// reports it, or as an accept when the request is dropped first. A dropped request was still
/// offered to the store, and Java's controller records a cancelled request as an accept, since
/// only a `429` counts against the store.
struct ResponseRecorder(Option<Arc<StoreLoadController>>);

impl ResponseRecorder {
    fn new(controller: Arc<StoreLoadController>) -> Self {
        Self(Some(controller))
    }

    fn record(mut self, rate_exceeded: bool) {
        if let Some(controller) = self.0.take() {
            controller.record_response(rate_exceeded);
        }
    }
}

impl Drop for ResponseRecorder {
    fn drop(&mut self) {
        if let Some(controller) = self.0.take() {
            controller.record_response(false);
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
