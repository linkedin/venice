//! High-level Avro client: [`AvroGenericStoreClient`] plus optional long-tail retry and
//! store-level load shedding.
//!
//! [`AvroFastClient`] is the single entry point for reading a Venice store with
//! Avro values. It builds the store metadata and the dispatching client from a
//! [`ClientConfig`], and wraps them with [`RetriableAvroGenericStoreClient`] when
//! any long-tail retry flag is enabled, which then retries single gets, batch gets
//! and compute alike, as Java's does. When the store-level load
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

use crate::client::compute_request::{ComputeRequestBuilder, ResultSchemaCache};
use crate::client::internal::types::{ValueRead, raw_bytes, raw_entity};
use crate::client::internal::{AvroGenericStoreClient, EntityResponse, VeniceResponseMap};
use crate::client::request_context::RequestType;
use crate::client::retriable_client::RetriableAvroGenericStoreClient;
use crate::client::types::{ResponseMap, StreamingHandle, VeniceKeyBound};
use crate::config::ClientConfig;
use crate::error::{VeniceError, VeniceResult};
use crate::meta::RequestBasedMetadata;
use crate::meta::load_controller::StoreLoadController;
use crate::meta::store_listeners::{StoreConfigChangeListener, StoreVersionSwitchListener};
use crate::metrics::{RejectionReason, RequestOutcome, SC_TOO_MANY_REQUESTS};
use crate::schema;
use crate::transport::RequestExtension;
use apache_avro::Schema;
use apache_avro::schema::{Name, Namespace, ResolvedSchema};
use apache_avro::types::Value as AvroValue;
use dashmap::DashMap;
use serde::de::DeserializeOwned;
use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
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
    /// Retry wrapper — present when any long-tail retry flag is enabled. Every read goes through
    /// it: the per-operation flags only decide whether it exists.
    ///
    /// **Java**: `RetriableAvroGenericStoreClient` wraps the dispatching client
    /// when `isLongTailRetryEnabledForSingleGet || isLongTailRetryEnabledForBatchGet
    /// || isLongTailRetryEnabledForCompute` (`ClientFactory.java:113-115`), and its `get`,
    /// `streamingBatchGet` and `compute` check no flag.
    retry_client: Option<RetriableAvroGenericStoreClient>,
    /// Store-level load shedding — present when `store_load_controller_enabled` is set.
    ///
    /// **Java**: `LoadControlledAvroGenericStoreClient` wraps the retry client when
    /// `isStoreLoadControllerEnabled` (ClientFactory.java).
    store_load_controller: Option<Arc<StoreLoadController>>,
    /// Result schemas built for [`compute`](Self::compute) requests.
    compute_result_schemas: ResultSchemaCache,
    /// Whether a compute request may project only fields the latest value schema has.
    projection_field_validation_enabled: bool,
    /// The schemas values are decoded with, by the writer schema id the server names.
    writer_schemas: Arc<WriterSchemas>,
    /// Decodes a value against the writer schema the server named, inside the request that
    /// fetched it.
    generic_read: ValueRead<EntityResponse, AvroValue>,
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
        Self::from_store_client(inner, &config)
    }

    /// Wrap an existing dispatching client, adding the retry client when any
    /// long-tail retry flag in `config` is enabled. The retry client then retries single gets,
    /// batch gets and compute alike, whichever flags are set.
    ///
    /// # Errors
    /// * [`VeniceError::ConfigError`] — `config` holds a retry setting Java's `ClientConfig` or
    ///   `RetriableAvroGenericStoreClient` rejects: see [`RetriableAvroGenericStoreClient::new`];
    ///   or a setting [`ClientConfigBuilder::build`](crate::config::ClientConfigBuilder::build)
    ///   rejects as unsupported, a VSON store or `har_clusters`, set on the config's public fields
    ///
    /// **Java**: `ClientFactory.buildGenericStoreClient` (`ClientFactory.java:113-115`)
    pub fn from_store_client(
        inner: Arc<AvroGenericStoreClient>,
        config: &ClientConfig,
    ) -> VeniceResult<Self> {
        if let Some(message) = crate::config::client_config_builder::unsupported_setting(
            config.vson_store,
            Some(&config.har_clusters),
        ) {
            return Err(VeniceError::ConfigError(message));
        }
        let retry_client = if config.long_tail_retry_enabled_for_single_get
            || config.long_tail_retry_enabled_for_batch_get
            || config.long_tail_retry_enabled_for_compute
        {
            Some(RetriableAvroGenericStoreClient::new(
                Arc::clone(&inner),
                config,
            )?)
        } else {
            None
        };

        let writer_schemas = Arc::new(WriterSchemas::new(Arc::clone(inner.metadata())));
        let generic_read: ValueRead<EntityResponse, AvroValue> = {
            let writer_schemas = Arc::clone(&writer_schemas);
            Arc::new(move |entity: EntityResponse| decode_entity_response(&writer_schemas, &entity))
        };
        Ok(Self {
            inner,
            retry_client,
            store_load_controller: StoreLoadController::from_config(config).map(Arc::new),
            compute_result_schemas: ResultSchemaCache::default(),
            projection_field_validation_enabled: config.projection_field_validation_enabled,
            writer_schemas,
            generic_read,
        })
    }

    /// Start the client — performs service discovery and the initial metadata
    /// fetch, then starts the background refresh. Returns a configuration error when the
    /// servers refuse the store's metadata, or when the metadata service requires TLS and the
    /// client has no TLS configuration.
    #[tracing::instrument(skip(self), fields(store_name = %self.inner.get_store_name(), operation = "start"))]
    pub async fn start(&self) -> VeniceResult<()> {
        self.inner.start().await
    }

    /// Close the client and stop background tasks.
    #[tracing::instrument(skip(self), fields(store_name = %self.inner.get_store_name(), operation = "close"))]
    pub async fn close(&self) -> VeniceResult<()> {
        if let Some(retry_client) = &self.retry_client {
            retry_client.close();
        }
        self.inner.close().await
    }

    /// The store metadata this client routes with.
    pub fn metadata(&self) -> &Arc<RequestBasedMetadata> {
        self.inner.metadata()
    }

    /// Tell `listener` whenever a metadata refresh switches the store's current version. Register
    /// before [`start`](Self::start) to be told about the first refresh's switch.
    ///
    /// **Java method**: `DispatchingAvroGenericStoreClient.registerVersionSwitchListener`
    pub fn register_version_switch_listener(&self, listener: Arc<dyn StoreVersionSwitchListener>) {
        self.metadata().register_version_switch_listener(listener);
    }

    /// Tell `listener` whenever a metadata refresh observes a change in the store-level
    /// configuration. Register before [`start`](Self::start) to be told about the first
    /// refresh's snapshot.
    ///
    /// **Java method**: `DispatchingAvroGenericStoreClient.registerStoreConfigChangeListener`
    pub fn register_store_config_change_listener(
        &self,
        listener: Arc<dyn StoreConfigChangeListener>,
    ) {
        self.metadata()
            .register_store_config_change_listener(listener);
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
    /// A logical type comes back as the type it is stored as, as from Java's generic client,
    /// which applies no logical-type conversion: a `uuid` as its string or 16-byte fixed, a
    /// `timestamp-millis` as a long, a `date` as an int, a `decimal` as its bytes or fixed.
    ///
    /// The value is decoded inside the request that fetched it, as in Java: a value that does
    /// not decode fails that attempt, so with long-tail retry enabled the client makes an error
    /// retry against another replica instead of returning the error.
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
        self.read_one(key, ctx, Arc::clone(&self.generic_read))
            .await
    }

    /// Batch counterpart of [`get`](Self::get).
    ///
    /// Keys not found in the store are absent from the returned map. Partial
    /// success is NOT allowed: if any route fails, the call fails.
    ///
    /// Each value is decoded inside the route that fetched it, as in Java: a value that does not
    /// decode fails its route. With long-tail retry enabled, the route's unanswered keys are
    /// retried when the threshold fires; otherwise the call fails.
    #[tracing::instrument(skip(self, keys, ctx), fields(store_name = %self.inner.get_store_name(), num_keys = keys.len(), operation = "batch_get"))]
    pub async fn batch_get<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, AvroValue>> {
        self.read_many(keys, ctx, Arc::clone(&self.generic_read))
            .await
    }

    /// Read one key into `V`, any type implementing serde's `Deserialize`. Returns `Ok(None)`
    /// when the key does not exist.
    ///
    /// The value is decoded against the writer schema the server reported, as in
    /// [`get`](Self::get), then resolved to `reader_schema` by the Avro schema resolution rules,
    /// so the reader schema may leave out writer fields, add fields that have defaults, and
    /// promote types such as `int` to `long`. A conversion the rules do not allow, such as a
    /// `long` read as an `int`, fails the read when the value needs it. Unlike Java's resolver,
    /// it applies no aliases, so a renamed field reads as missing, and it does not compare enum
    /// or fixed names.
    ///
    /// Logical types play no part, as in Java's resolver, which goes by `Schema.getType()`: a
    /// field resolves by the type it is stored as, so a `timestamp-millis` reads into an `i64`
    /// whether the writer, the reader or both declare it, a `decimal` into its bytes and a `uuid`
    /// into its string. A reader schema cannot declare a `uuid` on a `fixed`, since apache-avro
    /// parses that as a `uuid` string; declare a plain `fixed` instead.
    ///
    /// This is the counterpart of Java's specific-record client
    /// (`ClientConfig.setSpecificValueClass`), whose generated class supplies the reader schema.
    /// Here the caller passes the schema with each read. As with [`get`](Self::get), the value is
    /// read inside the request that fetched it, so a value that cannot be read into `V` makes an
    /// error retry when long-tail retry is enabled.
    ///
    /// `V` follows the reader schema: a record becomes a struct with the same field names, a
    /// union with `null` an `Option`, and an enum a Rust enum with unit variants named after
    /// its symbols. A `bytes` or `fixed` field needs `#[serde(with = "serde_bytes")]`, or
    /// `serde_bytes::ByteBuf`, since serde reads a plain `Vec<u8>` as an Avro array.
    ///
    /// # Errors
    /// * [`VeniceError::SchemaError`] — metadata holds no writer schema for the id the server
    ///   reported, the writer schema cannot be resolved to `reader_schema`, or `reader_schema`
    ///   has a union with two branches of one type once its logical types are removed, such as
    ///   `long` and `timestamp-millis`, which Java's parser rejects
    /// * [`VeniceError::DeserializationError`] — the value does not decode cleanly against its
    ///   writer schema, or the resolved value does not fit `V`
    /// * anything [`get`](Self::get) returns for routing, transport or quota failures
    ///
    /// # Example
    ///
    /// ```no_run
    /// use venice_client::apache_avro::Schema;
    /// use venice_client::client::{AvroFastClient, VeniceKey};
    /// use venice_client::transport::NoContext;
    ///
    /// #[derive(serde::Deserialize)]
    /// struct Entity {
    ///     #[serde(with = "serde_bytes")]
    ///     content: Vec<u8>,
    ///     version: i32,
    /// }
    ///
    /// # async fn example(client: &AvroFastClient) -> venice_client::VeniceResult<()> {
    /// let reader_schema = Schema::parse_str(
    ///     r#"{"type":"record","name":"entity","fields":[
    ///         {"name":"content","type":"bytes"},{"name":"version","type":"int"}]}"#,
    /// )
    /// .expect("valid schema");
    /// let key = VeniceKey::from_string("my_key".to_string());
    /// let entity: Option<Entity> = client.get_typed(&key, &reader_schema, &NoContext).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[tracing::instrument(skip(self, key, reader_schema, ctx), fields(store_name = %self.inner.get_store_name(), operation = "get_typed"))]
    pub async fn get_typed<K: VeniceKeyBound, V: DeserializeOwned + Send + 'static>(
        &self,
        key: &K,
        reader_schema: &Schema,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<Option<V>> {
        let reader_schema = schema::without_logical_types(reader_schema)?;
        let reader_schema: &Schema = &reader_schema;
        self.load_controlled(RequestType::SingleGet, 1, async {
            match self.retry_client.as_ref() {
                // The retry layer runs each attempt on its own task, so the read owns its schema.
                Some(retry) => {
                    retry
                        .get_read(key, ctx, self.typed_read(reader_schema)?)
                        .await
                }
                None => {
                    let names = reader_names(reader_schema);
                    let read = |entity: EntityResponse| {
                        decode_entity_response_as(
                            &self.writer_schemas,
                            &entity,
                            reader_schema,
                            &names,
                        )
                    };
                    self.inner
                        .get_read(key, &self.inner.call_context(ctx), &read)
                        .await
                }
            }
        })
        .await
    }

    /// Batch counterpart of [`get_typed`](Self::get_typed).
    ///
    /// Keys not found in the store are absent from the returned map. Partial
    /// success is NOT allowed: if any route fails, the call fails.
    ///
    /// As in [`batch_get`](Self::batch_get), each value is read inside its route, so a value that
    /// cannot be read into `V` fails its route, and its keys are retried when long-tail retry is
    /// enabled.
    #[tracing::instrument(skip(self, keys, reader_schema, ctx), fields(store_name = %self.inner.get_store_name(), num_keys = keys.len(), operation = "batch_get_typed"))]
    pub async fn batch_get_typed<K: VeniceKeyBound, V: DeserializeOwned + Send + 'static>(
        &self,
        keys: HashSet<K>,
        reader_schema: &Schema,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, V>> {
        self.read_many(keys, ctx, self.typed_read(reader_schema)?)
            .await
    }

    /// Streaming counterpart of [`batch_get_typed`](Self::batch_get_typed): keys arrive on the
    /// receiver with their values read into `V` as each route completes, as
    /// [`stream_batch_get_entities_with_receiver`](Self::stream_batch_get_entities_with_receiver)
    /// delivers raw values.
    ///
    /// Partial success IS allowed, as for the raw stream, so a failed route can leave its keys
    /// without an item; compare the keys that arrived with the keys you asked for. A key not found
    /// in the store arrives with `None`.
    ///
    /// Values are read inside their route, as in Java: a value that cannot be read into `V` fails
    /// its route like any other route failure. The values read before it still arrive, and with
    /// long-tail retry enabled the route's other keys are asked for again.
    pub async fn stream_batch_get_typed_with_receiver<K, V>(
        &self,
        keys: HashSet<K>,
        reader_schema: &Schema,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, V>>
    where
        K: VeniceKeyBound,
        V: DeserializeOwned + Send + 'static,
    {
        let key_count = keys.len();
        self.load_controlled_stream(
            RequestType::MultiGetStreaming,
            key_count,
            self.dispatch_stream_read(keys, ctx, self.typed_read(reader_schema)?),
        )
        .await
    }

    /// [`stream_batch_get_typed_with_receiver`](Self::stream_batch_get_typed_with_receiver),
    /// collected into a [`ResponseMap`]: the values found, the keys the store does not have, and
    /// whether every key got an answer, which is false when a failed route left keys without one.
    /// As for [`stream_batch_get_entities`](Self::stream_batch_get_entities), a failed route does
    /// not fail the call, a read-quota rejection included; a request the store-level load
    /// controller sheds does.
    pub async fn stream_batch_get_typed<K, V>(
        &self,
        keys: HashSet<K>,
        reader_schema: &Schema,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<ResponseMap<K, V>>
    where
        K: VeniceKeyBound,
        V: DeserializeOwned + Send + 'static,
    {
        let key_count = keys.len();
        let read = self.typed_read(reader_schema)?;
        // Shed before the stream exists, so that a shed fails the call while a route's 429 only
        // leaves its keys out: on the stream the two are the same item.
        self.load_controlled(RequestType::MultiGetStreaming, key_count, async move {
            let handle = self.dispatch_stream_read(keys, ctx, read).await?;
            collect_response_map(handle, key_count, "stream_batch_get_typed").await
        })
        .await
    }

    /// Single-key get returning the raw [`EntityResponse`] (undecoded Avro
    /// bytes plus the writer schema id). Uses the retry client when long-tail retry
    /// is enabled.
    ///
    /// The entity methods are where a decoder of your own plugs in, the counterpart of Java's
    /// `ClientConfig.setValueDeserializerFactory`. They go through the same routing, long-tail
    /// retry and load control as [`get`](Self::get) and return the value bytes with the id of the
    /// schema they were written with. Look that schema up in [`metadata`](Self::metadata) and
    /// decode the bytes your way, building the decoder once per schema id as Java builds one
    /// deserializer per writer schema. [`batch_get_entities`](Self::batch_get_entities) and the
    /// streaming entity methods return the same [`EntityResponse`].
    ///
    /// Your decoder runs after the call returns, so unlike the built-in decoding of
    /// [`get`](Self::get), a value it cannot decode does not make a retry.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use std::collections::HashMap;
    /// use std::sync::Arc;
    /// use venice_client::apache_avro::Schema;
    /// use venice_client::client::{AvroFastClient, VeniceKey};
    /// use venice_client::transport::NoContext;
    /// use venice_client::{EntityResponse, VeniceError, VeniceResult};
    ///
    /// // Your value type and decoder, for example one that reads the Avro bytes into a protobuf
    /// // message.
    /// struct MyValue;
    /// struct MyDecoder;
    ///
    /// impl MyDecoder {
    ///     fn new(_writer_schema: &Schema) -> Self {
    ///         MyDecoder
    ///     }
    ///
    ///     fn decode(&self, _bytes: &[u8]) -> VeniceResult<MyValue> {
    ///         Ok(MyValue)
    ///     }
    /// }
    ///
    /// fn decode(
    ///     client: &AvroFastClient,
    ///     decoders: &mut HashMap<i32, Arc<MyDecoder>>,
    ///     entity: &EntityResponse,
    /// ) -> VeniceResult<MyValue> {
    ///     let schema_id = entity.venice_avro_schema_id;
    ///     let decoder = match decoders.get(&schema_id) {
    ///         Some(decoder) => Arc::clone(decoder),
    ///         None => {
    ///             let writer_schema = client.metadata().get_value_schema(schema_id).ok_or_else(|| {
    ///                 VeniceError::SchemaError(format!("no writer schema for value schema id {schema_id}"))
    ///             })?;
    ///             let decoder = Arc::new(MyDecoder::new(&writer_schema));
    ///             decoders.insert(schema_id, Arc::clone(&decoder));
    ///             decoder
    ///         }
    ///     };
    ///     decoder.decode(&entity.avro_value)
    /// }
    ///
    /// # async fn example(client: &AvroFastClient) -> VeniceResult<()> {
    /// let mut decoders = HashMap::new();
    /// let key = VeniceKey::from_string("my_key".to_string());
    /// if let Some(entity) = client.get_entity(&key, &NoContext).await? {
    ///     let _value = decode(client, &mut decoders, &entity)?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_entity<K: VeniceKeyBound>(
        &self,
        key: &K,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<Option<EntityResponse>> {
        self.read_one(key, ctx, raw_entity()).await
    }

    /// A single get whose value `read` turns into `T` inside the request, through the retry
    /// client when long-tail retry is enabled.
    async fn read_one<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        key: &K,
        ctx: &impl RequestExtension,
        read: ValueRead<EntityResponse, T>,
    ) -> VeniceResult<Option<T>> {
        self.load_controlled(RequestType::SingleGet, 1, async {
            match self.retry_client.as_ref() {
                Some(retry) => retry.get_read(key, ctx, read).await,
                None => {
                    self.inner
                        .get_read(key, &self.inner.call_context(ctx), &*read)
                        .await
                }
            }
        })
        .await
    }

    /// Batch get returning raw [`EntityResponse`]s. Partial success is NOT
    /// allowed. Uses the retry client when long-tail retry is enabled.
    pub async fn batch_get_entities<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, EntityResponse>> {
        self.read_many(keys, ctx, raw_entity()).await
    }

    /// A batch get whose values `read` turns into `T` inside their routes, through the retry
    /// client when long-tail retry is enabled.
    async fn read_many<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
        read: ValueRead<EntityResponse, T>,
    ) -> VeniceResult<HashMap<K, T>> {
        let key_count = keys.len();
        self.load_controlled(RequestType::MultiGetStreaming, key_count, async move {
            match self.retry_client.as_ref() {
                Some(retry) => retry.batch_get_read(keys, ctx, read).await,
                None => {
                    self.inner
                        .batch_get_read(keys, &self.inner.call_context(ctx), read)
                        .await
                }
            }
        })
        .await
    }

    /// A read of each value into `V` through `reader_schema`, without its logical types. It owns
    /// a copy of the schema, since routes and retry attempts read on tasks of their own.
    ///
    /// # Errors
    /// [`VeniceError::SchemaError`] if `reader_schema` holds a union that does not hold without
    /// its logical types: see [`schema::without_logical_types`].
    fn typed_read<V: DeserializeOwned + Send + 'static>(
        &self,
        reader_schema: &Schema,
    ) -> VeniceResult<ValueRead<EntityResponse, V>> {
        let writer_schemas = Arc::clone(&self.writer_schemas);
        let reader_schema = schema::without_logical_types(reader_schema)?.into_owned();
        let names: HashMap<Name, Schema> = reader_names(&reader_schema)
            .into_iter()
            .map(|(name, schema)| (name, schema.clone()))
            .collect();
        Ok(Arc::new(move |entity: EntityResponse| {
            decode_entity_response_as(&writer_schemas, &entity, &reader_schema, &names)
        }))
    }

    /// Streaming batch get collecting raw [`EntityResponse`]s into a
    /// [`VeniceResponseMap`]. Partial success IS allowed: keys a failed route did not answer are
    /// missing, and `is_full_response` is false. Uses the retry client when long-tail retry is
    /// enabled.
    pub async fn stream_batch_get_entities<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<VeniceResponseMap<K>> {
        let key_count = keys.len();
        self.load_controlled(RequestType::MultiGetStreaming, key_count, async move {
            match self.retry_client.as_ref() {
                Some(retry) => retry.stream_batch_get(keys, ctx).await,
                None => self.inner.stream_batch_get(keys, ctx).await,
            }
        })
        .await
    }

    /// Streaming batch get returning a receiver of raw [`EntityResponse`]s as
    /// routes complete. Partial success IS allowed. Uses the retry client when
    /// long-tail retry is enabled.
    ///
    /// A failed route does not always send an error item. A route the servers reject for read
    /// quota, or a read the store-level load controller sheds, arrives as a single
    /// [`VeniceError::RateExceeded`] item, but a route that fails otherwise can leave its keys
    /// without an item while the stream still ends normally, as Java's streaming API completes
    /// without an exception when partial success is allowed. Compare the keys that arrived with
    /// the keys you asked for.
    pub async fn stream_batch_get_entities_with_receiver<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, EntityResponse>> {
        let key_count = keys.len();
        self.load_controlled_stream(
            RequestType::MultiGetStreaming,
            key_count,
            self.dispatch_stream_read(keys, ctx, raw_entity()),
        )
        .await
    }

    /// A streaming batch get whose values `read` turns into `T` inside their routes.
    async fn dispatch_stream_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        ctx: &impl RequestExtension,
        read: ValueRead<EntityResponse, T>,
    ) -> VeniceResult<StreamingHandle<K, T>> {
        match self.retry_client.as_ref() {
            Some(retry) => {
                retry
                    .stream_batch_get_with_receiver_read(keys, ctx, read)
                    .await
            }
            None => {
                self.inner
                    .stream_batch_get_with_receiver_read(keys, &self.inner.call_context(ctx), read)
                    .await
            }
        }
    }

    /// Start a read compute request: the value fields to return and the operations to run on the
    /// servers, executed for a set of keys. See [`ComputeRequestBuilder`].
    ///
    /// **Java equivalent**: `AvroGenericReadComputeStoreClient.compute()`
    pub fn compute(&self) -> ComputeRequestBuilder<'_> {
        ComputeRequestBuilder::new(self)
    }

    /// The result schemas this client's compute requests have built.
    pub(crate) fn compute_result_schemas(&self) -> &ResultSchemaCache {
        &self.compute_result_schemas
    }

    pub(crate) fn projection_field_validation_enabled(&self) -> bool {
        self.projection_field_validation_enabled
    }

    /// Server-side compute: dispatches the caller-built, Avro-encoded
    /// `ComputeRequestV3` (`compute_request_bytes`) for `value_schema_id` and
    /// returns the raw Avro result bytes per key, to be decoded with the result
    /// schema named in the request. `body_transcode_time_ns` is the time the
    /// caller spent transcoding the request body (pass 0 if none); it is
    /// reported through
    /// [`MetadataExtension::on_request_transcoded`](crate::meta::MetadataExtension::on_request_transcoded).
    /// Uses the retry client when long-tail retry is enabled.
    ///
    /// [`compute`](Self::compute) builds the request and decodes the results.
    /// See [`AvroGenericStoreClient::compute`].
    #[doc(hidden)]
    pub async fn compute_raw<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<HashMap<K, Vec<u8>>> {
        self.compute_read(
            keys,
            compute_request_bytes,
            value_schema_id,
            body_transcode_time_ns,
            ctx,
            raw_bytes(),
        )
        .await
    }

    /// [`compute_raw`](Self::compute_raw), with each result read by `read` inside its route.
    pub(crate) async fn compute_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
        read: ValueRead<Vec<u8>, T>,
    ) -> VeniceResult<HashMap<K, T>> {
        // Per-request hang protection lives at the transport layer
        // (`HyperHttpClient` enforces `request_timeout` on each POST).
        let key_count = keys.len();
        self.load_controlled(RequestType::ComputeStreaming, key_count, async move {
            match self.retry_client.as_ref() {
                Some(retry) => {
                    retry
                        .compute_read(
                            keys,
                            compute_request_bytes,
                            value_schema_id,
                            body_transcode_time_ns,
                            ctx,
                            read,
                        )
                        .await
                }
                None => {
                    self.inner
                        .compute_read(
                            keys,
                            compute_request_bytes,
                            value_schema_id,
                            body_transcode_time_ns,
                            &self.inner.call_context(ctx),
                            read,
                        )
                        .await
                }
            }
        })
        .await
    }

    /// Streaming counterpart of [`compute_raw`](Self::compute_raw): each key's raw result bytes
    /// arrive on the receiver as its route completes, and a key the store does not have arrives
    /// with `None`. Partial success IS allowed. A request the store-level load controller sheds
    /// arrives as a single [`VeniceError::RateExceeded`] item.
    ///
    /// See [`AvroGenericStoreClient::stream_compute_with_receiver`].
    #[doc(hidden)]
    pub async fn stream_compute_raw_with_receiver<K: VeniceKeyBound>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
    ) -> VeniceResult<StreamingHandle<K, Vec<u8>>> {
        self.stream_compute_read(
            keys,
            compute_request_bytes,
            value_schema_id,
            body_transcode_time_ns,
            ctx,
            raw_bytes(),
        )
        .await
    }

    /// [`stream_compute_raw_with_receiver`](Self::stream_compute_raw_with_receiver), with each
    /// result read by `read` inside its route.
    pub(crate) async fn stream_compute_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
        read: ValueRead<Vec<u8>, T>,
    ) -> VeniceResult<StreamingHandle<K, T>> {
        let key_count = keys.len();
        self.load_controlled_stream(
            RequestType::ComputeStreaming,
            key_count,
            self.dispatch_stream_compute_read(
                keys,
                compute_request_bytes,
                value_schema_id,
                body_transcode_time_ns,
                ctx,
                read,
            ),
        )
        .await
    }

    /// [`stream_compute_read`](Self::stream_compute_read), collected into a [`ResponseMap`]. A
    /// failed route leaves its keys out, a read-quota rejection included, and a request the
    /// store-level load controller sheds fails.
    pub(crate) async fn collect_compute_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
        read: ValueRead<Vec<u8>, T>,
    ) -> VeniceResult<ResponseMap<K, T>> {
        let key_count = keys.len();
        // Shed before the stream exists, as in `stream_batch_get_typed`.
        self.load_controlled(RequestType::ComputeStreaming, key_count, async move {
            let handle = self
                .dispatch_stream_compute_read(
                    keys,
                    compute_request_bytes,
                    value_schema_id,
                    body_transcode_time_ns,
                    ctx,
                    read,
                )
                .await?;
            collect_response_map(handle, key_count, "compute").await
        })
        .await
    }

    /// A streaming compute whose results `read` turns into `T` inside their routes.
    async fn dispatch_stream_compute_read<K: VeniceKeyBound, T: Send + 'static>(
        &self,
        keys: HashSet<K>,
        compute_request_bytes: Vec<u8>,
        value_schema_id: i32,
        body_transcode_time_ns: i64,
        ctx: &impl RequestExtension,
        read: ValueRead<Vec<u8>, T>,
    ) -> VeniceResult<StreamingHandle<K, T>> {
        match self.retry_client.as_ref() {
            Some(retry) => {
                retry
                    .stream_compute_with_receiver_read(
                        keys,
                        compute_request_bytes,
                        value_schema_id,
                        body_transcode_time_ns,
                        ctx,
                        read,
                    )
                    .await
            }
            None => {
                self.inner
                    .stream_compute_with_receiver_read(
                        keys,
                        compute_request_bytes,
                        value_schema_id,
                        body_transcode_time_ns,
                        &self.inner.call_context(ctx),
                        read,
                    )
                    .await
            }
        }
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

    /// [`load_controlled`](Self::load_controlled) for a streaming request: a shed request arrives
    /// the way a server's `429` does, as a single [`VeniceError::RateExceeded`] item on the stream,
    /// and a sent one is recorded as accepted when its stream ends, whatever its routes did.
    async fn load_controlled_stream<K, V>(
        &self,
        request_type: RequestType,
        key_count: usize,
        request: impl Future<Output = VeniceResult<StreamingHandle<K, V>>>,
    ) -> VeniceResult<StreamingHandle<K, V>>
    where
        K: Send + 'static,
        V: Send + 'static,
    {
        let Some(controller) = &self.store_load_controller else {
            return request.await;
        };
        if let Err(shed) = self.shed_if_overloaded(controller, request_type, key_count) {
            // Java completes the streaming callback with the exception instead of throwing.
            let (tx, rx) = mpsc::channel(1);
            let _ = tx.try_send(Err(shed));
            return Ok(StreamingHandle::new(rx, tokio::spawn(async {})));
        }
        let recorder = ResponseRecorder::new(Arc::clone(controller));
        let StreamingHandle {
            rx: mut source,
            task: producer,
        } = match request.await {
            Ok(handle) => handle,
            Err(e) => {
                recorder.record(matches!(e, VeniceError::RateExceeded));
                return Err(e);
            }
        };
        let (tx, rx) = mpsc::channel(key_count.max(1) + 1);
        let task = tokio::spawn(async move {
            let mut caller_listening = true;
            while let Some(item) = source.recv().await {
                // Keep draining after the caller drops its receiver, so the outcome is still
                // recorded when the request finishes, as Java's completion callback still runs.
                if caller_listening && tx.send(item).await.is_err() {
                    caller_listening = false;
                }
            }
            // A streaming read allows partial success, so it completes normally whatever its
            // routes did, a 429 included, and Java's controller, which hears only how a request
            // completed, records it as accepted.
            // **Java**: `LoadControlledAvroGenericStoreClient.java` lines 62-65 and 97-100,
            // `DispatchingAvroGenericStoreClient.java` lines 629-650.
            recorder.record(false);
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
            .start_request(request_type, key_count, None)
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

/// The writer schemas values are decoded with, by value schema id: each without its logical
/// types, so a value decodes into the type it is stored as, as Java returns it (see
/// [`schema::parse_without_logical_types`]). A schema without logical types is the one metadata
/// parsed.
///
/// **Java**: `AvroStoreDeserializerCache`, which keeps a deserializer per writer schema id.
struct WriterSchemas {
    metadata: Arc<RequestBasedMetadata>,
    decoding: DashMap<i32, Arc<Schema>>,
}

impl WriterSchemas {
    fn new(metadata: Arc<RequestBasedMetadata>) -> Self {
        Self {
            metadata,
            decoding: DashMap::new(),
        }
    }

    /// The schema a value written with value schema `id` is decoded with, or `None` when
    /// metadata does not hold schema `id`.
    ///
    /// # Errors
    /// [`VeniceError::SchemaError`] if the schema does not parse without its logical types.
    fn get(&self, id: i32) -> VeniceResult<Option<Arc<Schema>>> {
        if let Some(schema) = self.decoding.get(&id) {
            return Ok(Some(Arc::clone(schema.value())));
        }
        let Some(json) = self.metadata.get_value_schema_str(id) else {
            return Ok(None);
        };
        let schema = if json.contains("logicalType") {
            Arc::new(schema::parse_without_logical_types(&json).map_err(|e| {
                VeniceError::SchemaError(format!(
                    "value schema id {id} does not parse without its logical types: {e}"
                ))
            })?)
        } else {
            match self.metadata.get_value_schema(id) {
                Some(schema) => schema,
                None => return Ok(None),
            }
        };
        self.decoding.insert(id, Arc::clone(&schema));
        Ok(Some(schema))
    }
}

/// Decode one [`EntityResponse`] against the writer schema the server named.
///
/// The schema id travels with the response because Avro is untagged: a value
/// written under one schema version cannot be read with another, and reading it
/// that way misaligns every field after the first difference rather than
/// failing outright. So the id is looked up rather than assumed.
fn decode_entity_response(
    writer_schemas: &WriterSchemas,
    response: &EntityResponse,
) -> VeniceResult<AvroValue> {
    decode_with_writer_schema(
        writer_schemas.get(response.venice_avro_schema_id)?,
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

/// Collect the stream of a request that allows partial success into a [`ResponseMap`]: the values
/// found, the keys the store does not have, and whether every one of the `key_count` keys got an
/// answer. A route the servers reject for read quota leaves its keys out, as any failed route
/// does, and any other error item fails the call. Callers shed before dispatch, since on the
/// stream a shed request is the same item as a route's 429.
///
/// **Java**: a request that allows partial success completes normally whatever its routes did
/// (`DispatchingAvroGenericStoreClient.java` lines 629-650), and the collected future gets
/// `isFullResponse` false (`InternalAvroStoreClient.java` lines 99-100).
pub(crate) async fn collect_response_map<K: VeniceKeyBound, V>(
    handle: StreamingHandle<K, V>,
    key_count: usize,
    operation: &str,
) -> VeniceResult<ResponseMap<K, V>> {
    let StreamingHandle { mut rx, task } = handle;
    let mut value_map = HashMap::new();
    let mut non_existing_keys = Vec::new();
    let mut first_error = None;
    while let Some(item) = rx.recv().await {
        match item {
            Ok((key, Some(value))) => {
                value_map.insert(key, value);
            }
            Ok((key, None)) => non_existing_keys.push(key),
            Err(VeniceError::RateExceeded) => {}
            Err(e) => {
                first_error.get_or_insert(e);
            }
        }
    }
    AvroGenericStoreClient::surface_orchestrator_panic(task.await, operation)?;
    if let Some(e) = first_error {
        return Err(e);
    }
    let is_full_response = value_map.len() + non_existing_keys.len() == key_count;
    Ok(ResponseMap {
        value_map,
        non_existing_keys,
        is_full_response,
    })
}

/// [`decode_entity_response`], then resolution to `reader_schema` and deserialization into `V`.
/// `names` holds the named types `reader_schema` defines (see [`reader_names`]).
fn decode_entity_response_as<V: DeserializeOwned, S: Borrow<Schema> + Debug>(
    writer_schemas: &WriterSchemas,
    response: &EntityResponse,
    reader_schema: &Schema,
    names: &HashMap<Name, S>,
) -> VeniceResult<V> {
    let value = decode_entity_response(writer_schemas, response)?;
    read_as(value, reader_schema, names, response.venice_avro_schema_id)
}

/// The named types `reader_schema` defines, for [`read_as`]. Empty when the schema's names do not
/// resolve, in which case resolving a value to the schema fails and reports why.
fn reader_names(reader_schema: &Schema) -> HashMap<Name, &Schema> {
    ResolvedSchema::try_from(reader_schema)
        .map(|resolved| resolved.get_names().clone())
        .unwrap_or_default()
}

/// The half of [`decode_entity_response_as`] that does not need a client: resolve a value
/// decoded against writer schema `schema_id` to `reader_schema`, then deserialize it into `V`.
fn read_as<V: DeserializeOwned, S: Borrow<Schema> + Debug>(
    value: AvroValue,
    reader_schema: &Schema,
    names: &HashMap<Name, S>,
    schema_id: i32,
) -> VeniceResult<V> {
    let cannot_resolve = |e: &dyn std::fmt::Display| {
        VeniceError::SchemaError(format!(
            "value schema id {schema_id} cannot be resolved to the reader schema: {e}"
        ))
    };
    check_conversions(&value, reader_schema, names, &reader_schema.namespace(), "")
        .map_err(|e| cannot_resolve(&e))?;
    let resolved = value
        .resolve(reader_schema)
        .map_err(|e| cannot_resolve(&e))?;
    apache_avro::from_value(&resolved).map_err(|e| {
        VeniceError::DeserializationError(format!(
            "the value does not fit the requested type: {e} (value schema id {schema_id})"
        ))
    })
}

/// Rejects a conversion that `Value::resolve` in apache-avro 0.17 performs but Avro's resolution
/// rules do not allow, so that a value cannot change on its way into the reader type. Neither
/// schema has logical types by then, so apache-avro's logical-type resolution, which reads a
/// `fixed` or `bytes` as a `decimal` whatever the decimal is stored as, never runs. The resolver
/// casts a `long` read as an `int` with `as i32`, so an out-of-range value wraps; it narrows a
/// `double` read as a `float`; and it reads an array of bytes as `bytes`, a `fixed` or `bytes`
/// as one another or as a `string`, a `string` as an enum and a map as a record. Avro allows only
/// `int` to `long`, `float` or `double`, `long` to `float` or `double`, `float` to `double`, and
/// `string` and `bytes` to each other.
///
/// The decoded value is walked the way the resolver walks it, so only data that takes a
/// disallowed path fails, as in Java's resolving decoder, where an incompatible writer union
/// branch or array item type fails only when the data holds one. A field the writer did not have
/// is filled from the reader's default and not checked. Where the resolver picks a reader union
/// branch that needs a disallowed conversion, such as `int` for a `long` while `double` follows,
/// the read fails, where Java would pick the branch the value can be promoted to.
///
/// **Java**: `ResolvingDecoder` fails with `AvroTypeException` ("Found long, expecting int").
fn check_conversions<S: Borrow<Schema> + Debug>(
    value: &AvroValue,
    reader: &Schema,
    names: &HashMap<Name, S>,
    namespace: &Namespace,
    path: &str,
) -> Result<(), String> {
    let value = match (value, reader) {
        (AvroValue::Union(_, inner), reader) if !matches!(reader, Schema::Union(_)) => &**inner,
        _ => value,
    };
    let disallowed = |writer: &str, reader: &str| {
        let at = if path.is_empty() { "the value" } else { path };
        Err(format!("{at}: a {writer} cannot be read as {reader}"))
    };
    match (reader, value) {
        (Schema::Ref { name }, _) => {
            let name = name.fully_qualified_name(namespace);
            match names.get(&name) {
                Some(schema) => {
                    check_conversions(value, schema.borrow(), names, &name.namespace, path)
                }
                // The resolver fails on it and says why.
                None => Ok(()),
            }
        }
        (Schema::Int, AvroValue::Long(_)) => disallowed("long", "an int"),
        (Schema::Float, AvroValue::Double(_)) => disallowed("double", "a float"),
        (Schema::Bytes, AvroValue::Array(_)) => disallowed("array", "bytes"),
        (Schema::String, AvroValue::Fixed(..)) => disallowed("fixed", "a string"),
        (Schema::Fixed(_), AvroValue::String(_)) => disallowed("string", "a fixed"),
        (Schema::Fixed(_), AvroValue::Bytes(_)) => disallowed("bytes", "a fixed"),
        (Schema::Enum(_), AvroValue::String(_)) => disallowed("string", "an enum"),
        (Schema::Record(_), AvroValue::Map(_)) => disallowed("map", "a record"),
        (Schema::Record(record), AvroValue::Record(fields)) => {
            for field in &record.fields {
                if let Some((_, field_value)) = fields.iter().find(|(name, _)| *name == field.name)
                {
                    let path = if path.is_empty() {
                        field.name.clone()
                    } else {
                        format!("{path}.{}", field.name)
                    };
                    check_conversions(field_value, &field.schema, names, namespace, &path)?;
                }
            }
            Ok(())
        }
        (Schema::Array(array), AvroValue::Array(items)) => items.iter().try_for_each(|item| {
            check_conversions(item, &array.items, names, namespace, &format!("{path}[]"))
        }),
        (Schema::Map(map), AvroValue::Map(entries)) => entries.values().try_for_each(|entry| {
            check_conversions(entry, &map.types, names, namespace, &format!("{path}{{}}"))
        }),
        (Schema::Union(union), _) => {
            let value = match value {
                AvroValue::Union(_, inner) => &**inner,
                other => other,
            };
            // The branch the resolver picks. None fails the resolution anyway.
            match union.find_schema_with_known_schemata(value, Some(names), namespace) {
                Some((_, branch)) => check_conversions(value, branch, names, namespace, path),
                None => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
#[path = "avro_fast_client_tests.rs"]
mod tests;
