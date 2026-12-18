//! Extension point for per-store state that follows metadata refreshes.
//!
//! A [`MetadataExtensionFactory`] configured on the client config
//! (`ClientConfigBuilder::metadata_extension_factory`) creates one
//! [`MetadataExtension`] per [`RequestBasedMetadata`] instance. The metadata
//! layer notifies the extension after every metadata refresh and, when the
//! extension provides one, uses its [`KeyTranscoder`] to serialize keys. The
//! client reports the time each request spent transcoding to the extension.
//!
//! Typical uses are caches derived from the store's value schemas, for example
//! converters from Avro into another serialization format.
//!
//! [`RequestBasedMetadata`]: crate::meta::RequestBasedMetadata

use crate::client::KeyTranscoder;
use crate::client::request_context::RequestType;
use async_trait::async_trait;
use std::any::Any;
use std::sync::Arc;

/// Per-store state kept up to date by the metadata layer.
#[async_trait]
pub trait MetadataExtension: Send + Sync + 'static {
    /// Called after each metadata refresh with the highest value schema ID the
    /// store has registered.
    ///
    /// Runs inside the refresh, after the new schemas and routing information
    /// are published. Implementations decide themselves whether anything
    /// changed since the previous call. To follow the store's current version
    /// and store-level configuration, register a
    /// [`StoreVersionSwitchListener`](crate::meta::StoreVersionSwitchListener) or a
    /// [`StoreConfigChangeListener`](crate::meta::StoreConfigChangeListener).
    async fn on_metadata_refreshed(&self, max_value_schema_id: i32);

    /// Transcoder for keys that are not given as Avro values. When this returns
    /// `Some`, key serialization uses
    /// [`KeySerializer::Transcoder`](crate::client::KeySerializer::Transcoder)
    /// instead of the key schema.
    fn key_transcoder(&self) -> Option<&dyn KeyTranscoder> {
        None
    }

    /// Called once per request that spent time transcoding, with the total in
    /// milliseconds: the time the request's keys spent in
    /// [`key_transcoder`](Self::key_transcoder), plus the request-body
    /// transcoding time a compute caller passed in. Not called when the total
    /// is zero.
    ///
    /// The client records no metric for this time itself, so an extension that
    /// transcodes can record one here. The default does nothing.
    fn on_request_transcoded(&self, request_type: RequestType, transcode_time_ms: f64) {
        let _ = (request_type, transcode_time_ms);
    }

    /// Access to the concrete type, for the code that installed the extension.
    fn as_any(&self) -> &dyn Any;
}

/// Creates the [`MetadataExtension`] for each metadata instance.
pub trait MetadataExtensionFactory: Send + Sync + std::fmt::Debug + 'static {
    /// Create the extension for `store_name`.
    fn create(&self, store_name: &str) -> Arc<dyn MetadataExtension>;
}

/// Test doubles for the extension seam.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::error::VeniceResult;
    use std::sync::Mutex;

    /// A key type whose bytes go through the key transcoder.
    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    pub(crate) struct TranscodedKey(pub(crate) Vec<u8>);

    impl crate::client::VeniceKeyBound for TranscodedKey {
        fn serialize_for_routing(
            &self,
            serializer: &crate::client::KeySerializer<'_>,
        ) -> VeniceResult<Vec<u8>> {
            match serializer {
                crate::client::KeySerializer::Transcoder(transcoder) => {
                    transcoder.transcode_key(&self.0)
                }
                crate::client::KeySerializer::Schema(_) => {
                    Err(crate::error::VeniceError::ClientException(
                        "TranscodedKey needs a key transcoder".to_string(),
                    ))
                }
            }
        }
    }

    /// Key transcoder that prefixes the key bytes with [`Self::PREFIX`].
    pub(crate) struct PrefixKeyTranscoder;

    impl PrefixKeyTranscoder {
        pub(crate) const PREFIX: u8 = 0xAB;
    }

    impl KeyTranscoder for PrefixKeyTranscoder {
        fn transcode_key(&self, key_bytes: &[u8]) -> VeniceResult<Vec<u8>> {
            let mut out = Vec::with_capacity(key_bytes.len() + 1);
            out.push(Self::PREFIX);
            out.extend_from_slice(key_bytes);
            Ok(out)
        }
    }

    /// Extension that records every refresh notification and optionally
    /// provides a [`PrefixKeyTranscoder`].
    pub(crate) struct RecordingExtension {
        pub(crate) store_name: String,
        pub(crate) refreshed: Mutex<Vec<i32>>,
        /// Every `on_request_transcoded` call, in order.
        pub(crate) transcoded: Mutex<Vec<(RequestType, f64)>>,
        key_transcoder: Option<PrefixKeyTranscoder>,
    }

    #[async_trait]
    impl MetadataExtension for RecordingExtension {
        async fn on_metadata_refreshed(&self, max_value_schema_id: i32) {
            self.refreshed.lock().unwrap().push(max_value_schema_id);
        }

        fn key_transcoder(&self) -> Option<&dyn KeyTranscoder> {
            self.key_transcoder
                .as_ref()
                .map(|transcoder| transcoder as &dyn KeyTranscoder)
        }

        fn on_request_transcoded(&self, request_type: RequestType, transcode_time_ms: f64) {
            self.transcoded
                .lock()
                .unwrap()
                .push((request_type, transcode_time_ms));
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    /// Factory for [`RecordingExtension`]s.
    #[derive(Debug, Default)]
    pub(crate) struct RecordingExtensionFactory {
        pub(crate) with_key_transcoder: bool,
    }

    impl MetadataExtensionFactory for RecordingExtensionFactory {
        fn create(&self, store_name: &str) -> Arc<dyn MetadataExtension> {
            Arc::new(RecordingExtension {
                store_name: store_name.to_string(),
                refreshed: Mutex::new(Vec::new()),
                transcoded: Mutex::new(Vec::new()),
                key_transcoder: self.with_key_transcoder.then_some(PrefixKeyTranscoder),
            })
        }
    }

    /// The [`RecordingExtension`] installed on `metadata`.
    pub(crate) fn recording_extension(
        metadata: &crate::meta::RequestBasedMetadata,
    ) -> &RecordingExtension {
        metadata
            .extension()
            .expect("metadata was built with a RecordingExtensionFactory")
            .as_any()
            .downcast_ref::<RecordingExtension>()
            .expect("extension is a RecordingExtension")
    }
}
