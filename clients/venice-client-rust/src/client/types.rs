use crate::error::{VeniceError, VeniceResult};
use crate::schema::serialize_key;
use apache_avro::Schema;
use std::collections::HashMap;
use std::hash::Hash;
use tokio::sync::mpsc;

/// Converts a key from the caller's encoding into the store's Avro key bytes.
///
/// Stores whose keys are not written by the caller as Avro (for example keys
/// held in another serialization format) provide one through
/// [`MetadataExtension::key_transcoder`](crate::meta::MetadataExtension::key_transcoder).
pub trait KeyTranscoder: Send + Sync {
    /// Transcode `key_bytes` into Avro binary bytes matching the store's key schema.
    fn transcode_key(&self, key_bytes: &[u8]) -> VeniceResult<Vec<u8>>;
}

/// Carries the serialization strategy for a key at routing time.
///
/// Primitive key stores provide a [`Schema`] for serde-based Avro encoding.
/// Stores with a [`KeyTranscoder`] provide it for keys that arrive in another
/// encoding. The caller constructs the appropriate variant once and passes it
/// through to [`VeniceKeyBound::serialize_for_routing`].
pub enum KeySerializer<'a> {
    /// Serde/Avro path — used by [`VeniceKey`] (primitive keys).
    /// Holds an `Arc<Schema>` because the key schema is fetched from metadata
    /// as an `Arc` and must stay alive for the duration of serialization.
    Schema(std::sync::Arc<Schema>),
    /// Key transcoder — used by key types whose bytes need transcoding to Avro.
    Transcoder(&'a dyn KeyTranscoder),
}

/// Trait for types usable as Venice store keys.
///
/// [`VeniceKey<K>`] (primitive keys) implements this trait. Bare types like
/// `String` or `i64` are **not** accepted — callers must wrap them in a key
/// struct.
///
/// Bundles the bounds required by:
/// - Routing dedup and key snapshot (`Clone + PartialEq`)
/// - Result collection in `HashMap` (`Eq + Hash`)
/// - Async dispatch across `tokio::spawn` (`Send + Sync + 'static`)
/// - Key serialization for routing (`serialize_for_routing`)
pub trait VeniceKeyBound: Clone + PartialEq + Eq + std::hash::Hash + Send + Sync + 'static {
    /// Serialize this key to Avro binary bytes for routing.
    ///
    /// For primitive keys ([`VeniceKey`]), expects [`KeySerializer::Schema`] and
    /// delegates to serde/Avro serialization. Key types in other encodings
    /// expect [`KeySerializer::Transcoder`].
    fn serialize_for_routing(&self, serializer: &KeySerializer<'_>) -> VeniceResult<Vec<u8>>;
}

// No blanket impl — bare types like String are not accepted.

// ---------------------------------------------------------------------------
// VeniceKey<K> — wrapper for primitive keys (String, i64, i32, etc.)
// ---------------------------------------------------------------------------

/// Wrapper for **primitive Venice keys** (`String`, `i64`, `i32`, etc.).
///
/// Hash/Eq delegate to `K`'s native implementations.
///
/// # Construction
///
/// ```ignore
/// let key = VeniceKey::from_string("my_key".to_string());
/// let key = VeniceKey::from_i64(9876543210);
/// ```
///
/// No client reference needed at construction time.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct VeniceKey<K> {
    /// The original key (String, i32, i64, etc.).
    inner: K,
}

impl<K> VeniceKey<K> {
    /// Create a `VeniceKey` wrapping any serializable key.
    pub fn new(inner: K) -> Self {
        Self { inner }
    }

    /// Get a reference to the inner key value.
    pub fn inner(&self) -> &K {
        &self.inner
    }

    /// Consume this VeniceKey and return its inner value.
    pub fn into_inner(self) -> K {
        self.inner
    }
}

impl VeniceKey<String> {
    /// Create a `VeniceKey` wrapping a `String`.
    pub fn from_string(v: String) -> Self {
        Self { inner: v }
    }
}

impl VeniceKey<i64> {
    /// Create a `VeniceKey` wrapping an `i64`.
    pub fn from_i64(v: i64) -> Self {
        Self { inner: v }
    }
}

impl VeniceKey<i32> {
    /// Create a `VeniceKey` wrapping an `i32`.
    pub fn from_i32(v: i32) -> Self {
        Self { inner: v }
    }
}

impl<K> VeniceKeyBound for VeniceKey<K>
where
    K: serde::Serialize + Clone + PartialEq + Eq + Hash + Send + Sync + 'static,
{
    fn serialize_for_routing(&self, serializer: &KeySerializer<'_>) -> VeniceResult<Vec<u8>> {
        match serializer {
            KeySerializer::Schema(schema) => serialize_key(schema.as_ref(), &self.inner),
            KeySerializer::Transcoder(_) => Err(VeniceError::ClientException(
                "VeniceKey (primitive) cannot be serialized with a key transcoder".to_string(),
            )),
        }
    }
}

// -- Serialize — delegate to inner K --

impl<K: serde::Serialize> serde::Serialize for VeniceKey<K> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.inner.serialize(serializer)
    }
}

// ---------------------------------------------------------------------------
// Streaming types and response map
// ---------------------------------------------------------------------------

/// A single streamed result item: a key paired with its deserialized value
/// (`Some(V)` if found, `None` if the key does not exist in the store).
pub type StreamingResultItem<K, V> = VeniceResult<(K, Option<V>)>;

/// Receiver end of a streaming batch-get channel.
pub type StreamingReceiver<K, V> = mpsc::Receiver<StreamingResultItem<K, V>>;

/// Handle to a streaming batch-get operation.
///
/// Holds both the receiver (for consuming streamed results) and the join handle
/// of the background task producing them. The join handle lets consumers detect
/// abnormal termination — if `rx.recv()` returns `None` but the task resolved to
/// `Err(JoinError)`, the stream ended because the producer died (panic / abort),
/// not because it finished normally.
#[derive(Debug)]
pub struct StreamingHandle<K, V> {
    /// Receiver end of the streaming channel.
    pub rx: StreamingReceiver<K, V>,
    /// Handle to the background task producing results.
    pub task: tokio::task::JoinHandle<()>,
}

impl<K, V> StreamingHandle<K, V> {
    /// Construct a new handle from the receiver and producer task.
    pub fn new(rx: StreamingReceiver<K, V>, task: tokio::task::JoinHandle<()>) -> Self {
        Self { rx, task }
    }
}

/// Public response from a batch-get or streaming batch-get operation.
///
/// Like [`super::VeniceResponseMap`] but with deserialized values of type `V`
/// instead of raw [`super::EntityResponse`] bytes.
#[derive(Debug)]
pub struct ResponseMap<K, V> {
    /// Keys with values found — maps original key to its deserialized value.
    pub value_map: HashMap<K, V>,

    /// Keys not found in the store (server returned null/no value).
    pub non_existing_keys: Vec<K>,

    /// Whether all keys got a response (found or not found).
    /// `true` if `value_map.len() + non_existing_keys.len() == total_key_count`.
    pub is_full_response: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    // -- VeniceKey tests --

    #[test]
    fn test_venice_inner_key_from_string() {
        let key = VeniceKey::from_string("hello".to_string());
        assert_eq!(key.inner(), "hello");
    }

    #[test]
    fn test_venice_key_into_inner_from_string() {
        let key = VeniceKey::from_string("hello".to_string());
        assert_eq!(key.into_inner(), "hello");
    }
    #[test]
    fn test_venice_key_from_i64() {
        let key = VeniceKey::from_i64(42);
        assert_eq!(*key.inner(), 42i64);
    }

    #[test]
    fn test_venice_key_from_i32() {
        let key = VeniceKey::from_i32(7);
        assert_eq!(*key.inner(), 7i32);
    }

    #[test]
    fn test_venice_key_hash_eq() {
        let k1 = VeniceKey::from_string("abc".to_string());
        let k2 = VeniceKey::from_string("abc".to_string());
        let k3 = VeniceKey::from_string("xyz".to_string());

        assert_eq!(k1, k2);
        assert_ne!(k1, k3);

        // Hash consistency
        let mut set = HashSet::new();
        set.insert(k1.clone());
        assert!(set.contains(&k2));
        assert!(!set.contains(&k3));
    }

    #[test]
    fn test_venice_key_clone() {
        let key = VeniceKey::from_string("test".to_string());
        let cloned = key.clone();
        assert_eq!(cloned.inner(), key.inner());
    }

    #[test]
    fn test_venice_key_serialize_delegates_to_inner() {
        let key = VeniceKey::from_string("hello".to_string());
        let json = serde_json::to_string(&key).unwrap();
        assert_eq!(json, r#""hello""#);

        let key = VeniceKey::from_i64(42);
        let json = serde_json::to_string(&key).unwrap();
        assert_eq!(json, "42");
    }
}
