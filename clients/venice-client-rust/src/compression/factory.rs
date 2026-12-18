//! Factory for creating and managing Venice compressor instances.
//!
//! **Java equivalent**: `com.linkedin.venice.compression.CompressorFactory`

use super::{
    compressor::VeniceCompressor, gzip::GzipCompressor, noop::NoopCompressor,
    strategy::CompressionStrategy, zstd_with_dict::ZstdWithDictCompressor,
};
use crate::error::{VeniceError, VeniceResult};
use dashmap::DashMap;
use std::sync::Arc;

/// Maximum ZSTD compression level, matching Java's `Zstd.maxCompressionLevel()` (22).
pub const ZSTD_MAX_COMPRESSION_LEVEL: i32 = 22;

/// Factory that creates and caches Venice compressors.
///
/// - `NO_OP` and `GZIP` compressors are shared singletons.
/// - `ZSTD_WITH_DICT` compressors are keyed by Kafka topic and created on first use.
///
/// **Java equivalent**: `com.linkedin.venice.compression.CompressorFactory`
pub struct CompressorFactory {
    noop_compressor: Arc<dyn VeniceCompressor>,
    gzip_compressor: Arc<dyn VeniceCompressor>,
    version_specific: DashMap<String, Arc<dyn VeniceCompressor>>,
}

impl CompressorFactory {
    /// Creates a new `CompressorFactory` with singleton NO_OP and GZIP compressors.
    pub fn new() -> Self {
        Self {
            noop_compressor: Arc::new(NoopCompressor),
            gzip_compressor: Arc::new(GzipCompressor),
            version_specific: DashMap::new(),
        }
    }

    /// Returns the shared singleton compressor for the given strategy.
    ///
    /// Returns an error for `ZSTD_WITH_DICT` (use
    /// [`create_version_specific_compressor_if_not_exist`](Self::create_version_specific_compressor_if_not_exist) instead) and for
    /// the deprecated `ZSTD` (without dictionary).
    ///
    /// **Java equivalent**: `getCompressor(CompressionStrategy)`
    pub fn get_compressor(
        &self,
        strategy: CompressionStrategy,
    ) -> VeniceResult<Arc<dyn VeniceCompressor>> {
        match strategy {
            CompressionStrategy::NoOp => Ok(Arc::clone(&self.noop_compressor)),
            CompressionStrategy::Gzip => Ok(Arc::clone(&self.gzip_compressor)),
            CompressionStrategy::ZstdWithDict => Err(VeniceError::ClientException(format!(
                "For {}, please call create_version_specific_compressor_if_not_exist.",
                strategy
            ))),
            CompressionStrategy::Zstd => Err(VeniceError::ClientException(format!(
                "Unsupported compression strategy: {}",
                strategy
            ))),
        }
    }

    /// Creates (or returns the cached) ZSTD-with-dictionary compressor for `kafka_topic`.
    ///
    /// Uses [`ZSTD_MAX_COMPRESSION_LEVEL`] (22) as the default level.
    /// For `NO_OP` and `GZIP`, delegates to [`get_compressor`](Self::get_compressor).
    ///
    /// **Java equivalent**: `createVersionSpecificCompressorIfNotExist(CompressionStrategy, String, byte[])`
    pub fn create_version_specific_compressor_if_not_exist(
        &self,
        strategy: CompressionStrategy,
        resource_name: &str,
        dictionary: &[u8],
    ) -> VeniceResult<Arc<dyn VeniceCompressor>> {
        self.create_version_specific_compressor_if_not_exist_with_level(
            strategy,
            resource_name,
            dictionary,
            ZSTD_MAX_COMPRESSION_LEVEL,
        )
    }

    /// Creates (or returns the cached) ZSTD-with-dictionary compressor for `kafka_topic`
    /// at the specified compression `level`.
    ///
    /// Fails, and caches nothing, when the dictionary is empty or zstd cannot load it.
    ///
    /// **Java equivalent**: `createVersionSpecificCompressorIfNotExist(CompressionStrategy, String, byte[], int)`
    pub fn create_version_specific_compressor_if_not_exist_with_level(
        &self,
        strategy: CompressionStrategy,
        resource_name: &str,
        dictionary: &[u8],
        level: i32,
    ) -> VeniceResult<Arc<dyn VeniceCompressor>> {
        match strategy {
            CompressionStrategy::ZstdWithDict => {
                if dictionary.is_empty() {
                    return Err(VeniceError::ClientException(
                        "Null/empty dictionary with ZSTD_WITH_DICT compression strategy is not supported.".to_string(),
                    ));
                }
                // Built before it is inserted, so a dictionary zstd cannot load fails this call and
                // is not cached. **Java**: `computeIfAbsent` records no mapping when the mapping
                // function throws.
                let entry = self
                    .version_specific
                    .entry(resource_name.to_string())
                    .or_try_insert_with(|| {
                        self.create_compressor_with_dictionary(dictionary.to_vec(), level)
                    })?;
                Ok(Arc::clone(&*entry))
            }
            _ => self.get_compressor(strategy),
        }
    }

    /// Returns the cached version-specific compressor for `kafka_topic`, if one exists.
    ///
    /// **Java equivalent**: `getVersionSpecificCompressor(String kafkaTopic)`
    pub fn get_version_specific_compressor(
        &self,
        resource_name: &str,
    ) -> Option<Arc<dyn VeniceCompressor>> {
        self.version_specific
            .get(resource_name)
            .map(|v| Arc::clone(&*v))
    }

    /// Removes and drops the cached compressor for `kafka_topic`.
    ///
    /// **Java equivalent**: `removeVersionSpecificCompressor(String kafkaTopic)`
    pub fn remove_version_specific_compressor(&self, resource_name: &str) {
        self.version_specific.remove(resource_name);
    }

    /// Returns `true` if a version-specific compressor is cached for `kafka_topic`.
    ///
    /// **Java equivalent**: `versionSpecificCompressorExists(String kafkaTopic)`
    pub fn version_specific_compressor_exists(&self, resource_name: &str) -> bool {
        self.version_specific.contains_key(resource_name)
    }

    /// Creates a new (uncached) ZSTD-with-dictionary compressor.
    ///
    /// # Errors
    ///
    /// Returns an error if zstd cannot load the dictionary; see [`ZstdWithDictCompressor::new`].
    ///
    /// **Java equivalent**: `createCompressorWithDictionary(byte[] dictionary, int level)`
    pub fn create_compressor_with_dictionary(
        &self,
        dictionary: Vec<u8>,
        level: i32,
    ) -> VeniceResult<Arc<dyn VeniceCompressor>> {
        Ok(Arc::new(ZstdWithDictCompressor::new(dictionary, level)?) as Arc<dyn VeniceCompressor>)
    }
}

impl Default for CompressorFactory {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_test_dictionary() -> Vec<u8> {
        let samples: Vec<Vec<u8>> = (0..50)
            .map(|i| format!("sample_data_entry_{:04}", i).into_bytes())
            .collect();
        let sample_refs: Vec<&[u8]> = samples.iter().map(|s| s.as_slice()).collect();
        zstd::dict::from_samples(&sample_refs, 1024).expect("failed to build test dictionary")
    }

    #[test]
    fn test_get_noop_compressor() {
        let factory = CompressorFactory::new();
        let c = factory.get_compressor(CompressionStrategy::NoOp).unwrap();
        assert_eq!(c.compression_strategy(), CompressionStrategy::NoOp);
    }

    #[test]
    fn test_get_gzip_compressor() {
        let factory = CompressorFactory::new();
        let c = factory.get_compressor(CompressionStrategy::Gzip).unwrap();
        assert_eq!(c.compression_strategy(), CompressionStrategy::Gzip);
    }

    #[test]
    fn test_get_zstd_with_dict_requires_version_specific() {
        let factory = CompressorFactory::new();
        assert!(
            factory
                .get_compressor(CompressionStrategy::ZstdWithDict)
                .is_err()
        );
    }

    #[test]
    fn test_get_zstd_unsupported() {
        let factory = CompressorFactory::new();
        assert!(factory.get_compressor(CompressionStrategy::Zstd).is_err());
    }

    #[test]
    fn test_create_version_specific_compressor() {
        let factory = CompressorFactory::new();
        let dict = make_test_dictionary();
        let c = factory
            .create_version_specific_compressor_if_not_exist(
                CompressionStrategy::ZstdWithDict,
                "test_store_v1",
                &dict,
            )
            .unwrap();
        assert_eq!(c.compression_strategy(), CompressionStrategy::ZstdWithDict);
        assert!(factory.version_specific_compressor_exists("test_store_v1"));
    }

    #[test]
    fn test_version_specific_compressor_is_cached() {
        let factory = CompressorFactory::new();
        let dict = make_test_dictionary();
        let c1 = factory
            .create_version_specific_compressor_if_not_exist(
                CompressionStrategy::ZstdWithDict,
                "cached_topic",
                &dict,
            )
            .unwrap();
        let c2 = factory
            .create_version_specific_compressor_if_not_exist(
                CompressionStrategy::ZstdWithDict,
                "cached_topic",
                &dict,
            )
            .unwrap();
        assert!(Arc::ptr_eq(&c1, &c2));
    }

    #[test]
    fn test_remove_version_specific_compressor() {
        let factory = CompressorFactory::new();
        let dict = make_test_dictionary();
        factory
            .create_version_specific_compressor_if_not_exist(
                CompressionStrategy::ZstdWithDict,
                "remove_me",
                &dict,
            )
            .unwrap();
        assert!(factory.version_specific_compressor_exists("remove_me"));
        factory.remove_version_specific_compressor("remove_me");
        assert!(!factory.version_specific_compressor_exists("remove_me"));
    }

    #[test]
    fn test_create_version_specific_empty_dict_fails() {
        let factory = CompressorFactory::new();
        assert!(
            factory
                .create_version_specific_compressor_if_not_exist(
                    CompressionStrategy::ZstdWithDict,
                    "bad_topic",
                    &[],
                )
                .is_err()
        );
    }

    #[test]
    fn test_create_version_specific_corrupt_dict_fails_without_caching() {
        let factory = CompressorFactory::new();
        // A dictionary cut short in transit: zstd reads its magic number and then cannot load
        // the entropy tables that should follow.
        let mut dict = make_test_dictionary();
        dict.truncate(16);
        assert!(
            factory
                .create_version_specific_compressor_if_not_exist(
                    CompressionStrategy::ZstdWithDict,
                    "corrupt_topic",
                    &dict,
                )
                .is_err()
        );
        assert!(!factory.version_specific_compressor_exists("corrupt_topic"));
    }

    #[test]
    fn test_get_version_specific_compressor_missing() {
        let factory = CompressorFactory::new();
        assert!(
            factory
                .get_version_specific_compressor("nonexistent")
                .is_none()
        );
    }

    #[test]
    fn test_create_compressor_with_dictionary() {
        let factory = CompressorFactory::new();
        let dict = make_test_dictionary();
        let c = factory.create_compressor_with_dictionary(dict, 3).unwrap();
        assert_eq!(c.compression_strategy(), CompressionStrategy::ZstdWithDict);
    }

    #[test]
    fn test_noop_roundtrip_via_factory() {
        let factory = CompressorFactory::new();
        let c = factory.get_compressor(CompressionStrategy::NoOp).unwrap();
        let data = b"roundtrip test";
        let compressed = c.compress(data).unwrap();
        let decompressed = c.decompress(&compressed).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_gzip_roundtrip_via_factory() {
        let factory = CompressorFactory::new();
        let c = factory.get_compressor(CompressionStrategy::Gzip).unwrap();
        let data = b"gzip roundtrip test";
        let compressed = c.compress(data).unwrap();
        let decompressed = c.decompress(&compressed).unwrap();
        assert_eq!(decompressed, data);
    }
}
