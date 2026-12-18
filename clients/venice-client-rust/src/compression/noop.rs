//! No-op compressor: passes data through unchanged.
//!
//! **Java equivalent**: `com.linkedin.venice.compression.NoopCompressor`

use super::CompressionStrategy;
use super::compressor::{SCHEMA_HEADER_LENGTH, VeniceCompressor};
use crate::error::{VeniceError, VeniceResult};

/// A compressor that performs no compression or decompression.
///
/// All compress operations return a copy of the input. All decompress operations
/// return a copy of the requested slice. `compress_with_prefix` is only supported
/// with `prefix_len == 0`.
///
/// **Java equivalent**: `com.linkedin.venice.compression.NoopCompressor`
pub struct NoopCompressor;

impl VeniceCompressor for NoopCompressor {
    fn compression_strategy(&self) -> CompressionStrategy {
        CompressionStrategy::NoOp
    }

    fn compress(&self, data: &[u8]) -> VeniceResult<Vec<u8>> {
        Ok(data.to_vec())
    }

    fn compress_with_prefix(&self, data: &[u8], prefix_len: usize) -> VeniceResult<Vec<u8>> {
        if prefix_len != 0 {
            return Err(VeniceError::ClientException(
                "Compression with front padding is not supported for NO_OP.".to_string(),
            ));
        }
        Ok(data.to_vec())
    }

    fn decompress(&self, data: &[u8]) -> VeniceResult<Vec<u8>> {
        Ok(data.to_vec())
    }

    /// Prepends `schema_header` (big-endian) to the slice `data[offset..offset+length]`.
    ///
    /// The Java implementation performs a zero-copy write by requiring `offset >= 4`
    /// and writing into the backing array. This Rust implementation always copies.
    fn decompress_and_prepend_schema_header(
        &self,
        data: &[u8],
        offset: usize,
        length: usize,
        schema_header: i32,
    ) -> VeniceResult<Vec<u8>> {
        let slice = data.get(offset..offset + length).ok_or_else(|| {
            VeniceError::DeserializationError(format!(
                "decompress_and_prepend_schema_header: offset={offset} length={length} \
                 out of bounds for data len={}",
                data.len()
            ))
        })?;
        let mut result = Vec::with_capacity(SCHEMA_HEADER_LENGTH + length);
        result.extend_from_slice(&schema_header.to_be_bytes());
        result.extend_from_slice(slice);
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compress_roundtrip() {
        let c = NoopCompressor;
        let data = b"hello venice";
        let compressed = c.compress(data).unwrap();
        assert_eq!(compressed, data);
        let decompressed = c.decompress(&compressed).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_compress_with_prefix_zero() {
        let c = NoopCompressor;
        let data = b"test";
        let out = c.compress_with_prefix(data, 0).unwrap();
        assert_eq!(out, data);
    }

    #[test]
    fn test_compress_with_prefix_nonzero_fails() {
        let c = NoopCompressor;
        assert!(c.compress_with_prefix(b"test", 4).is_err());
    }

    #[test]
    fn test_decompress_slice() {
        let c = NoopCompressor;
        let data = b"__hello__";
        let out = c.decompress_slice(data, 2, 5).unwrap();
        assert_eq!(out, b"hello");
    }

    #[test]
    fn test_decompress_and_prepend_schema_header() {
        let c = NoopCompressor;
        let data = b"world";
        let out = c
            .decompress_and_prepend_schema_header(data, 0, 5, 42)
            .unwrap();
        assert_eq!(&out[..4], &42i32.to_be_bytes());
        assert_eq!(&out[4..], b"world");
    }
}
