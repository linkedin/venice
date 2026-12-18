//! Core `VeniceCompressor` trait.
//!
//! **Java equivalent**: `com.linkedin.venice.compression.VeniceCompressor`

use super::CompressionStrategy;
use crate::error::{VeniceError, VeniceResult};

/// Length of the schema header prepended to decompressed payloads (4 bytes = one `i32`).
///
/// **Java equivalent**: `ByteUtils.SIZE_OF_INT`
pub const SCHEMA_HEADER_LENGTH: usize = 4;

/// Trait for Venice compression and decompression operations.
///
/// All implementations must be `Send + Sync` so they can be shared across threads
/// via `Arc<dyn VeniceCompressor>`.
///
/// **Java equivalent**: `com.linkedin.venice.compression.VeniceCompressor` (abstract class)
pub trait VeniceCompressor: Send + Sync {
    /// Returns the compression strategy implemented by this compressor.
    fn compression_strategy(&self) -> CompressionStrategy;

    /// Compresses `data` and returns the compressed bytes.
    ///
    /// **Java equivalent**: `compress(byte[] data)`
    fn compress(&self, data: &[u8]) -> VeniceResult<Vec<u8>>;

    /// Compresses `data` and returns a buffer with `prefix_len` leading zero bytes
    /// followed by the compressed payload.
    ///
    /// Used when the caller needs space before the compressed data (e.g., for a header).
    ///
    /// **Java equivalent**: `compress(ByteBuffer src, int startPositionOfOutput)`
    fn compress_with_prefix(&self, data: &[u8], prefix_len: usize) -> VeniceResult<Vec<u8>>;

    /// Decompresses all of `data` and returns the decompressed bytes.
    ///
    /// **Java equivalent**: `decompress(ByteBuffer data)`
    fn decompress(&self, data: &[u8]) -> VeniceResult<Vec<u8>>;

    /// Decompresses the sub-slice `data[offset..offset+length]`.
    ///
    /// **Java equivalent**: `decompress(byte[] data, int offset, int length)`
    fn decompress_slice(&self, data: &[u8], offset: usize, length: usize) -> VeniceResult<Vec<u8>> {
        let slice = data.get(offset..offset + length).ok_or_else(|| {
            VeniceError::DeserializationError(format!(
                "decompress_slice: offset={offset} length={length} out of bounds for data len={}",
                data.len()
            ))
        })?;
        self.decompress(slice)
    }

    /// Decompresses `data[offset..offset+length]` and prepends a 4-byte big-endian
    /// schema header.
    ///
    /// Returns a `Vec<u8>` where:
    /// - bytes `0..4` hold `schema_header` in big-endian order
    /// - bytes `4..` hold the decompressed payload
    ///
    /// **Java equivalent**: `decompressAndPrependSchemaHeader(byte[], int, int, int)`
    fn decompress_and_prepend_schema_header(
        &self,
        data: &[u8],
        offset: usize,
        length: usize,
        schema_header: i32,
    ) -> VeniceResult<Vec<u8>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::VeniceError;

    /// Minimal compressor that passes data through unchanged, using the default
    /// `decompress_slice` from the trait.
    struct PassthroughCompressor;

    impl VeniceCompressor for PassthroughCompressor {
        fn compression_strategy(&self) -> CompressionStrategy {
            CompressionStrategy::NoOp
        }
        fn compress(&self, data: &[u8]) -> VeniceResult<Vec<u8>> {
            Ok(data.to_vec())
        }
        fn compress_with_prefix(&self, data: &[u8], _prefix_len: usize) -> VeniceResult<Vec<u8>> {
            Ok(data.to_vec())
        }
        fn decompress(&self, data: &[u8]) -> VeniceResult<Vec<u8>> {
            Ok(data.to_vec())
        }
        fn decompress_and_prepend_schema_header(
            &self,
            data: &[u8],
            offset: usize,
            length: usize,
            schema_header: i32,
        ) -> VeniceResult<Vec<u8>> {
            let mut out = Vec::with_capacity(SCHEMA_HEADER_LENGTH + length);
            out.extend_from_slice(&schema_header.to_be_bytes());
            out.extend_from_slice(self.decompress_slice(data, offset, length)?.as_slice());
            Ok(out)
        }
    }

    #[test]
    fn test_decompress_slice_in_bounds() {
        let c = PassthroughCompressor;
        let data = b"__hello__";
        let out = c.decompress_slice(data, 2, 5).unwrap();
        assert_eq!(out, b"hello");
    }

    #[test]
    fn test_decompress_slice_out_of_bounds_returns_error() {
        let c = PassthroughCompressor;
        let data = b"short";
        let err = c.decompress_slice(data, 3, 10).unwrap_err();
        assert!(
            matches!(err, VeniceError::DeserializationError(_)),
            "expected DeserializationError, got {err:?}"
        );
    }

    #[test]
    fn test_decompress_slice_offset_past_end_returns_error() {
        let c = PassthroughCompressor;
        let data = b"abc";
        let err = c.decompress_slice(data, 10, 1).unwrap_err();
        assert!(matches!(err, VeniceError::DeserializationError(_)));
    }

    #[test]
    fn test_decompress_slice_exact_bounds() {
        let c = PassthroughCompressor;
        let data = b"hello";
        let out = c.decompress_slice(data, 0, 5).unwrap();
        assert_eq!(out, b"hello");
    }

    #[test]
    fn test_decompress_and_prepend_schema_header_propagates_error() {
        let c = PassthroughCompressor;
        let data = b"tiny";
        // offset + length exceeds data.len() — error must propagate up
        let err = c
            .decompress_and_prepend_schema_header(data, 2, 10, 1)
            .unwrap_err();
        assert!(matches!(err, VeniceError::DeserializationError(_)));
    }
}
