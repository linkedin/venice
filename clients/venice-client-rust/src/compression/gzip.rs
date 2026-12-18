//! GZIP compressor using the `flate2` crate.
//!
//! **Java equivalent**: `com.linkedin.venice.compression.GzipCompressor`
//!
//! The Java implementation uses a `GzipPool` with thread-local `ReusableGzipOutputStream`
//! to amortise allocation costs. This Rust implementation creates a new encoder/decoder
//! per call, which is simpler and adequate for typical Venice workloads. A pooling
//! optimisation can be layered on top later if profiling warrants it.

use super::CompressionStrategy;
use super::compressor::{SCHEMA_HEADER_LENGTH, VeniceCompressor};
use crate::error::VeniceResult;
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use std::io::{Read, Write};

/// GZIP compressor backed by the `flate2` crate.
///
/// **Java equivalent**: `com.linkedin.venice.compression.GzipCompressor`
pub struct GzipCompressor;

impl VeniceCompressor for GzipCompressor {
    fn compression_strategy(&self) -> CompressionStrategy {
        CompressionStrategy::Gzip
    }

    fn compress(&self, data: &[u8]) -> VeniceResult<Vec<u8>> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(data)?;
        Ok(encoder.finish()?)
    }

    fn compress_with_prefix(&self, data: &[u8], prefix_len: usize) -> VeniceResult<Vec<u8>> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(data)?;
        let compressed = encoder.finish()?;
        let mut result = vec![0u8; prefix_len];
        result.extend_from_slice(&compressed);
        Ok(result)
    }

    fn decompress(&self, data: &[u8]) -> VeniceResult<Vec<u8>> {
        let mut decoder = GzDecoder::new(data);
        let mut decompressed = Vec::new();
        decoder.read_to_end(&mut decompressed)?;
        Ok(decompressed)
    }

    fn decompress_and_prepend_schema_header(
        &self,
        data: &[u8],
        offset: usize,
        length: usize,
        schema_header: i32,
    ) -> VeniceResult<Vec<u8>> {
        let decompressed = self.decompress_slice(data, offset, length)?;
        let mut result = Vec::with_capacity(SCHEMA_HEADER_LENGTH + decompressed.len());
        result.extend_from_slice(&schema_header.to_be_bytes());
        result.extend_from_slice(&decompressed);
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compress_roundtrip() {
        let c = GzipCompressor;
        let data = b"hello venice gzip";
        let compressed = c.compress(data).unwrap();
        assert_ne!(compressed, data);
        let decompressed = c.decompress(&compressed).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_compress_with_prefix() {
        let c = GzipCompressor;
        let data = b"prefix test";
        let out = c.compress_with_prefix(data, 8).unwrap();
        assert_eq!(&out[..8], &[0u8; 8]);
        let decompressed = c.decompress(&out[8..]).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_decompress_slice() {
        let c = GzipCompressor;
        let data = b"slice test data";
        let compressed = c.compress(data).unwrap();
        // Wrap with 4-byte padding at front
        let mut wrapped = vec![0u8; 4];
        wrapped.extend_from_slice(&compressed);
        let out = c.decompress_slice(&wrapped, 4, compressed.len()).unwrap();
        assert_eq!(out, data);
    }

    #[test]
    fn test_decompress_and_prepend_schema_header() {
        let c = GzipCompressor;
        let data = b"schema header test";
        let compressed = c.compress(data).unwrap();
        let out = c
            .decompress_and_prepend_schema_header(&compressed, 0, compressed.len(), 7)
            .unwrap();
        assert_eq!(&out[..4], &7i32.to_be_bytes());
        assert_eq!(&out[4..], data);
    }

    #[test]
    fn test_compression_strategy() {
        assert_eq!(
            GzipCompressor.compression_strategy(),
            CompressionStrategy::Gzip
        );
    }
}
