//! ZSTD compressor with pre-trained dictionary support.
//!
//! **Java equivalent**: `com.linkedin.venice.compression.ZstdWithDictCompressor`
//!
//! The Java implementation uses `CloseableThreadLocal<ZstdCompressCtx>` to maintain
//! one context per thread. This Rust implementation pre-builds `EncoderDictionary` and
//! `DecoderDictionary` at construction time and reuses them via
//! `Compressor::with_prepared_dictionary()` / `Decoder::with_prepared_dictionary()`
//! to avoid re-parsing the dictionary on every compress/decompress call.

use super::CompressionStrategy;
use super::compressor::{SCHEMA_HEADER_LENGTH, VeniceCompressor};
use crate::error::VeniceResult;
use std::io::Read;

/// ZSTD compressor with a pre-trained compression dictionary.
///
/// Pre-builds `EncoderDictionary` and `DecoderDictionary` at construction time so
/// that compress/decompress calls reuse the prepared dictionaries instead of
/// re-parsing raw bytes on every invocation.
///
/// **Java equivalent**: `com.linkedin.venice.compression.ZstdWithDictCompressor`
pub struct ZstdWithDictCompressor {
    dictionary: Vec<u8>,
    encoder_dict: zstd::dict::EncoderDictionary<'static>,
    decoder_dict: zstd::dict::DecoderDictionary<'static>,
}

impl ZstdWithDictCompressor {
    /// Creates a new ZSTD compressor with the given dictionary and compression level.
    ///
    /// Pre-builds the encoder and decoder dictionaries for reuse across calls.
    ///
    /// # Errors
    ///
    /// Returns an error if zstd cannot load the dictionary, for instance one that starts with
    /// the zstd dictionary magic number but whose tables are corrupt.
    ///
    /// **Java equivalent**: `new ZstdWithDictCompressor(byte[] dictionary, int level)`, which
    /// throws there (zstd-jni's `ZstdDictCompress` throws "ZSTD_createCDict failed").
    pub fn new(dictionary: Vec<u8>, level: i32) -> VeniceResult<Self> {
        let encoder_dict = zstd::dict::EncoderDictionary::try_copy(&dictionary, level)?;
        let decoder_dict = zstd::dict::DecoderDictionary::try_copy(&dictionary)?;
        Ok(Self {
            dictionary,
            encoder_dict,
            decoder_dict,
        })
    }

    /// Returns the raw dictionary bytes.
    pub fn dictionary(&self) -> &[u8] {
        &self.dictionary
    }
}

impl VeniceCompressor for ZstdWithDictCompressor {
    fn compression_strategy(&self) -> CompressionStrategy {
        CompressionStrategy::ZstdWithDict
    }

    fn compress(&self, data: &[u8]) -> VeniceResult<Vec<u8>> {
        let mut compressor = zstd::bulk::Compressor::with_prepared_dictionary(&self.encoder_dict)?;
        Ok(compressor.compress(data)?)
    }

    fn compress_with_prefix(&self, data: &[u8], prefix_len: usize) -> VeniceResult<Vec<u8>> {
        let mut compressor = zstd::bulk::Compressor::with_prepared_dictionary(&self.encoder_dict)?;
        let compressed = compressor.compress(data)?;
        let mut result = vec![0u8; prefix_len];
        result.extend_from_slice(&compressed);
        Ok(result)
    }

    fn decompress(&self, data: &[u8]) -> VeniceResult<Vec<u8>> {
        let mut decoder = zstd::stream::read::Decoder::with_prepared_dictionary(
            std::io::Cursor::new(data),
            &self.decoder_dict,
        )?;
        let mut result = Vec::new();
        decoder.read_to_end(&mut result)?;
        Ok(result)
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

    fn make_test_dictionary() -> Vec<u8> {
        // Train a minimal dictionary on repeated sample data.
        let samples: Vec<Vec<u8>> = (0..50)
            .map(|i| format!("sample_data_entry_{:04}", i).into_bytes())
            .collect();
        let sample_refs: Vec<&[u8]> = samples.iter().map(|s| s.as_slice()).collect();
        zstd::dict::from_samples(&sample_refs, 1024).expect("failed to build test dictionary")
    }

    #[test]
    fn test_compress_roundtrip() {
        let dict = make_test_dictionary();
        let c = ZstdWithDictCompressor::new(dict, 3).unwrap();
        let data = b"hello venice zstd with dict";
        let compressed = c.compress(data).unwrap();
        let decompressed = c.decompress(&compressed).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_compress_with_prefix() {
        let dict = make_test_dictionary();
        let c = ZstdWithDictCompressor::new(dict, 3).unwrap();
        let data = b"prefix zstd test";
        let out = c.compress_with_prefix(data, 4).unwrap();
        assert_eq!(&out[..4], &[0u8; 4]);
        let decompressed = c.decompress(&out[4..]).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_decompress_slice() {
        let dict = make_test_dictionary();
        let c = ZstdWithDictCompressor::new(dict, 3).unwrap();
        let data = b"slice test";
        let compressed = c.compress(data).unwrap();
        let mut wrapped = vec![0u8; 4];
        wrapped.extend_from_slice(&compressed);
        let out = c.decompress_slice(&wrapped, 4, compressed.len()).unwrap();
        assert_eq!(out, data);
    }

    #[test]
    fn test_decompress_and_prepend_schema_header() {
        let dict = make_test_dictionary();
        let c = ZstdWithDictCompressor::new(dict, 3).unwrap();
        let data = b"schema header zstd";
        let compressed = c.compress(data).unwrap();
        let out = c
            .decompress_and_prepend_schema_header(&compressed, 0, compressed.len(), 99)
            .unwrap();
        assert_eq!(&out[..4], &99i32.to_be_bytes());
        assert_eq!(&out[4..], data);
    }

    #[test]
    fn test_compression_strategy() {
        let c = ZstdWithDictCompressor::new(vec![], 3).unwrap();
        assert_eq!(c.compression_strategy(), CompressionStrategy::ZstdWithDict);
    }
}
