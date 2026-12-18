//! Compression support for Venice data payloads.
//!
//! Provides compressors for all strategies used by Venice stores.
//!
//! **Java package**: `com.linkedin.venice.compression`
//!
//! # Supported strategies
//!
//! | Strategy           | Struct                    | Notes                              |
//! |--------------------|---------------------------|------------------------------------|
//! | `NO_OP`            | [`NoopCompressor`]        | Pass-through, no CPU overhead      |
//! | `GZIP`             | [`GzipCompressor`]        | Standard gzip via `flate2`         |
//! | `ZSTD_WITH_DICT`   | [`ZstdWithDictCompressor`]| Zstandard + pre-trained dictionary |
//!
//! # Usage
//!
//! ```
//! use venice_client::compression::{CompressorFactory, VeniceCompressor};
//! use venice_client::compression::CompressionStrategy;
//!
//! let factory = CompressorFactory::new();
//! let c = factory.get_compressor(CompressionStrategy::Gzip).unwrap();
//! let compressed = c.compress(b"hello venice").unwrap();
//! let decompressed = c.decompress(&compressed).unwrap();
//! assert_eq!(decompressed, b"hello venice");
//! ```

mod compressor;
mod factory;
mod gzip;
mod noop;
pub mod strategy;
mod zstd_with_dict;

pub use compressor::{SCHEMA_HEADER_LENGTH, VeniceCompressor};
pub use factory::{CompressorFactory, ZSTD_MAX_COMPRESSION_LEVEL};
pub use gzip::GzipCompressor;
pub use noop::NoopCompressor;
pub use strategy::CompressionStrategy;
pub use zstd_with_dict::ZstdWithDictCompressor;
