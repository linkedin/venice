//! `CompressionStrategy` enum — the canonical definition for Venice compression.
//!
//! **Java equivalent**: `com.linkedin.venice.compression.CompressionStrategy`

use serde::{Deserialize, Serialize};
use std::fmt;

/// Compression strategy used for Venice store values.
///
/// The integer discriminant matches the wire encoding used in Venice metadata
/// responses and Avro schemas.
///
/// **Java equivalent**: `com.linkedin.venice.compression.CompressionStrategy`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompressionStrategy {
    /// No compression (fastest, largest payload).
    NoOp = 0,
    /// Standard GZIP compression.
    Gzip = 1,
    /// ZSTD compression without a dictionary (deprecated in Venice).
    Zstd = 2,
    /// ZSTD compression with a pre-trained dictionary (best ratio for Venice workloads).
    ZstdWithDict = 3,
}

impl CompressionStrategy {
    /// Converts an `i32` wire value to `CompressionStrategy`.
    ///
    /// Returns `None` for unknown values.
    pub fn from_i32(value: i32) -> Option<Self> {
        match value {
            0 => Some(Self::NoOp),
            1 => Some(Self::Gzip),
            2 => Some(Self::Zstd),
            3 => Some(Self::ZstdWithDict),
            _ => None,
        }
    }
}

impl fmt::Display for CompressionStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoOp => write!(f, "NO_OP"),
            Self::Gzip => write!(f, "GZIP"),
            Self::Zstd => write!(f, "ZSTD"),
            Self::ZstdWithDict => write!(f, "ZSTD_WITH_DICT"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_from_i32() {
        assert_eq!(
            CompressionStrategy::from_i32(0),
            Some(CompressionStrategy::NoOp)
        );
        assert_eq!(
            CompressionStrategy::from_i32(1),
            Some(CompressionStrategy::Gzip)
        );
        assert_eq!(
            CompressionStrategy::from_i32(2),
            Some(CompressionStrategy::Zstd)
        );
        assert_eq!(
            CompressionStrategy::from_i32(3),
            Some(CompressionStrategy::ZstdWithDict)
        );
        assert_eq!(CompressionStrategy::from_i32(-1), None);
        assert_eq!(CompressionStrategy::from_i32(4), None);
        assert_eq!(CompressionStrategy::from_i32(99), None);
        assert_eq!(CompressionStrategy::from_i32(100), None);
    }

    #[test]
    fn test_to_string() {
        assert_eq!(CompressionStrategy::NoOp.to_string(), "NO_OP");
        assert_eq!(CompressionStrategy::Gzip.to_string(), "GZIP");
        assert_eq!(CompressionStrategy::Zstd.to_string(), "ZSTD");
        assert_eq!(
            CompressionStrategy::ZstdWithDict.to_string(),
            "ZSTD_WITH_DICT"
        );
    }

    #[test]
    fn test_equality() {
        assert_eq!(CompressionStrategy::NoOp, CompressionStrategy::NoOp);
        assert_eq!(CompressionStrategy::Gzip, CompressionStrategy::Gzip);
        assert_ne!(CompressionStrategy::NoOp, CompressionStrategy::Gzip);
        assert_ne!(CompressionStrategy::Zstd, CompressionStrategy::ZstdWithDict);
    }

    #[test]
    fn test_copy() {
        let s = CompressionStrategy::Gzip;
        let copied = s;
        assert_eq!(s, copied);
    }
}
