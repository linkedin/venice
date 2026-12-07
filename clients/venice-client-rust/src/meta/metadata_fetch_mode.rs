// Metadata fetch mode enum
// Based on com.linkedin.venice.fastclient.meta.StoreMetadataFetchMode

use serde::{Deserialize, Serialize};

/// Determines how store metadata is fetched
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub enum StoreMetadataFetchMode {
    /// Fetch metadata directly from Venice servers (default)
    /// This mode queries Venice routers/servers for metadata via HTTP
    #[default]
    #[serde(rename = "SERVER_BASED_METADATA")]
    ServerBased,
    // Future modes could include:
    // - CLIENT_BASED_METADATA (client-side caching)
    // - HYBRID_METADATA (combination of server and client)
}

impl StoreMetadataFetchMode {
    /// Check if this mode requires server queries
    pub fn requires_server_query(&self) -> bool {
        matches!(self, Self::ServerBased)
    }
}

impl std::fmt::Display for StoreMetadataFetchMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ServerBased => write!(f, "SERVER_BASED_METADATA"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default() {
        assert_eq!(
            StoreMetadataFetchMode::default(),
            StoreMetadataFetchMode::ServerBased
        );
    }

    #[test]
    fn test_requires_server_query() {
        assert!(StoreMetadataFetchMode::ServerBased.requires_server_query());
    }

    #[test]
    fn test_display() {
        assert_eq!(
            format!("{}", StoreMetadataFetchMode::ServerBased),
            "SERVER_BASED_METADATA"
        );
    }

    #[test]
    fn test_equality() {
        assert_eq!(
            StoreMetadataFetchMode::ServerBased,
            StoreMetadataFetchMode::ServerBased
        );
    }

    #[test]
    fn test_copy() {
        let mode = StoreMetadataFetchMode::ServerBased;
        let copied = mode; // Copy trait allows this
        assert_eq!(mode, copied);
    }

    #[test]
    fn test_serialize() {
        let mode = StoreMetadataFetchMode::ServerBased;
        let json = serde_json::to_string(&mode).unwrap();
        assert_eq!(json, "\"SERVER_BASED_METADATA\"");
    }

    #[test]
    fn test_deserialize() {
        let json = "\"SERVER_BASED_METADATA\"";
        let mode: StoreMetadataFetchMode = serde_json::from_str(json).unwrap();
        assert_eq!(mode, StoreMetadataFetchMode::ServerBased);
    }

    #[test]
    fn test_hash() {
        use std::collections::HashSet;
        let mut set = HashSet::new();
        set.insert(StoreMetadataFetchMode::ServerBased);
        assert!(set.contains(&StoreMetadataFetchMode::ServerBased));
    }
}
