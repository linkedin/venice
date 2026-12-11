// StoreMetadata trait - main interface for accessing store metadata
// Based on com.linkedin.venice.fastclient.meta.StoreMetadata

use crate::error::VeniceResult;
use crate::meta::types::{ReplicaInstance, RoutingTable};
use apache_avro::Schema;
use async_trait::async_trait;

/// Main interface for accessing Venice store metadata
///
/// Implementations provide access to:
/// - Avro schemas (key and value schemas)
/// - Replica instance locations
/// - Routing information
/// - Store version details
///
/// All implementations should be thread-safe.
#[async_trait]
pub trait StoreMetadata: Send + Sync {
    /// Get the store name
    fn get_store_name(&self) -> &str;

    /// Get the current active version number
    fn get_current_version(&self) -> i32;

    /// Get the key schema
    fn get_key_schema(&self) -> &Schema;

    /// Get value schema for a specific version
    /// Returns None if the version doesn't exist
    fn get_value_schema(&self, version: i32) -> Option<&Schema>;

    /// Get the latest value schema (for current version)
    fn get_latest_value_schema(&self) -> Option<&Schema>;

    /// Get all replicas for a specific partition
    fn get_replicas(&self, partition_id: i32) -> Option<Vec<&ReplicaInstance>>;

    /// Get only available replicas for a partition
    fn get_available_replicas(&self, partition_id: i32) -> Vec<&ReplicaInstance>;

    /// Get the routing table
    fn get_routing_table(&self) -> &RoutingTable;

    /// Get the number of partitions
    fn get_partition_count(&self) -> usize;

    /// Get the replication factor
    fn get_replication_factor(&self) -> usize;

    /// Refresh metadata from the server
    /// Returns true if metadata was updated, false if unchanged
    async fn refresh(&self) -> VeniceResult<bool>;

    /// Check if metadata is stale (based on configured refresh interval)
    fn is_stale(&self) -> bool;

    /// Get the age of the current metadata
    fn metadata_age(&self) -> std::time::Duration;

    /// Get compression codec for the current version
    fn get_compression_codec(&self) -> Option<&str>;
}

// Implement StoreMetadata trait for RequestBasedMetadata
use crate::meta::request_metadata::RequestBasedMetadata;
use std::sync::atomic::Ordering;
use std::time::Duration;

#[async_trait]
impl StoreMetadata for RequestBasedMetadata {
    fn get_store_name(&self) -> &str {
        &self.store_name
    }

    fn get_current_version(&self) -> i32 {
        self.current_version.load(Ordering::Acquire)
    }

    fn get_key_schema(&self) -> &Schema {
        unimplemented!("Use async get_key_schema method")
    }

    fn get_value_schema(&self, _version: i32) -> Option<&Schema> {
        unimplemented!("Use async get_value_schema method")
    }

    fn get_latest_value_schema(&self) -> Option<&Schema> {
        unimplemented!("Use async get_latest_value_schema method")
    }

    fn get_replicas(&self, _partition_id: i32) -> Option<Vec<&ReplicaInstance>> {
        unimplemented!("Use get_replicas(version, partition_id) method")
    }

    fn get_available_replicas(&self, _partition_id: i32) -> Vec<&ReplicaInstance> {
        unimplemented!("Use get_replicas(version, partition_id) method")
    }

    fn get_routing_table(&self) -> &RoutingTable {
        unimplemented!("Use get_replicas method for routing info")
    }

    fn get_partition_count(&self) -> usize {
        let current_version = self.current_version.load(Ordering::Acquire);
        self.version_partition_count_map
            .get(&current_version)
            .map(|entry| *entry.value() as usize)
            .unwrap_or(0)
    }

    fn get_replication_factor(&self) -> usize {
        // Calculate from routing info
        let current_version = self.current_version.load(Ordering::Acquire);
        let key = Self::get_version_partition_map_key(current_version, 0);
        self.ready_to_serve_instances_map
            .get(&key)
            .map(|entry| entry.value().len())
            .unwrap_or(0)
    }

    async fn refresh(&self) -> VeniceResult<bool> {
        let old_version = self.current_version.load(Ordering::Acquire);
        self.update_cache(false).await?;
        let new_version = self.current_version.load(Ordering::Acquire);
        Ok(old_version != new_version)
    }

    fn is_stale(&self) -> bool {
        // Metadata is stale if not ready
        !self.is_ready()
    }

    fn metadata_age(&self) -> Duration {
        // Not tracked in this implementation
        Duration::from_secs(0)
    }

    fn get_compression_codec(&self) -> Option<&str> {
        unimplemented!("Use get_compressor method")
    }
}
