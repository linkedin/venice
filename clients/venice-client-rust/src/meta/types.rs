//! Supporting types for Venice metadata.
//!
//! This module contains the core data structures for representing Venice store metadata,
//! including replica instances, routing tables, and schema information.
//!
//! # Key Types
//!
//! - [`ReplicaInstance`]: Represents a Venice server replica
//! - [`RoutingTable`]: Maps partitions to replica instances
//! - [`StoreVersion`]: Version information for a store
//!
//! All types are designed to be:
//! - **Immutable** (after construction)
//! - **Clone-able** (for sharing across threads)
//! - **Serializable** (for caching or debugging)

use apache_avro::Schema;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Invalid schema ID constant
/// **Java constant**: `SchemaData.INVALID_VALUE_SCHEMA_ID`
/// (SchemaData.java)
pub const INVALID_VALUE_SCHEMA_ID: i32 = -1;

/// Represents a Venice server replica instance.
///
/// Each replica serves one or more partitions and belongs to a Helix group for
/// coordinated routing and failover.
///
/// # Fields
///
/// - `url`: Full URL to the replica (e.g., "http://host1:8080")
/// - `partition_id`: Which partition this replica serves
/// - `helix_group_id`: Optional Helix group ID for group-aware routing
/// - `available`: Whether this replica is currently available for serving requests
///
/// # Example
///
/// ```
/// use venice_client::meta::ReplicaInstance;
///
/// let replica = ReplicaInstance::new("http://server1:8080".to_string(), 0)
///     .with_helix_group(1);
///
/// assert_eq!(replica.url, "http://server1:8080");
/// assert_eq!(replica.partition_id, 0);
/// assert_eq!(replica.helix_group_id, Some(1));
/// assert!(replica.available);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ReplicaInstance {
    /// Instance URL (e.g., "http://host:port")
    pub url: String,

    /// Helix group ID (for routing strategies)
    pub helix_group_id: Option<i32>,

    /// Partition ID this replica serves
    pub partition_id: i32,

    /// Whether this instance is available
    pub available: bool,
}

impl ReplicaInstance {
    pub fn new(url: String, partition_id: i32) -> Self {
        Self {
            url,
            helix_group_id: None,
            partition_id,
            available: true,
        }
    }

    pub fn with_helix_group(mut self, group_id: i32) -> Self {
        self.helix_group_id = Some(group_id);
        self
    }

    pub fn set_available(&mut self, available: bool) {
        self.available = available;
    }
}

/// Routing table mapping partitions to replica instances.
///
/// The routing table determines which replicas serve which partitions. Each partition
/// typically has multiple replicas (controlled by replication factor) for fault tolerance.
///
/// # Structure
///
/// - Maps partition ID (0 to partition_count-1) to a list of replica instances
/// - All partitions should have `replication_factor` replicas
/// - Client can query any replica for a given partition
///
/// # Example
///
/// ```
/// use venice_client::meta::{RoutingTable, ReplicaInstance};
///
/// let mut routing_table = RoutingTable::new(4, 3);  // 4 partitions, 3x replication
///
/// // Add replicas for partition 0
/// let replica1 = ReplicaInstance::new("http://host1:8080".to_string(), 0);
/// let replica2 = ReplicaInstance::new("http://host2:8080".to_string(), 0);
/// routing_table.add_replica(0, replica1);
/// routing_table.add_replica(0, replica2);
///
/// // Get replicas for partition 0
/// let replicas = routing_table.get_replicas(0);
/// assert_eq!(replicas.unwrap().len(), 2);
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutingTable {
    /// Number of partitions
    pub partition_count: usize,

    /// Map from partition ID to list of replica instances
    pub partition_to_replicas: HashMap<i32, Vec<ReplicaInstance>>,

    /// Replication factor
    pub replication_factor: usize,
}

impl RoutingTable {
    pub fn new(partition_count: usize, replication_factor: usize) -> Self {
        Self {
            partition_count,
            partition_to_replicas: HashMap::new(),
            replication_factor,
        }
    }

    /// Get replicas for a specific partition
    pub fn get_replicas(&self, partition_id: i32) -> Option<&Vec<ReplicaInstance>> {
        self.partition_to_replicas.get(&partition_id)
    }

    /// Add a replica for a partition
    pub fn add_replica(&mut self, partition_id: i32, replica: ReplicaInstance) {
        self.partition_to_replicas
            .entry(partition_id)
            .or_default()
            .push(replica);
    }

    /// Get all available replicas for a partition
    pub fn get_available_replicas(&self, partition_id: i32) -> Vec<&ReplicaInstance> {
        self.get_replicas(partition_id)
            .map(|replicas| replicas.iter().filter(|r| r.available).collect())
            .unwrap_or_default()
    }
}

/// Schema information for a store
#[derive(Debug, Clone)]
pub struct SchemaInfo {
    /// Schema ID/version
    pub version: i32,

    /// Avro schema
    pub schema: Schema,
}

impl SchemaInfo {
    pub fn new(version: i32, schema: Schema) -> Self {
        Self { version, schema }
    }
}

/// Store version information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreVersion {
    /// Store name
    pub store_name: String,

    /// Version number
    pub version: i32,

    /// Whether this is the current/active version
    pub is_current: bool,

    /// Compression codec (e.g., "gzip", "snappy", "none")
    pub compression_codec: Option<String>,

    /// Number of partitions
    pub partition_count: usize,
}

impl StoreVersion {
    pub fn new(store_name: String, version: i32, partition_count: usize) -> Self {
        Self {
            store_name,
            version,
            is_current: false,
            compression_codec: None,
            partition_count,
        }
    }

    pub fn set_current(mut self, is_current: bool) -> Self {
        self.is_current = is_current;
        self
    }

    pub fn with_compression(mut self, codec: String) -> Self {
        self.compression_codec = Some(codec);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_replica_instance() {
        let mut replica =
            ReplicaInstance::new("http://localhost:8080".to_string(), 0).with_helix_group(1);

        assert_eq!(replica.url, "http://localhost:8080");
        assert_eq!(replica.partition_id, 0);
        assert_eq!(replica.helix_group_id, Some(1));
        assert!(replica.available);

        replica.set_available(false);
        assert!(!replica.available);
    }

    #[test]
    fn test_routing_table() {
        let mut routing_table = RoutingTable::new(4, 3);

        let replica1 = ReplicaInstance::new("http://host1:8080".to_string(), 0);
        let replica2 = ReplicaInstance::new("http://host2:8080".to_string(), 0);

        routing_table.add_replica(0, replica1);
        routing_table.add_replica(0, replica2);

        let replicas = routing_table.get_replicas(0).unwrap();
        assert_eq!(replicas.len(), 2);

        let available = routing_table.get_available_replicas(0);
        assert_eq!(available.len(), 2);
    }

    #[test]
    fn test_store_version() {
        let version = StoreVersion::new("test_store".to_string(), 1, 4)
            .set_current(true)
            .with_compression("gzip".to_string());

        assert_eq!(version.store_name, "test_store");
        assert_eq!(version.version, 1);
        assert!(version.is_current);
        assert_eq!(version.compression_codec, Some("gzip".to_string()));
    }

    #[test]
    fn test_replica_instance_disabled() {
        let mut replica = ReplicaInstance::new("http://localhost:8080".to_string(), 0);
        assert!(replica.available);

        replica.set_available(false);
        assert!(!replica.available);
    }

    #[test]
    fn test_routing_table_empty_partition() {
        let routing_table = RoutingTable::new(4, 3);
        let replicas = routing_table.get_replicas(999);
        assert!(replicas.is_none());

        let available = routing_table.get_available_replicas(999);
        assert!(available.is_empty());
    }

    #[test]
    fn test_routing_table_with_disabled_replica() {
        let mut routing_table = RoutingTable::new(4, 3);

        let mut replica1 = ReplicaInstance::new("http://host1:8080".to_string(), 0);
        let replica2 = ReplicaInstance::new("http://host2:8080".to_string(), 0);
        replica1.set_available(false);

        routing_table.add_replica(0, replica1);
        routing_table.add_replica(0, replica2);

        let all_replicas = routing_table.get_replicas(0).unwrap();
        assert_eq!(all_replicas.len(), 2);

        let available = routing_table.get_available_replicas(0);
        assert_eq!(available.len(), 1);
        assert_eq!(available[0].url, "http://host2:8080");
    }

    #[test]
    fn test_schema_info_with_data() {
        use apache_avro::Schema as AvroSchema;

        let schema = AvroSchema::String;
        let schema_info = SchemaInfo::new(1, schema.clone());

        assert_eq!(schema_info.version, 1);
        assert!(matches!(schema_info.schema, AvroSchema::String));
    }

    #[test]
    fn test_store_version_without_compression() {
        let version = StoreVersion::new("store".to_string(), 2, 8);

        assert_eq!(version.store_name, "store");
        assert_eq!(version.version, 2);
        assert_eq!(version.partition_count, 8);
        assert!(!version.is_current);
        assert!(version.compression_codec.is_none());
    }

    #[test]
    fn test_invalid_value_schema_id_constant() {
        assert_eq!(INVALID_VALUE_SCHEMA_ID, -1);
    }
}
