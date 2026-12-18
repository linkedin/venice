//! Partitioner module for Venice Fast Client.
//!
//! This module implements partitioning logic used for producing messages into the right
//! Kafka partitions and routing reads to the correct Venice storage nodes.
//!
//! # Overview
//!
//! Partitioners determine which partition a key should be routed to based on the key bytes
//! and the number of partitions. This is fundamental to Venice's distributed architecture.
//!
//! # Partitioner Types
//!
//! - [`DefaultVenicePartitioner`]: Uses MD5 hashing with modulus for consistent partitioning
//!
//! # Example
//!
//! ```
//! use venice_client::partitioner::{VenicePartitioner, DefaultVenicePartitioner};
//! use std::collections::HashMap;
//!
//! let partitioner = DefaultVenicePartitioner::new();
//! let key = b"my_key";
//! let partition_id = partitioner.get_partition_id(key, 100);
//! println!("Key maps to partition: {}", partition_id);
//! ```
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.partitioner`

use std::collections::HashMap;
use std::sync::Arc;

use crate::error::VeniceResult;

pub mod default;

pub use default::DefaultVenicePartitioner;

/// Type alias for Venice properties (key-value configuration map)
pub type VeniceProperties = HashMap<String, String>;

/// The class name store metadata gives for [`DefaultVenicePartitioner`], which every store uses
/// unless it was created with another partitioner.
pub const DEFAULT_PARTITIONER_CLASS: &str =
    "com.linkedin.venice.partitioner.DefaultVenicePartitioner";

/// Builds the partitioner for a store whose metadata names a partitioner class other than
/// [`DEFAULT_PARTITIONER_CLASS`], from the partitioner parameters in that metadata. Register one
/// per class name with
/// [`ClientConfigBuilder::partitioner_factory`](crate::config::ClientConfigBuilder::partitioner_factory).
///
/// **Java**: `PartitionUtils.getVenicePartitioner(partitionerClass, params)` loads the class named
/// in the metadata and calls its `(VeniceProperties, Schema)` constructor. Rust cannot load a
/// class by name, so the application supplies the constructor.
pub type VenicePartitionerFactory =
    Arc<dyn Fn(&VeniceProperties) -> VeniceResult<Arc<dyn VenicePartitioner>> + Send + Sync>;

/// Partitioner type enumeration
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VenicePartitionerType {
    /// Default hash-based partitioner
    Default,
}

/// Core partitioner trait for Venice.
///
/// Determines partitioning for both message production and read routing.
/// Implementations must provide consistent partitioning based on key bytes.
///
/// # Design Notes
///
/// - Purposefully decoupled from Kafka to allow use in Venice Router
/// - Implementations should be thread-safe
/// - Partition IDs are 0-indexed
///
/// # Example
///
/// ```
/// use venice_client::partitioner::{VenicePartitioner, DefaultVenicePartitioner};
///
/// let partitioner = DefaultVenicePartitioner::new();
/// let key = b"user_123";
/// let num_partitions = 64;
/// let partition = partitioner.get_partition_id(key, num_partitions);
/// assert!(partition >= 0 && partition < num_partitions);
/// ```
pub trait VenicePartitioner: Send + Sync {
    /// Returns the partition ID based on the key bytes and partition count.
    ///
    /// # Arguments
    ///
    /// * `key_bytes` - The key that will be mapped to a partition
    /// * `num_partitions` - The total number of partitions available. It must be positive:
    ///   [`DefaultVenicePartitioner`] panics otherwise.
    ///
    /// # Returns
    ///
    /// Partition ID in range [0, num_partitions)
    fn get_partition_id(&self, key_bytes: &[u8], num_partitions: i32) -> i32;

    /// Returns the partition ID for a slice of a byte array.
    ///
    /// This method allows partitioning a subset of the key bytes without allocating
    /// a new array. If offset=0 and length=key_bytes.len(), this delegates to
    /// `get_partition_id(key_bytes, num_partitions)` for optimization.
    ///
    /// # Arguments
    ///
    /// * `key_bytes` - The full byte array containing the key
    /// * `offset` - Starting position in the array
    /// * `length` - Number of bytes to use from offset
    /// * `num_partitions` - The total number of partitions available
    ///
    /// # Returns
    ///
    /// Partition ID in range [0, num_partitions)
    ///
    /// # Panics
    ///
    /// Panics if `offset + length > key_bytes.len()` (out of bounds)
    fn get_partition_id_with_offset(
        &self,
        key_bytes: &[u8],
        offset: usize,
        length: usize,
        num_partitions: i32,
    ) -> i32 {
        assert!(
            offset.saturating_add(length) <= key_bytes.len(),
            "slice bounds out of range: offset ({}) + length ({}) > key_bytes.len() ({})",
            offset,
            length,
            key_bytes.len()
        );

        if offset == 0 && key_bytes.len() == length {
            self.get_partition_id(key_bytes, num_partitions)
        } else {
            self.get_partition_id(&key_bytes[offset..offset + length], num_partitions)
        }
    }

    /// Returns the type of this partitioner.
    fn get_partitioner_type(&self) -> VenicePartitionerType {
        VenicePartitionerType::Default
    }

    /// Validates that the provided key schema is compatible with this partitioner.
    ///
    /// Implementors can override this to perform schema validation. The default
    /// implementation accepts all schemas.
    ///
    /// # Arguments
    ///
    /// * `key_schema` - The Avro schema to validate
    ///
    /// # Errors
    ///
    /// Returns `VeniceError::SchemaError` if the schema is incompatible
    #[allow(unused_variables)]
    fn check_schema(&self, key_schema: &str) -> crate::VeniceResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestPartitioner;

    impl VenicePartitioner for TestPartitioner {
        fn get_partition_id(&self, key_bytes: &[u8], num_partitions: i32) -> i32 {
            // Simple modulo partitioner for testing
            let sum: u32 = key_bytes.iter().map(|&b| b as u32).sum();
            (sum % num_partitions as u32) as i32
        }
    }

    #[test]
    fn test_partitioner_type_default() {
        let partitioner = TestPartitioner;
        assert_eq!(
            partitioner.get_partitioner_type(),
            VenicePartitionerType::Default
        );
    }

    #[test]
    fn test_partition_id_in_range() {
        let partitioner = TestPartitioner;
        let key = b"test_key";
        let num_partitions = 100;

        let partition = partitioner.get_partition_id(key, num_partitions);
        assert!(partition >= 0);
        assert!(partition < num_partitions);
    }

    #[test]
    fn test_partition_id_with_offset() {
        let partitioner = TestPartitioner;
        let key = b"prefix_test_key";
        let num_partitions = 100;

        // Partition using full key
        let full_partition = partitioner.get_partition_id(key, num_partitions);

        // Partition using offset (skip "prefix_")
        let offset_partition = partitioner.get_partition_id_with_offset(key, 7, 8, num_partitions);

        // Should be same as partitioning just "test_key"
        let direct_partition = partitioner.get_partition_id(b"test_key", num_partitions);
        assert_eq!(offset_partition, direct_partition);

        // Full key partition should differ (unless by chance they collide)
        assert_ne!(full_partition, offset_partition);
    }

    #[test]
    fn test_partition_id_with_offset_full_array() {
        let partitioner = TestPartitioner;
        let key = b"test_key";
        let num_partitions = 100;

        // When offset=0 and length=full_length, should use optimized path
        let partition1 = partitioner.get_partition_id(key, num_partitions);
        let partition2 =
            partitioner.get_partition_id_with_offset(key, 0, key.len(), num_partitions);
        assert_eq!(partition1, partition2);
    }

    #[test]
    fn test_check_schema_default_accepts_any() {
        let partitioner = TestPartitioner;
        assert!(partitioner.check_schema("test_schema").is_ok());
    }

    #[test]
    fn test_partitioner_type_variants() {
        // Only Default variant exists
        assert_eq!(
            VenicePartitionerType::Default,
            VenicePartitionerType::Default
        );
    }
}
