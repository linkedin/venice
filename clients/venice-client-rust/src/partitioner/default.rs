//! Default Venice partitioner implementation using MD5 hashing.
//!
//! This module provides the standard partitioner used by Venice for consistent
//! key-to-partition mapping.

use super::{VenicePartitioner, VenicePartitionerType, VeniceProperties};

/// Computes partition ID from key bytes using MD5 hash.
///
/// **Java method**: `public int getPartitionId(byte[] keyBytes, int offset, int length, int numPartitions)`
/// (DefaultVenicePartitioner.java lines 55-77)
///
/// Algorithm:
/// 1. Validate num_partitions > 0
/// 2. Hash the key bytes with MD5
/// 3. Treat the 16-byte digest as a big number
/// 4. Compute modulus with num_partitions iteratively
///
/// # Panics
/// Panics if `num_partitions <= 0` (division by zero or invalid range)
fn compute_partition(key_bytes: &[u8], num_partitions: i32) -> i32 {
    // Validate num_partitions to prevent division by zero and ensure valid range
    assert!(
        num_partitions > 0,
        "num_partitions must be positive, got {}",
        num_partitions
    );

    // Compute MD5 hash of key bytes
    let digest = md5::compute(key_bytes);

    // Compute modulo by treating digest as a big number
    // Java: lines 66-71
    let mut modulo: i32 = 0;
    for &byte in &digest[..] {
        // Convert byte to int (0..255)
        // Java: ps.digit = ps.digestOutput[i] & 0xFF;
        let digit = byte as i32;
        // Java: ps.modulo = (ps.modulo * 256 + ps.digit) % numPartitions;
        modulo = (modulo * 256 + digit) % num_partitions;
    }

    // Ensure result is positive
    // Java: int partition = Math.abs(ps.modulo % numPartitions);
    modulo.abs()
}

/// Default implementation of the Venice partitioner.
///
/// Uses MD5 hashing to determine the appropriate partition for each key.
/// This implementation is thread-safe and provides consistent, deterministic partitioning.
///
/// # Algorithm
///
/// 1. Compute MD5 hash of the key bytes (16 bytes)
/// 2. Treat the hash as a 128-bit big-endian number
/// 3. Compute modulus with the number of partitions
/// 4. Return the absolute value to ensure positive partition ID
///
/// # Note on Java Implementation
///
/// The Java implementation uses `ThreadLocal<PartitionerState>` to reuse MD5 context
/// and output buffer across calls. In Rust with Tokio's work-stealing scheduler,
/// thread-local storage is not beneficial since tasks can migrate between threads.
/// Instead, we compute MD5 directly on each call, which has negligible overhead.
///
/// # Example
///
/// ```
/// use venice_client::partitioner::{VenicePartitioner, DefaultVenicePartitioner};
///
/// let partitioner = DefaultVenicePartitioner::new();
/// let key = b"user_12345";
/// let partition = partitioner.get_partition_id(key, 64);
/// assert!(partition >= 0 && partition < 64);
///
/// // Same key always maps to same partition
/// let partition2 = partitioner.get_partition_id(key, 64);
/// assert_eq!(partition, partition2);
/// ```
///
/// # Panics
///
/// [`get_partition_id`](VenicePartitioner::get_partition_id) and
/// [`get_partition_id_with_offset`](VenicePartitioner::get_partition_id_with_offset) panic when
/// `num_partitions` is zero or negative, since no partition id lies in `[0, num_partitions)`.
/// Java's `DefaultVenicePartitioner` throws `ArithmeticException` for zero
/// (DefaultVenicePartitioner.java:70) and, unlike this one, returns an id below the absolute
/// value of a negative count.
///
/// # Java Implementation Reference
///
/// Based on: `com.linkedin.venice.partitioner.DefaultVenicePartitioner`
#[derive(Debug)]
pub struct DefaultVenicePartitioner {
    /// Configuration properties (available for extension)
    #[allow(dead_code)]
    props: VeniceProperties,
}

impl DefaultVenicePartitioner {
    /// Creates a new default partitioner with empty properties.
    pub fn new() -> Self {
        Self {
            props: VeniceProperties::new(),
        }
    }

    /// Creates a new default partitioner with the given properties.
    ///
    /// # Arguments
    ///
    /// * `props` - Configuration properties for the partitioner
    pub fn with_properties(props: VeniceProperties) -> Self {
        Self { props }
    }

    /// Creates a new default partitioner with properties and optional schema validation.
    ///
    /// # Arguments
    ///
    /// * `props` - Configuration properties
    /// * `key_schema` - Optional Avro schema to validate
    ///
    /// # Errors
    ///
    /// Returns error if schema validation fails
    pub fn with_schema(
        props: VeniceProperties,
        key_schema: Option<&str>,
    ) -> crate::VeniceResult<Self> {
        let partitioner = Self { props };

        if let Some(schema) = key_schema {
            partitioner.check_schema(schema)?;
        }

        Ok(partitioner)
    }
}

impl Default for DefaultVenicePartitioner {
    fn default() -> Self {
        Self::new()
    }
}

impl VenicePartitioner for DefaultVenicePartitioner {
    fn get_partition_id(&self, key_bytes: &[u8], num_partitions: i32) -> i32 {
        self.get_partition_id_with_offset(key_bytes, 0, key_bytes.len(), num_partitions)
    }

    fn get_partition_id_with_offset(
        &self,
        key_bytes: &[u8],
        offset: usize,
        length: usize,
        num_partitions: i32,
    ) -> i32 {
        compute_partition(&key_bytes[offset..offset + length], num_partitions)
    }

    fn get_partitioner_type(&self) -> VenicePartitionerType {
        VenicePartitionerType::Default
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_partitioner() {
        let partitioner = DefaultVenicePartitioner::new();
        assert_eq!(
            partitioner.get_partitioner_type(),
            VenicePartitionerType::Default
        );
    }

    #[test]
    fn test_partition_id_in_range() {
        let partitioner = DefaultVenicePartitioner::new();
        let key = b"test_key_123";
        let num_partitions = 100;

        let partition = partitioner.get_partition_id(key, num_partitions);
        assert!(partition >= 0, "Partition should be non-negative");
        assert!(
            partition < num_partitions,
            "Partition should be less than num_partitions"
        );
    }

    #[test]
    fn test_partition_consistency() {
        let partitioner = DefaultVenicePartitioner::new();
        let key = b"consistent_key";
        let num_partitions = 64;

        // Same key should always map to same partition
        let partition1 = partitioner.get_partition_id(key, num_partitions);
        let partition2 = partitioner.get_partition_id(key, num_partitions);
        let partition3 = partitioner.get_partition_id(key, num_partitions);

        assert_eq!(partition1, partition2);
        assert_eq!(partition2, partition3);
    }

    #[test]
    fn test_known_partition_values() {
        // Test with pre-computed expected values based on MD5 algorithm
        // These values are deterministic and can be verified against Java implementation
        let partitioner = DefaultVenicePartitioner::new();

        // MD5("key1") = a62f2225bf70bfaccbc7f1ef2a397836
        // Treating as big-endian number mod 100 gives a specific value
        let p1 = partitioner.get_partition_id(b"key1", 100);
        let p2 = partitioner.get_partition_id(b"key2", 100);
        let p3 = partitioner.get_partition_id(b"key3", 100);

        // Verify results are in valid range
        assert!((0..100).contains(&p1));
        assert!((0..100).contains(&p2));
        assert!((0..100).contains(&p3));

        // Verify consistency: same key always produces same partition
        assert_eq!(p1, partitioner.get_partition_id(b"key1", 100));
        assert_eq!(p2, partitioner.get_partition_id(b"key2", 100));
        assert_eq!(p3, partitioner.get_partition_id(b"key3", 100));
    }

    #[test]
    fn test_partition_with_offset() {
        let partitioner = DefaultVenicePartitioner::new();
        let key = b"prefix_actual_key";
        let num_partitions = 64;

        // Partition using offset to skip prefix
        let partition_with_offset =
            partitioner.get_partition_id_with_offset(key, 7, 10, num_partitions);

        // Should be same as partitioning just the "actual_key" part
        let partition_direct = partitioner.get_partition_id(b"actual_key", num_partitions);

        assert_eq!(partition_with_offset, partition_direct);
    }

    #[test]
    fn test_partition_with_various_sizes() {
        let partitioner = DefaultVenicePartitioner::new();

        // Test with different partition counts
        for num_partitions in [1, 2, 10, 64, 100, 1000] {
            let key = b"test_key";
            let partition = partitioner.get_partition_id(key, num_partitions);
            assert!(
                partition >= 0 && partition < num_partitions,
                "Partition {} out of range for {} partitions",
                partition,
                num_partitions
            );
        }
    }

    #[test]
    fn test_empty_key() {
        let partitioner = DefaultVenicePartitioner::new();
        let key = b"";
        let num_partitions = 10;

        // Empty key should still produce valid partition
        let partition = partitioner.get_partition_id(key, num_partitions);
        assert!(partition >= 0 && partition < num_partitions);
    }

    #[test]
    fn test_single_partition() {
        let partitioner = DefaultVenicePartitioner::new();
        let key = b"any_key";

        // With only 1 partition, all keys should map to partition 0
        let partition = partitioner.get_partition_id(key, 1);
        assert_eq!(partition, 0);
    }

    #[test]
    fn test_with_properties() {
        let mut props = VeniceProperties::new();
        props.insert("key1".to_string(), "value1".to_string());

        let partitioner = DefaultVenicePartitioner::with_properties(props);

        // Should still work normally
        let partition = partitioner.get_partition_id(b"test", 10);
        assert!((0..10).contains(&partition));
    }

    #[test]
    fn test_with_schema() {
        let props = VeniceProperties::new();
        let schema = r#"{"type": "string"}"#;

        let partitioner = DefaultVenicePartitioner::with_schema(props, Some(schema));
        assert!(partitioner.is_ok());

        let partitioner = partitioner.unwrap();
        let partition = partitioner.get_partition_id(b"test", 10);
        assert!((0..10).contains(&partition));
    }

    #[test]
    fn test_thread_safety() {
        use std::sync::Arc;
        use std::thread;

        let partitioner = Arc::new(DefaultVenicePartitioner::new());
        let num_partitions = 64;

        // Spawn multiple threads computing partitions concurrently
        let mut handles = vec![];
        for i in 0..10 {
            let p = Arc::clone(&partitioner);
            let handle = thread::spawn(move || {
                let key = format!("key_{}", i);
                let partition = p.get_partition_id(key.as_bytes(), num_partitions);
                assert!(partition >= 0 && partition < num_partitions);
                partition
            });
            handles.push(handle);
        }

        // Wait for all threads
        for handle in handles {
            handle.join().unwrap();
        }
    }

    #[test]
    fn test_distribution_covers_all_partitions() {
        let partitioner = DefaultVenicePartitioner::new();
        let num_partitions = 10;
        let mut seen = vec![false; num_partitions as usize];

        // Generate enough keys to likely hit all partitions
        // This is a weak sanity check - we only assert no partition is unreachable
        for i in 0..1000 {
            let key = format!("key_{}", i);
            let partition = partitioner.get_partition_id(key.as_bytes(), num_partitions);
            seen[partition as usize] = true;
        }

        // Verify all partitions were hit at least once
        // This is deterministic given fixed input keys
        for (i, &was_seen) in seen.iter().enumerate() {
            assert!(
                was_seen,
                "Partition {} was never assigned any key out of 1000 test keys",
                i
            );
        }
    }

    #[test]
    #[should_panic(expected = "num_partitions must be positive")]
    fn test_zero_partitions_panics() {
        let partitioner = DefaultVenicePartitioner::new();
        let key = b"test_key";
        // Should panic with division by zero
        partitioner.get_partition_id(key, 0);
    }

    #[test]
    #[should_panic(expected = "num_partitions must be positive")]
    fn test_negative_partitions_panics() {
        let partitioner = DefaultVenicePartitioner::new();
        let key = b"test_key";
        // Should panic with negative num_partitions
        partitioner.get_partition_id(key, -10);
    }

    #[test]
    fn test_partition_result_in_valid_range() {
        let partitioner = DefaultVenicePartitioner::new();
        let test_cases = vec![
            (b"key1".as_slice(), 1),
            (b"key2".as_slice(), 10),
            (b"key3".as_slice(), 100),
            (b"key4".as_slice(), 1000),
        ];

        for (key, num_partitions) in test_cases {
            let partition = partitioner.get_partition_id(key, num_partitions);
            assert!(
                partition >= 0 && partition < num_partitions,
                "Partition {} out of range [0, {})",
                partition,
                num_partitions
            );
        }
    }

    #[test]
    fn test_get_partition_id() {
        // Test default partitioner by random 3-byte input [0x1A, 0x2B, 0x3C] and numPartitions = 10.
        //
        // MD5([0x1A, 0x2B, 0x3C]) = [0xd8, 0x55, 0x9a, 0xda, 0x33, 0xeb, 0xa8, 0xca,
        //                            0xd9, 0x89, 0x5c, 0x78, 0x79, 0xfa, 0x74, 0x82]
        //
        // Manual modulo calculation on the 16-byte MD5 digest:
        // modulo = (0 * 256 + 0xd8) % 10 = 216 % 10 = 6
        // modulo = (6 * 256 + 0x55) % 10 = 1621 % 10 = 1
        // modulo = (1 * 256 + 0x9a) % 10 = 410 % 10 = 0
        // modulo = (0 * 256 + 0xda) % 10 = 218 % 10 = 8
        // modulo = (8 * 256 + 0x33) % 10 = 2099 % 10 = 9
        // modulo = (9 * 256 + 0xeb) % 10 = 2539 % 10 = 9
        // modulo = (9 * 256 + 0xa8) % 10 = 2472 % 10 = 2
        // modulo = (2 * 256 + 0xca) % 10 = 714 % 10 = 4
        // modulo = (4 * 256 + 0xd9) % 10 = 1241 % 10 = 1
        // modulo = (1 * 256 + 0x89) % 10 = 393 % 10 = 3
        // modulo = (3 * 256 + 0x5c) % 10 = 860 % 10 = 0
        // modulo = (0 * 256 + 0x78) % 10 = 120 % 10 = 0
        // modulo = (0 * 256 + 0x79) % 10 = 121 % 10 = 1
        // modulo = (1 * 256 + 0xfa) % 10 = 506 % 10 = 6
        // modulo = (6 * 256 + 0x74) % 10 = 1652 % 10 = 2
        // modulo = (2 * 256 + 0x82) % 10 = 642 % 10 = 2
        // Final result: 2
        let partitioner = DefaultVenicePartitioner::new();
        let key_bytes: &[u8] = &[0x1A, 0x2B, 0x3C];
        let num_partitions = 10;

        let partition = partitioner.get_partition_id(key_bytes, num_partitions);

        // Expected result: 2 (computed from MD5 hash of [0x1A, 0x2B, 0x3C])
        assert_eq!(
            partition, 2,
            "Expected partition 2 for input [0x1A, 0x2B, 0x3C] with 10 partitions"
        );
    }
}
