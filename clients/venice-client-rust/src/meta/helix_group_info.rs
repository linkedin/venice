//! Helix group information for Venice Fast Client.
//!
//! This module provides the `HelixGroupInfo` type which maintains the mapping from
//! instance URLs to Helix group IDs and provides a sorted list of unique group IDs.
//!
//! # Java Implementation Reference
//!
//! Based on: `com.linkedin.venice.fastclient.meta.HelixGroupInfo`
//!
//! # Overview
//!
//! Helix groups are used for coordinated routing and failover in Venice. Each instance
//! belongs to a Helix group, and the routing strategy uses this information to distribute
//! requests evenly across groups for better load balancing and fault tolerance.
//!
//! # Example
//!
//! ```
//! use venice_client::meta::helix_group_info::HelixGroupInfo;
//! use std::collections::HashMap;
//!
//! // Create mapping from instance URLs to group IDs
//! let mut mapping = HashMap::new();
//! mapping.insert("http://host1:8080".to_string(), 0);
//! mapping.insert("http://host2:8080".to_string(), 1);
//! mapping.insert("http://host3:8080".to_string(), 0);
//!
//! // Create HelixGroupInfo - automatically extracts and sorts unique group IDs
//! let info = HelixGroupInfo::new(mapping);
//!
//! // Access group information
//! assert_eq!(info.group_ids.len(), 2);
//! assert_eq!(info.group_ids, vec![0, 1]);
//! assert!(!info.is_empty());
//!
//! // Look up group ID for specific instance
//! assert_eq!(
//!     info.instance_to_helix_group_id_map.get("http://host1:8080"),
//!     Some(&0)
//! );
//! ```

use std::collections::{BTreeSet, HashMap};

/// Helix group information.
///
/// Contains the mapping from instance URLs to Helix group IDs and maintains
/// a sorted list of unique group IDs. The group IDs are automatically extracted
/// from the instance mapping and sorted for efficient access.
///
/// Maps to `com.linkedin.venice.fastclient.meta.HelixGroupInfo` in Java.
///
/// # Fields
///
/// - `instance_to_helix_group_id_map`: Maps instance URL to group ID
/// - `group_ids`: Sorted list of unique group IDs (derived from the map values)
///
/// # Construction
///
/// The constructor takes a mapping from instance URLs to group IDs and automatically:
/// 1. Extracts unique group IDs from the map values
/// 2. Sorts them in ascending order
/// 3. Stores them in the `group_ids` field
///
/// This ensures that the group IDs are always in sorted order, which is important
/// for the round-robin routing algorithm.
///
/// # Example
///
/// ```
/// use venice_client::meta::helix_group_info::HelixGroupInfo;
/// use std::collections::HashMap;
///
/// let mut mapping = HashMap::new();
/// mapping.insert("http://host1:8080".to_string(), 0);
/// mapping.insert("http://host2:8080".to_string(), 1);
/// mapping.insert("http://host3:8080".to_string(), 0);
///
/// let info = HelixGroupInfo::new(mapping);
/// assert_eq!(info.group_ids.len(), 2);
/// assert_eq!(info.group_ids, vec![0, 1]);
/// ```
#[derive(Debug, Clone)]
pub struct HelixGroupInfo {
    /// Mapping from instance URL to Helix group ID
    ///
    /// Example: `{"http://host1:8080" => 0, "http://host2:8080" => 1}`
    pub instance_to_helix_group_id_map: HashMap<String, i32>,

    /// Sorted list of unique group IDs
    ///
    /// Automatically derived from `instance_to_helix_group_id_map` values.
    /// Example: `[0, 1]` (sorted in ascending order)
    pub group_ids: Vec<i32>,
}

impl HelixGroupInfo {
    /// Create a new `HelixGroupInfo` from an instance-to-group-id mapping.
    ///
    /// # Arguments
    ///
    /// * `instance_to_helix_group_id_map` - Mapping from instance URL to group ID
    ///
    /// # Returns
    ///
    /// A new `HelixGroupInfo` with:
    /// - The provided mapping stored in `instance_to_helix_group_id_map`
    /// - A sorted list of unique group IDs in `group_ids`
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::meta::helix_group_info::HelixGroupInfo;
    /// use std::collections::HashMap;
    ///
    /// let mut mapping = HashMap::new();
    /// mapping.insert("http://host1:8080".to_string(), 0);
    /// mapping.insert("http://host2:8080".to_string(), 1);
    /// mapping.insert("http://host3:8080".to_string(), 0);
    /// mapping.insert("http://host4:8080".to_string(), 1);
    ///
    /// let info = HelixGroupInfo::new(mapping);
    ///
    /// // Group IDs are automatically extracted and sorted
    /// assert_eq!(info.group_ids, vec![0, 1]);
    /// assert_eq!(info.group_ids.len(), 2); // Only unique values
    /// ```
    pub fn new(instance_to_helix_group_id_map: HashMap<String, i32>) -> Self {
        // Extract unique group IDs and sort them
        // BTreeSet automatically maintains sorted order, so no explicit sort needed
        let group_ids: Vec<i32> = instance_to_helix_group_id_map
            .values()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        Self {
            instance_to_helix_group_id_map,
            group_ids,
        }
    }

    /// Check if the group info is empty (no instances).
    ///
    /// # Returns
    ///
    /// `true` if there are no instances in the mapping, `false` otherwise
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::meta::helix_group_info::HelixGroupInfo;
    /// use std::collections::HashMap;
    ///
    /// let empty_info = HelixGroupInfo::new(HashMap::new());
    /// assert!(empty_info.is_empty());
    ///
    /// let mut mapping = HashMap::new();
    /// mapping.insert("http://host1:8080".to_string(), 0);
    /// let non_empty_info = HelixGroupInfo::new(mapping);
    /// assert!(!non_empty_info.is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.instance_to_helix_group_id_map.is_empty()
    }

    /// Get the Helix group info map.
    ///
    /// Returns a reference to the mapping from instance URLs to group IDs.
    ///
    /// # Returns
    ///
    /// Reference to the instance-to-group-id mapping
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::meta::helix_group_info::HelixGroupInfo;
    /// use std::collections::HashMap;
    ///
    /// let mut mapping = HashMap::new();
    /// mapping.insert("http://host1:8080".to_string(), 0);
    /// let info = HelixGroupInfo::new(mapping);
    ///
    /// let map = info.get_helix_group_info_map();
    /// assert_eq!(map.get("http://host1:8080"), Some(&0));
    /// ```
    pub fn get_helix_group_info_map(&self) -> &HashMap<String, i32> {
        &self.instance_to_helix_group_id_map
    }

    /// Get the list of unique group IDs.
    ///
    /// Returns a reference to the sorted list of unique group IDs.
    ///
    /// # Returns
    ///
    /// Reference to the sorted list of group IDs
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::meta::helix_group_info::HelixGroupInfo;
    /// use std::collections::HashMap;
    ///
    /// let mut mapping = HashMap::new();
    /// mapping.insert("http://host1:8080".to_string(), 2);
    /// mapping.insert("http://host2:8080".to_string(), 0);
    /// mapping.insert("http://host3:8080".to_string(), 1);
    ///
    /// let info = HelixGroupInfo::new(mapping);
    ///
    /// // Group IDs are sorted
    /// assert_eq!(info.get_group_ids(), &vec![0, 1, 2]);
    /// ```
    pub fn get_group_ids(&self) -> &Vec<i32> {
        &self.group_ids
    }

    /// Get the number of unique groups.
    ///
    /// # Returns
    ///
    /// The number of unique group IDs
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::meta::helix_group_info::HelixGroupInfo;
    /// use std::collections::HashMap;
    ///
    /// let mut mapping = HashMap::new();
    /// mapping.insert("http://host1:8080".to_string(), 0);
    /// mapping.insert("http://host2:8080".to_string(), 1);
    /// mapping.insert("http://host3:8080".to_string(), 0);
    ///
    /// let info = HelixGroupInfo::new(mapping);
    /// assert_eq!(info.group_count(), 2);
    /// ```
    pub fn group_count(&self) -> usize {
        self.group_ids.len()
    }
}

impl Default for HelixGroupInfo {
    /// Create an empty `HelixGroupInfo`.
    ///
    /// # Example
    ///
    /// ```
    /// use venice_client::meta::helix_group_info::HelixGroupInfo;
    ///
    /// let info = HelixGroupInfo::default();
    /// assert!(info.is_empty());
    /// assert_eq!(info.group_ids.len(), 0);
    /// ```
    fn default() -> Self {
        Self::new(HashMap::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_helix_group_info_creation() {
        let mut mapping = HashMap::new();
        mapping.insert("http://host1:8080".to_string(), 0);
        mapping.insert("http://host2:8080".to_string(), 1);
        mapping.insert("http://host3:8080".to_string(), 0);

        let info = HelixGroupInfo::new(mapping);

        assert_eq!(info.group_ids.len(), 2);
        assert_eq!(info.group_ids, vec![0, 1]);
        assert!(!info.is_empty());

        assert_eq!(
            info.instance_to_helix_group_id_map.get("http://host1:8080"),
            Some(&0)
        );
        assert_eq!(
            info.instance_to_helix_group_id_map.get("http://host2:8080"),
            Some(&1)
        );
        assert_eq!(
            info.instance_to_helix_group_id_map.get("http://host3:8080"),
            Some(&0)
        );
    }

    #[test]
    fn test_helix_group_info_empty() {
        let info = HelixGroupInfo::default();
        assert!(info.is_empty());
        assert_eq!(info.group_ids.len(), 0);
        assert_eq!(info.group_count(), 0);
    }

    #[test]
    fn test_helix_group_info_sorted_groups() {
        let mut mapping = HashMap::new();
        mapping.insert("http://host1:8080".to_string(), 5);
        mapping.insert("http://host2:8080".to_string(), 2);
        mapping.insert("http://host3:8080".to_string(), 8);
        mapping.insert("http://host4:8080".to_string(), 2);
        mapping.insert("http://host5:8080".to_string(), 5);

        let info = HelixGroupInfo::new(mapping);

        // Group IDs should be unique and sorted
        assert_eq!(info.group_ids, vec![2, 5, 8]);
        assert_eq!(info.group_count(), 3);
    }

    #[test]
    fn test_helix_group_info_getters() {
        let mut mapping = HashMap::new();
        mapping.insert("http://host1:8080".to_string(), 0);
        mapping.insert("http://host2:8080".to_string(), 1);

        let info = HelixGroupInfo::new(mapping.clone());

        // Test get_helix_group_info_map
        let map = info.get_helix_group_info_map();
        assert_eq!(map.len(), 2);
        assert_eq!(map.get("http://host1:8080"), Some(&0));
        assert_eq!(map.get("http://host2:8080"), Some(&1));

        // Test get_group_ids
        let group_ids = info.get_group_ids();
        assert_eq!(group_ids, &vec![0, 1]);
    }

    #[test]
    fn test_helix_group_info_single_group() {
        let mut mapping = HashMap::new();
        mapping.insert("http://host1:8080".to_string(), 0);
        mapping.insert("http://host2:8080".to_string(), 0);
        mapping.insert("http://host3:8080".to_string(), 0);

        let info = HelixGroupInfo::new(mapping);

        // All instances in the same group
        assert_eq!(info.group_ids, vec![0]);
        assert_eq!(info.group_count(), 1);
        assert!(!info.is_empty());
    }

    #[test]
    fn test_helix_group_info_many_groups() {
        let mut mapping = HashMap::new();
        for i in 0..10 {
            mapping.insert(format!("http://host{}:8080", i), i);
        }

        let info = HelixGroupInfo::new(mapping);

        // Should have 10 unique groups, sorted
        assert_eq!(info.group_count(), 10);
        assert_eq!(info.group_ids, vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    }

    #[test]
    fn test_helix_group_info_negative_group_ids() {
        let mut mapping = HashMap::new();
        mapping.insert("http://host1:8080".to_string(), -1);
        mapping.insert("http://host2:8080".to_string(), 0);
        mapping.insert("http://host3:8080".to_string(), 1);

        let info = HelixGroupInfo::new(mapping);

        // Should handle negative group IDs
        assert_eq!(info.group_ids, vec![-1, 0, 1]);
        assert_eq!(info.group_count(), 3);
    }

    #[test]
    fn test_helix_group_info_clone() {
        let mut mapping = HashMap::new();
        mapping.insert("http://host1:8080".to_string(), 0);
        mapping.insert("http://host2:8080".to_string(), 1);

        let info1 = HelixGroupInfo::new(mapping);
        let info2 = info1.clone();

        // Clone should be identical
        assert_eq!(info1.group_ids, info2.group_ids);
        assert_eq!(
            info1.instance_to_helix_group_id_map,
            info2.instance_to_helix_group_id_map
        );
    }
}
