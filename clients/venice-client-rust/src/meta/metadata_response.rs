//! Metadata response types from Venice server.
//!
//! These structs represent the Avro-deserialized metadata response from Venice routers,
//! matching the schema at:
//! ```text
//! /venice/internal/venice-common/src/main/resources/avro/MetadataResponseRecord/v2/MetadataResponseRecord.avsc
//! ```

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Version properties record from metadata response
///
/// **Java equivalent**: `com.linkedin.venice.metadata.response.VersionProperties`
/// Schema: MetadataResponseRecord.avsc
#[derive(Debug, Deserialize, Serialize)]
pub struct VersionProperties {
    #[serde(rename = "currentVersion")]
    pub current_version: i32,

    #[serde(rename = "compressionStrategy")]
    pub compression_strategy: i32,

    #[serde(rename = "partitionCount")]
    pub partition_count: i32,

    #[serde(rename = "partitionerClass")]
    pub partitioner_class: String,

    #[serde(rename = "partitionerParams")]
    pub partitioner_params: HashMap<String, String>,

    #[serde(rename = "amplificationFactor", default)]
    pub amplification_factor: i32,

    /// Added in MetadataResponseRecord v4. 0 => INTERNAL, 1 => DUAL_WRITE,
    /// 2 => EXTERNAL. Defaulted so a v2 or v3 server, which does not send it,
    /// still deserializes.
    #[serde(rename = "storageMode", default)]
    pub storage_mode: i32,
}

/// Metadata response record from server
/// **Java equivalent**: `com.linkedin.venice.metadata.response.MetadataResponseRecord`
/// (RequestBasedMetadata.java line 26)
/// Schema: `/venice/internal/venice-common/src/main/resources/avro/MetadataResponseRecord/v{2..6}/MetadataResponseRecord.avsc`
/// Fields added after v2 carry serde defaults, so an older server still deserializes.
#[derive(Debug, Deserialize, Serialize)]
pub struct MetadataResponseRecord {
    #[serde(rename = "versionMetadata")]
    pub version_properties: Option<VersionProperties>,

    #[serde(rename = "versions")]
    pub versions: Vec<i32>,

    #[serde(rename = "keySchema")]
    pub key_schema: Option<HashMap<String, String>>,

    #[serde(rename = "valueSchemas")]
    pub value_schemas: Option<HashMap<String, String>>,

    #[serde(rename = "routingInfo")]
    pub routing_info: Option<HashMap<String, Vec<String>>>,

    #[serde(rename = "helixGroupInfo")]
    pub helix_group_info: Option<HashMap<String, i32>>,

    #[serde(rename = "batchGetLimit", default)]
    pub batch_get_limit: i32,

    #[serde(rename = "latestSuperSetValueSchemaId", default)]
    pub latest_super_set_value_schema_id: i32,

    /// Added in MetadataResponseRecord v3. 0 => VENICE_ONLY,
    /// 1 => DUAL_MODE_CONSISTENCY_CHECK, 2 => DUAL_MODE_EARLY_RETURN,
    /// 3 => EXTERNAL_ONLY. Defaulted so a v2 server still deserializes.
    #[serde(rename = "externalStorageReadMode", default)]
    pub external_storage_read_mode: i32,

    /// Added in MetadataResponseRecord v5: the cluster's long-tail retry thresholds for batch get
    /// and compute, in the range format of `long_tail_range_based_retry_threshold_for_batch_get`.
    /// Empty when the cluster advertises none, which is also what an older server means.
    #[serde(rename = "multiKeyLongTailRetryThresholdsInMs", default)]
    pub multi_key_long_tail_retry_thresholds_in_ms: String,
}
