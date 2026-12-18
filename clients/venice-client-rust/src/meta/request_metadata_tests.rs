use super::*;
use crate::client::types::VeniceKey;
use crate::config::ClientConfig;
use crate::config::client_config::{
    DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME, DEFAULT_REFRESH_INTERVAL_SECS,
};
use crate::meta::{D2ServiceDiscoveryResponse, INVALID_VALUE_SCHEMA_ID, VersionProperties};
use async_trait::async_trait;

struct MockHttpClient;

#[async_trait]
impl TransportClient for MockHttpClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            vec![],
        ))
    }
}

#[test]
fn test_metadata_config() {
    let config = ClientConfig::for_test();
    assert_eq!(config.store_name, "test_store");
    assert_eq!(
        config.metadata_refresh_interval.as_secs(),
        DEFAULT_REFRESH_INTERVAL_SECS
    );
}

#[test]
fn test_version_partition_map_key() {
    let key = RequestBasedMetadata::get_version_partition_map_key(5, 3);
    assert_eq!(key, "5_3");
}

#[test]
fn test_version_from_key() {
    let version = RequestBasedMetadata::get_version_from_key("5_3");
    assert_eq!(version, 5);
}

#[tokio::test]
async fn test_request_based_metadata_creation() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    assert_eq!(metadata.get_store_name(), "test_store");
    assert!(!metadata.is_ready());
    // Should return DEFAULT_BATCH_GET_LIMIT (500) when not set by server
    assert_eq!(metadata.get_batch_get_limit(), DEFAULT_BATCH_GET_LIMIT);
}

/// The refresh loop gets the configured interval unchanged: it used to be narrowed to an `i32`,
/// where an interval of 2^32 + 5 seconds became 5.
#[tokio::test]
async fn test_refresh_interval_is_not_narrowed() {
    let secs = (1u64 << 32) + 5;
    let config = ClientConfig::test_builder()
        .metadata_refresh_interval_secs(secs)
        .build()
        .unwrap();
    let metadata =
        RequestBasedMetadata::set_cluster_discovery_client(config, Arc::new(MockHttpClient));
    assert_eq!(metadata.get_refresh_interval_secs(), secs);
}

struct MockDiscoveryHttpClient;

#[async_trait]
impl TransportClient for MockDiscoveryHttpClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        // Return mock D2 service discovery response
        if request_path.contains("discover_cluster") {
            let response = D2ServiceDiscoveryResponse {
                cluster: Some("test-cluster".to_string()),
                name: Some("test_store".to_string()),
                error: None,
                error_type: None,
                d2_service: Some(DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME.to_string()),
                server_d2_service: Some("venice-server".to_string()),
                zk_address: Some("zk1:2181,zk2:2181".to_string()),
                kafka_bootstrap_servers: Some("kafka1:9092,kafka2:9092".to_string()),
            };
            let body = serde_json::to_vec(&response).unwrap();
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                body,
            ))
        } else {
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                vec![],
            ))
        }
    }
}

#[tokio::test]
async fn test_discover_d2_service() {
    let config = ClientConfig::for_test();

    let client: Arc<dyn TransportClient> = Arc::new(MockDiscoveryHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client.clone());
    // Pre-set metadata transport client so discover_d2_service skips real D2TransportClient creation
    metadata.set_metadata_transport_client(client);

    // Before discovery, the cluster name is empty
    assert_eq!(metadata.get_cluster_name(), "");

    // Perform D2 service discovery
    metadata.discover_d2_service().await.unwrap();

    // After discovery, the cluster name is the Venice cluster, as in Java, not the server service
    assert_eq!(metadata.get_cluster_name(), "test-cluster");
}

struct MockEmptyServerD2ServiceHttpClient;

#[async_trait]
impl TransportClient for MockEmptyServerD2ServiceHttpClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("discover_cluster") {
            // Return response with empty server D2 service
            let response = D2ServiceDiscoveryResponse {
                cluster: Some("test-cluster".to_string()),
                name: None,
                error: None,
                error_type: None,
                d2_service: None,
                server_d2_service: Some("".to_string()),
                zk_address: None,
                kafka_bootstrap_servers: None,
            };
            let body = serde_json::to_vec(&response).unwrap();
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                body,
            ))
        } else {
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                vec![],
            ))
        }
    }
}

#[tokio::test]
async fn test_discover_d2_service_empty_server_d2_service() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockEmptyServerD2ServiceHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Discovery should fail with ServiceDiscovery error for empty serverD2Service
    let result = metadata.discover_d2_service().await;
    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::ServiceDiscovery(msg) => {
            assert!(msg.contains("empty serverD2Service"));
        }
        e => panic!("Expected ServiceDiscovery error, got: {:?}", e),
    }
}

struct MockFailingHttpClient;

#[async_trait]
impl TransportClient for MockFailingHttpClient {
    async fn get(&self, _request_path: &str) -> VeniceResult<TransportClientResponse> {
        Err(VeniceError::ClientException("Network error".to_string()))
    }
}

#[tokio::test]
async fn test_discover_d2_service_network_failure() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockFailingHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Discovery should fail with ServiceDiscovery error after retries
    let result = metadata.discover_d2_service().await;
    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::ServiceDiscovery(msg) => {
            assert!(msg.contains("Failed to find D2 service for store 'test_store' after"));
        }
        e => panic!("Expected ServiceDiscovery, got: {:?}", e),
    }
}

struct MockInvalidJsonHttpClient;

#[async_trait]
impl TransportClient for MockInvalidJsonHttpClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("discover_cluster") {
            // Return invalid JSON
            let body = b"not valid json".to_vec();
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                body,
            ))
        } else {
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                vec![],
            ))
        }
    }
}

#[tokio::test]
async fn test_discover_d2_service_invalid_json() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockInvalidJsonHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Discovery should fail with ServiceDiscovery error for invalid JSON
    let result = metadata.discover_d2_service().await;
    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::ServiceDiscovery(msg) => {
            assert!(msg.contains("Failed to parse D2 service discovery response"));
        }
        e => panic!("Expected ServiceDiscovery, got: {:?}", e),
    }
}

struct MockErrorResponseHttpClient;

#[async_trait]
impl TransportClient for MockErrorResponseHttpClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("discover_cluster") {
            // Return response with error field set
            let response = D2ServiceDiscoveryResponse {
                cluster: Some("test-cluster".to_string()),
                name: Some("test_store".to_string()),
                error: Some("Store not found".to_string()),
                error_type: Some("NO_STORE".to_string()),
                d2_service: None,
                server_d2_service: None,
                zk_address: None,
                kafka_bootstrap_servers: None,
            };
            let body = serde_json::to_vec(&response).unwrap();
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                body,
            ))
        } else {
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                vec![],
            ))
        }
    }
}

#[tokio::test]
async fn test_discover_d2_service_error_response() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockErrorResponseHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Discovery should fail with ServiceDiscovery error when response has error field
    let result = metadata.discover_d2_service().await;
    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::ServiceDiscovery(msg) => {
            assert!(msg.contains("Store not found"));
            assert!(msg.contains("NO_STORE"));
        }
        e => panic!("Expected ServiceDiscovery error, got: {:?}", e),
    }
}

#[test]
fn test_schema_data_new() {
    let schema_data = SchemaData::new("test_store".to_string());
    assert_eq!(schema_data.store_name, "test_store");
    assert!(schema_data.key_schema.is_none());
    assert_eq!(schema_data.value_schemas.len(), 0);
    assert_eq!(schema_data.max_value_schema_id, -1);
}

#[test]
fn test_schema_data_set_key_schema() {
    let mut schema_data = SchemaData::new("test_store".to_string());
    schema_data.set_key_schema(SchemaEntry::new(
        1,
        "\"string\"".to_string(),
        Schema::String,
    ));
    assert!(schema_data.get_key_schema().is_some());
    assert!(matches!(
        schema_data.get_key_schema(),
        Some(&Schema::String)
    ));
}

#[test]
fn test_schema_data_add_value_schema() {
    let mut schema_data = SchemaData::new("test_store".to_string());
    schema_data.add_value_schema(SchemaEntry::new(1, "\"int\"".to_string(), Schema::Int));
    schema_data.add_value_schema(SchemaEntry::new(
        2,
        "\"string\"".to_string(),
        Schema::String,
    ));
    schema_data.add_value_schema(SchemaEntry::new(5, "\"long\"".to_string(), Schema::Long));

    assert_eq!(schema_data.max_value_schema_id, 5);
    assert!(matches!(
        schema_data.get_value_schema(1),
        Some(&Schema::Int)
    ));
    assert!(matches!(
        schema_data.get_value_schema(2),
        Some(&Schema::String)
    ));
    assert!(matches!(
        schema_data.get_value_schema(5),
        Some(&Schema::Long)
    ));
    assert!(schema_data.get_value_schema(99).is_none());
}

#[test]
fn test_schema_data_get_schema_id() {
    let mut schema_data = SchemaData::new("test_store".to_string());
    schema_data.add_value_schema(SchemaEntry::new(1, "\"int\"".to_string(), Schema::Int));
    schema_data.add_value_schema(SchemaEntry::new(
        2,
        "\"string\"".to_string(),
        Schema::String,
    ));

    // Find existing schema
    assert_eq!(schema_data.get_schema_id(&Schema::Int), Some(1));
    assert_eq!(schema_data.get_schema_id(&Schema::String), Some(2));

    // Non-existent schema
    assert_eq!(schema_data.get_schema_id(&Schema::Long), None);
}

#[test]
fn test_schema_data_get_max_value_schema_id() {
    let mut schema_data = SchemaData::new("test_store".to_string());
    assert_eq!(schema_data.get_max_value_schema_id(), -1);

    schema_data.add_value_schema(SchemaEntry::new(3, "\"int\"".to_string(), Schema::Int));
    assert_eq!(schema_data.get_max_value_schema_id(), 3);

    schema_data.add_value_schema(SchemaEntry::new(
        1,
        "\"string\"".to_string(),
        Schema::String,
    ));
    assert_eq!(schema_data.get_max_value_schema_id(), 3);

    schema_data.add_value_schema(SchemaEntry::new(10, "\"long\"".to_string(), Schema::Long));
    assert_eq!(schema_data.get_max_value_schema_id(), 10);
}

#[tokio::test]
async fn test_get_current_store_version_not_ready() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Should fail when not ready
    let result = metadata.get_current_store_version();
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), VeniceError::MetadataError(_)));
}

#[test]
fn test_get_batch_get_limit() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Should return DEFAULT_BATCH_GET_LIMIT (500) when not set
    assert_eq!(metadata.get_batch_get_limit(), DEFAULT_BATCH_GET_LIMIT);
    assert_eq!(metadata.get_batch_get_limit(), 500);

    // Set a custom value
    metadata.batch_get_limit.store(1000, Ordering::Release);
    assert_eq!(metadata.get_batch_get_limit(), 1000);

    // Reset to 0 should return default again
    metadata.batch_get_limit.store(0, Ordering::Release);
    assert_eq!(metadata.get_batch_get_limit(), DEFAULT_BATCH_GET_LIMIT);
}

#[test]
fn test_get_compression_strategy_not_set() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // No entries inserted yet — every version should return None
    assert_eq!(metadata.get_compression_strategy(1), None);
    assert_eq!(metadata.get_compression_strategy(0), None);
    assert_eq!(metadata.get_compression_strategy(-1), None);
}

#[test]
fn test_get_compression_strategy_returns_inserted_value() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    metadata
        .version_compression_strategy_map
        .insert(1, CompressionStrategy::Zstd);
    metadata
        .version_compression_strategy_map
        .insert(3, CompressionStrategy::NoOp);

    assert_eq!(
        metadata.get_compression_strategy(1),
        Some(CompressionStrategy::Zstd)
    );
    assert_eq!(
        metadata.get_compression_strategy(3),
        Some(CompressionStrategy::NoOp)
    );
    // Unrelated version is still absent
    assert_eq!(metadata.get_compression_strategy(2), None);
}

#[test]
fn test_has_compression_dictionary_absent() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    assert!(!metadata.has_compression_dictionary(1));
    assert!(!metadata.has_compression_dictionary(0));
}

#[test]
fn test_has_compression_dictionary_present() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    metadata
        .version_zstd_dictionary_map
        .insert(1, b"dict-bytes".to_vec());

    assert!(metadata.has_compression_dictionary(1));
    // Other versions are unaffected
    assert!(!metadata.has_compression_dictionary(2));
}

#[test]
fn test_get_latest_value_schema_id() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    assert_eq!(metadata.get_latest_value_schema_id(), -1);
}

#[test]
fn test_is_ready() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    assert!(!metadata.is_ready());
}

#[test]
fn test_get_partition_id_unknown_version() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Should return error for unknown version (no partitioner loaded yet)
    let result = metadata.get_partition_id(1, b"test_key");
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(err, VeniceError::ClientException(_)));
    assert!(err.to_string().contains("Unknown version number"));
}

#[test]
fn test_get_partition_id_with_partitioner() {
    use crate::partitioner::DefaultVenicePartitioner;

    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Manually insert a partitioner and partition count for version 1
    let partitioner = Arc::new(DefaultVenicePartitioner::new());
    metadata.version_partitioner_map.insert(1, partitioner);
    metadata.version_partition_count_map.insert(1, 10);

    // Now get_partition_id should work
    let result = metadata.get_partition_id(1, b"test_key");
    assert!(result.is_ok());
    let partition_id = result.unwrap();
    assert!((0..10).contains(&partition_id));

    // Same key should always map to same partition
    let partition_id2 = metadata.get_partition_id(1, b"test_key").unwrap();
    assert_eq!(partition_id, partition_id2);

    // Different key should potentially map to different partition
    let partition_id3 = metadata.get_partition_id(1, b"different_key").unwrap();
    assert!((0..10).contains(&partition_id3));
}

#[test]
fn test_create_partitioner_with_unknown_class() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Test with unknown partitioner class - should return error
    let result = metadata.create_partitioner(
        "com.linkedin.venice.partitioner.UnknownPartitioner",
        &HashMap::new(),
    );
    assert!(result.is_err());
    match result {
        Err(VeniceError::ConfigError(msg)) => {
            assert!(msg.contains("Unknown or unsupported"));
            assert!(msg.contains("UnknownPartitioner"));
        }
        _ => panic!("Expected ConfigError"),
    }
}

#[test]
fn test_create_partitioner_with_default_class() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Test with DEFAULT_PARTITIONER_CLASS - should succeed
    let result = metadata.create_partitioner(DEFAULT_PARTITIONER_CLASS, &HashMap::new());
    assert!(result.is_ok());

    // Test with class name containing "DefaultVenicePartitioner" - should succeed
    let result = metadata.create_partitioner(
        "com.linkedin.venice.partitioner.DefaultVenicePartitioner",
        &HashMap::new(),
    );
    assert!(result.is_ok());
}

/// Puts every key in the partition named by its `partition` parameter, so a test can tell
/// whether keys were routed with it.
struct FixedPartitioner(i32);

impl crate::partitioner::VenicePartitioner for FixedPartitioner {
    fn get_partition_id(&self, _key_bytes: &[u8], _num_partitions: i32) -> i32 {
        self.0
    }
}

const FIXED_PARTITIONER_CLASS: &str = "com.example.FixedPartitioner";

/// Serves a store whose metadata names [`FIXED_PARTITIONER_CLASS`] with `partition=1`.
struct CustomPartitionerMetadataClient;

#[async_trait]
impl TransportClient for CustomPartitionerMetadataClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        let body = if request_path.contains("discover_cluster") {
            serde_json::to_vec(&D2ServiceDiscoveryResponse {
                cluster: Some("test-cluster".to_string()),
                name: Some("test_store".to_string()),
                error: None,
                error_type: None,
                d2_service: Some(DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME.to_string()),
                server_d2_service: Some("venice-server".to_string()),
                zk_address: None,
                kafka_bootstrap_servers: None,
            })
            .unwrap()
        } else if request_path.contains("/metadata/") {
            let routing_info = (0..2)
                .map(|p| (p.to_string(), vec![format!("http://host{p}:8080")]))
                .collect();
            serde_json::to_vec(&MetadataResponseRecord {
                version_properties: Some(VersionProperties {
                    current_version: 1,
                    compression_strategy: CompressionStrategy::NoOp as i32,
                    partition_count: 2,
                    partitioner_class: FIXED_PARTITIONER_CLASS.to_string(),
                    partitioner_params: HashMap::from([("partition".to_string(), "1".to_string())]),
                    amplification_factor: 1,
                    storage_mode: 0,
                }),
                versions: vec![1],
                key_schema: Some(HashMap::from([("1".to_string(), "\"string\"".to_string())])),
                value_schemas: Some(HashMap::from([("1".to_string(), "\"int\"".to_string())])),
                routing_info: Some(routing_info),
                helix_group_info: None,
                batch_get_limit: 100,
                latest_super_set_value_schema_id: 1,
                external_storage_read_mode: 0,
                multi_key_long_tail_retry_thresholds_in_ms: String::new(),
            })
            .unwrap()
        } else {
            Vec::new()
        };
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            body,
        ))
    }
}

#[tokio::test]
async fn a_registered_partitioner_factory_routes_a_store_that_names_its_class() {
    let seen_params = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&seen_params);
    let config = ClientConfig::test_builder()
        .is_metadata_conn_warmup_enabled(false)
        .partitioner_factory(FIXED_PARTITIONER_CLASS, move |params| {
            recorded.lock().unwrap().push(params.clone());
            let partition = params["partition"].parse().expect("numeric partition");
            Ok(Arc::new(FixedPartitioner(partition))
                as Arc<dyn crate::partitioner::VenicePartitioner>)
        })
        .build()
        .expect("valid config");
    let client: Arc<dyn TransportClient> = Arc::new(CustomPartitionerMetadataClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, Arc::clone(&client));
    metadata.set_metadata_transport_client(client);
    metadata.discover_d2_service().await.unwrap();

    metadata
        .update_cache(false)
        .await
        .expect("metadata refresh succeeds");

    assert_eq!(
        *seen_params.lock().unwrap(),
        vec![HashMap::from([("partition".to_string(), "1".to_string())])],
        "the factory receives the partitioner params from the metadata"
    );
    for key in [b"a".as_slice(), b"b", b"some other key"] {
        assert_eq!(metadata.get_partition_id(1, key).unwrap(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_store_naming_a_partitioner_with_no_factory_fails_the_refresh() {
    let client: Arc<dyn TransportClient> = Arc::new(CustomPartitionerMetadataClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test_no_warmup(),
        Arc::clone(&client),
    );
    metadata.set_metadata_transport_client(client);
    metadata.discover_d2_service().await.unwrap();

    let result = metadata.update_cache(true).await;

    match result {
        Err(VeniceError::ConfigError(msg)) => {
            assert!(msg.contains(FIXED_PARTITIONER_CLASS), "{msg}");
            assert!(msg.contains("partitioner_factory"), "{msg}");
        }
        other => panic!("expected the unknown class to fail the refresh, got {other:?}"),
    }

    // No refresh can register the factory, so start() returns the error instead of waiting.
    let wait = Duration::from_secs(INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS * 3);
    let started = tokio::time::timeout(wait, metadata.start()).await;
    assert!(
        matches!(started, Ok(Err(VeniceError::ConfigError(ref m))) if m.contains(FIXED_PARTITIONER_CLASS)),
        "{started:?}"
    );
    assert!(!metadata.is_ready());
    metadata.close().await;
}

/// Serves a store whose metadata advertises a retry policy, from a cluster and server service
/// and with a partitioner class that a test can change between refreshes.
struct RetryPolicyMetadataClient {
    policy: std::sync::Mutex<String>,
    cluster: std::sync::Mutex<String>,
    server_d2_service: std::sync::Mutex<String>,
    partitioner_class: std::sync::Mutex<String>,
}

impl RetryPolicyMetadataClient {
    fn new(policy: &str) -> Self {
        Self {
            policy: std::sync::Mutex::new(policy.to_string()),
            cluster: std::sync::Mutex::new("test-cluster".to_string()),
            server_d2_service: std::sync::Mutex::new("venice-server-1".to_string()),
            partitioner_class: std::sync::Mutex::new(DEFAULT_PARTITIONER_CLASS.to_string()),
        }
    }

    fn set_policy(&self, policy: &str) {
        *self.policy.lock().unwrap() = policy.to_string();
    }
}

#[async_trait]
impl TransportClient for RetryPolicyMetadataClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        let body = if request_path.contains("discover_cluster") {
            serde_json::to_vec(&D2ServiceDiscoveryResponse {
                cluster: Some(self.cluster.lock().unwrap().clone()),
                name: Some("test_store".to_string()),
                error: None,
                error_type: None,
                d2_service: Some(DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME.to_string()),
                server_d2_service: Some(self.server_d2_service.lock().unwrap().clone()),
                zk_address: None,
                kafka_bootstrap_servers: None,
            })
            .unwrap()
        } else if request_path.contains("/metadata/") {
            let routing_info = (0..2)
                .map(|p| (p.to_string(), vec![format!("http://host{p}:8080")]))
                .collect();
            serde_json::to_vec(&MetadataResponseRecord {
                version_properties: Some(VersionProperties {
                    current_version: 1,
                    compression_strategy: CompressionStrategy::NoOp as i32,
                    partition_count: 2,
                    partitioner_class: self.partitioner_class.lock().unwrap().clone(),
                    partitioner_params: HashMap::new(),
                    amplification_factor: 1,
                    storage_mode: 0,
                }),
                versions: vec![1],
                key_schema: Some(HashMap::from([("1".to_string(), "\"string\"".to_string())])),
                value_schemas: Some(HashMap::from([("1".to_string(), "\"int\"".to_string())])),
                routing_info: Some(routing_info),
                helix_group_info: None,
                batch_get_limit: 100,
                latest_super_set_value_schema_id: 1,
                external_storage_read_mode: 0,
                multi_key_long_tail_retry_thresholds_in_ms: self.policy.lock().unwrap().clone(),
            })
            .unwrap()
        } else {
            Vec::new()
        };
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            body,
        ))
    }
}

/// The threshold the metadata's current retry policy gives `keys` keys, if it has a policy.
fn advertised_threshold(metadata: &RequestBasedMetadata, keys: usize) -> Option<Duration> {
    metadata
        .multi_key_long_tail_retry_thresholds()
        .and_then(|policy| policy.threshold_for_key_count(keys))
}

/// **Java equivalent**: `RequestBasedMetadataRetryPolicyTest`
#[tokio::test]
async fn the_advertised_retry_policy_follows_refreshes_and_stays_with_its_cluster() {
    let client = Arc::new(RetryPolicyMetadataClient::new("1-10:20,11-:50"));
    let transport: Arc<dyn TransportClient> = client.clone();
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test_no_warmup(),
        Arc::clone(&transport),
    );
    metadata.set_metadata_transport_client(transport);
    metadata.discover_d2_service().await.unwrap();
    assert!(
        metadata.multi_key_long_tail_retry_thresholds().is_none(),
        "nothing is advertised before the first refresh"
    );

    metadata.update_cache(true).await.unwrap();
    assert_eq!(
        advertised_threshold(&metadata, 10),
        Some(Duration::from_millis(20))
    );
    assert_eq!(
        advertised_threshold(&metadata, 11),
        Some(Duration::from_millis(50))
    );

    // An invalid value keeps the last valid policy from the same cluster.
    client.set_policy("1-10:20");
    metadata.update_cache(true).await.unwrap();
    assert_eq!(
        advertised_threshold(&metadata, 11),
        Some(Duration::from_millis(50))
    );

    // A refresh that fails after reading the policy publishes nothing.
    client.set_policy("1-:70");
    *client.partitioner_class.lock().unwrap() = "com.example.UnknownPartitioner".to_string();
    assert!(metadata.update_cache(true).await.is_err());
    assert_eq!(
        advertised_threshold(&metadata, 11),
        Some(Duration::from_millis(50))
    );
    *client.partitioner_class.lock().unwrap() = DEFAULT_PARTITIONER_CLASS.to_string();

    // An empty value means the cluster advertises nothing.
    client.set_policy("");
    metadata.update_cache(true).await.unwrap();
    assert!(metadata.multi_key_long_tail_retry_thresholds().is_none());

    // A policy is never served for another cluster: moving the store hides it until a refresh
    // against the new cluster succeeds, and an invalid value there does not bring it back.
    client.set_policy("1-:30");
    metadata.update_cache(true).await.unwrap();
    assert_eq!(
        advertised_threshold(&metadata, 1),
        Some(Duration::from_millis(30))
    );
    *client.cluster.lock().unwrap() = "test-cluster-2".to_string();
    *client.server_d2_service.lock().unwrap() = "venice-server-2".to_string();
    metadata.discover_d2_service().await.unwrap();
    assert!(metadata.multi_key_long_tail_retry_thresholds().is_none());
    client.set_policy("not a policy");
    metadata.update_cache(true).await.unwrap();
    assert!(metadata.multi_key_long_tail_retry_thresholds().is_none());
    client.set_policy("1-:40");
    metadata.update_cache(true).await.unwrap();
    assert_eq!(
        advertised_threshold(&metadata, 1),
        Some(Duration::from_millis(40))
    );
}

#[test]
fn test_version_properties_deserialization() {
    let json = r#"{
        "currentVersion": 5,
        "compressionStrategy": 1,
        "partitionCount": 100,
        "partitionerClass": "com.linkedin.venice.partitioner.DefaultVenicePartitioner",
        "partitionerParams": {"key1": "value1"},
        "amplificationFactor": 2
    }"#;

    let props: VersionProperties = serde_json::from_str(json).unwrap();
    assert_eq!(props.current_version, 5);
    assert_eq!(props.compression_strategy, 1);
    assert_eq!(props.partition_count, 100);
    assert_eq!(
        props.partitioner_class,
        "com.linkedin.venice.partitioner.DefaultVenicePartitioner"
    );
    assert_eq!(props.amplification_factor, 2);
}

#[test]
fn test_metadata_response_record_deserialization() {
    let json = r#"{
        "versionMetadata": {
            "currentVersion": 1,
            "compressionStrategy": 0,
            "partitionCount": 4,
            "partitionerClass": "com.linkedin.venice.partitioner.DefaultVenicePartitioner",
            "partitionerParams": {}
        },
        "versions": [1, 2, 3],
        "keySchema": {"1": "string"},
        "valueSchemas": {"1": "int"},
        "routingInfo": {"1_0": ["http://host1:8080"]},
        "helixGroupInfo": {"host1": 1},
        "batchGetLimit": 100,
        "latestSuperSetValueSchemaId": 3
    }"#;

    let record: MetadataResponseRecord = serde_json::from_str(json).unwrap();
    assert!(record.version_properties.is_some());
    assert_eq!(record.versions.len(), 3);
    assert_eq!(record.batch_get_limit, 100);
    assert_eq!(record.latest_super_set_value_schema_id, 3);
}

/// The builder rejects VSON stores and HAR clusters; a config changed after `build()` must not run
/// without the feature it asked for either.
#[tokio::test]
async fn from_config_rejects_unsupported_settings_set_after_build() {
    let mut vson = ClientConfig::for_test();
    vson.vson_store = true;
    let mut har = ClientConfig::for_test();
    har.har_clusters.insert("venice-1".to_string());
    for (config, setting) in [(vson, "vson_store"), (har, "har_clusters")] {
        match RequestBasedMetadata::from_config(config).await {
            Err(VeniceError::ConfigError(msg)) => assert!(msg.contains(setting), "{msg}"),
            Err(other) => panic!("expected ConfigError, got {other:?}"),
            Ok(_) => panic!("expected ConfigError, got a client"),
        }
    }
}

#[tokio::test]
async fn test_from_config_missing_cluster_discovery_service() {
    let config = ClientConfig::test_builder()
        .cluster_discovery_d2_service("")
        .build()
        .expect("Failed to build config");

    let result = RequestBasedMetadata::from_config(config).await;
    assert!(result.is_err());
    match result {
        Err(VeniceError::ConfigError(msg)) => {
            assert!(msg.contains("cluster_discovery_d2_service"));
        }
        _ => panic!("Expected ConfigError"),
    }
}

#[tokio::test]
async fn test_from_config_missing_service_transport_factory() {
    let config = ClientConfig::for_test();

    // No service transport factory by default — from_config should reject it
    assert!(config.service_transport_factory.is_none());

    let result = RequestBasedMetadata::from_config(config).await;
    assert!(result.is_err());
    match result {
        Err(VeniceError::ConfigError(msg)) => {
            assert!(msg.contains("service_transport_factory"));
        }
        _ => panic!("Expected ConfigError for missing service_transport_factory"),
    }
}

#[test]
fn test_constants() {
    assert_eq!(DEFAULT_REFRESH_INTERVAL_SECS, 60);
    assert_eq!(INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS, 5);
    assert_eq!(ZSTD_DICT_FETCH_TIMEOUT_SECS, 10);
    assert_eq!(VERSION_PARTITION_SEPARATOR, "_");
}

// Mock client that returns complete metadata response
struct MockMetadataHttpClient {
    return_discovery: bool,
}

/// Body of the metadata response the mocks serve, parameterised by the value
/// schema definition so a test can vary it between refreshes.
fn mock_metadata_body(value_schema_def: &str) -> Vec<u8> {
    let mut key_schema_map = HashMap::new();
    key_schema_map.insert("1".to_string(), "\"string\"".to_string());

    let mut value_schemas_map = HashMap::new();
    value_schemas_map.insert("1".to_string(), value_schema_def.to_string());

    let mut routing_info = HashMap::new();
    routing_info.insert("0".to_string(), vec!["http://host1:8080".to_string()]);
    routing_info.insert("1".to_string(), vec!["http://host2:8080".to_string()]);

    let response = MetadataResponseRecord {
        version_properties: Some(VersionProperties {
            current_version: 1,
            compression_strategy: 0,
            partition_count: 2,
            partitioner_class: DEFAULT_PARTITIONER_CLASS.to_string(),
            partitioner_params: HashMap::new(),
            amplification_factor: 1,
            storage_mode: 0,
        }),
        versions: vec![1],
        key_schema: Some(key_schema_map),
        value_schemas: Some(value_schemas_map),
        routing_info: Some(routing_info),
        helix_group_info: None,
        batch_get_limit: 100,
        latest_super_set_value_schema_id: 1,
        external_storage_read_mode: 0,
        multi_key_long_tail_retry_thresholds_in_ms: String::new(),
    };
    serde_json::to_vec(&response).unwrap()
}

/// Serves a different value schema definition on each metadata call, so a test
/// can drive a genuine schema change through `update_cache` itself rather than
/// reaching around it with a test-only setter.
struct MockEvolvingSchemaClient {
    inner: MockMetadataHttpClient,
    definitions: Vec<&'static str>,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl TransportClient for MockEvolvingSchemaClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if !request_path.contains("/metadata/") {
            return self.inner.get(request_path).await;
        }
        let n = self
            .calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            .min(self.definitions.len() - 1);
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            mock_metadata_body(self.definitions[n]),
        ))
    }
}

#[async_trait]
impl TransportClient for MockMetadataHttpClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("discover_cluster") && self.return_discovery {
            // Return D2 service discovery response
            let response = D2ServiceDiscoveryResponse {
                cluster: Some("test-cluster".to_string()),
                name: Some("test_store".to_string()),
                error: None,
                error_type: None,
                d2_service: Some(DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME.to_string()),
                server_d2_service: Some("venice-server".to_string()),
                zk_address: Some("zk1:2181".to_string()),
                kafka_bootstrap_servers: Some("kafka1:9092".to_string()),
            };
            let body = serde_json::to_vec(&response).unwrap();
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                body,
            ))
        } else if request_path.contains("/metadata/") {
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                mock_metadata_body("\"int\""),
            ))
        } else {
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                vec![],
            ))
        }
    }
}

/// Serves the mock metadata with one version record changed.
struct MockVersionPropertiesClient {
    inner: MockMetadataHttpClient,
    partition_count: i32,
    compression_strategy: i32,
}

#[async_trait]
impl TransportClient for MockVersionPropertiesClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if !request_path.contains("/metadata/") {
            return self.inner.get(request_path).await;
        }
        let mut response: MetadataResponseRecord =
            serde_json::from_slice(&mock_metadata_body("\"int\"")).unwrap();
        let properties = response.version_properties.as_mut().unwrap();
        properties.partition_count = self.partition_count;
        properties.compression_strategy = self.compression_strategy;
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            serde_json::to_vec(&response).unwrap(),
        ))
    }
}

/// A version with no partitions can't be routed, and one with a compression strategy this client
/// does not know can't be read. Java fails the refresh on the latter (RequestBasedMetadata.java
/// lines 528-529). Both fail it here, before anything about the version is recorded.
/// Answers metadata requests after `delay`, as a slow server would.
struct MockSlowMetadataClient {
    inner: MockMetadataHttpClient,
    delay: Duration,
}

#[async_trait]
impl TransportClient for MockSlowMetadataClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("/metadata/") {
            tokio::time::sleep(self.delay).await;
        }
        self.inner.get(request_path).await
    }
}

/// Java dates the cache from when the refresh began (RequestBasedMetadata.java line 500), so the
/// staleness gauge counts the refresh's own time, warmup included.
#[tokio::test]
async fn staleness_counts_from_when_the_refresh_began() {
    let delay = Duration::from_millis(200);
    let client: Arc<dyn TransportClient> = Arc::new(MockSlowMetadataClient {
        inner: MockMetadataHttpClient {
            return_discovery: true,
        },
        delay,
    });
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test_no_warmup(),
        client.clone(),
    );
    metadata.set_metadata_transport_client(client);
    metadata.discover_d2_service().await.unwrap();
    metadata.update_cache(false).await.unwrap();
    let staleness = metadata.get_cluster_metrics().staleness_ms_for_test();
    assert!(
        staleness >= delay.as_millis() as i64,
        "staleness right after a {delay:?} refresh was {staleness}ms"
    );
}

#[tokio::test]
async fn a_version_with_no_partitions_or_an_unknown_compression_fails_the_refresh() {
    for (partition_count, compression_strategy, expected) in [
        (0, CompressionStrategy::NoOp as i32, "partition count"),
        (-1, CompressionStrategy::NoOp as i32, "partition count"),
        (2, 42, "compression strategy"),
    ] {
        let client: Arc<dyn TransportClient> = Arc::new(MockVersionPropertiesClient {
            inner: MockMetadataHttpClient {
                return_discovery: true,
            },
            partition_count,
            compression_strategy,
        });
        let metadata = RequestBasedMetadata::set_cluster_discovery_client(
            ClientConfig::for_test_no_warmup(),
            client.clone(),
        );
        metadata.set_metadata_transport_client(client);
        metadata.discover_d2_service().await.unwrap();
        let version_before = metadata.current_version.load(Ordering::Acquire);
        match metadata.update_cache(false).await {
            Err(VeniceError::InvalidMetadataResponse(msg)) => {
                assert!(msg.contains(expected), "{msg}")
            }
            other => panic!("expected InvalidMetadataResponse, got {other:?}"),
        }
        assert_eq!(
            metadata.current_version.load(Ordering::Acquire),
            version_before
        );
        assert!(metadata.version_partition_count_map.is_empty());
        assert!(metadata.version_compression_strategy_map.is_empty());
    }
}

#[tokio::test]
async fn test_update_cache_success() {
    let config = ClientConfig::for_test_no_warmup();

    let client: Arc<dyn TransportClient> = Arc::new(MockMetadataHttpClient {
        return_discovery: true,
    });
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client.clone());
    metadata.set_metadata_transport_client(client);

    // First discover the D2 service
    metadata.discover_d2_service().await.unwrap();

    // Now update cache should succeed
    let result = metadata.update_cache(false).await;
    assert!(result.is_ok());

    // Verify batch get limit was updated
    assert_eq!(metadata.get_batch_get_limit(), 100);

    // Verify version was set
    assert_eq!(
        metadata
            .current_version
            .load(std::sync::atomic::Ordering::Acquire),
        1
    );
}

#[tokio::test]
async fn test_refresh_reuses_allocations_for_unchanged_value_schemas() {
    let config = ClientConfig::for_test_no_warmup();

    let client: Arc<dyn TransportClient> = Arc::new(MockMetadataHttpClient {
        return_discovery: true,
    });
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client.clone());
    metadata.set_metadata_transport_client(client);
    metadata.discover_d2_service().await.unwrap();

    // The mock returns the same value schema on every call, so the second
    // refresh must not reallocate it.
    metadata.update_cache(false).await.unwrap();
    let first = metadata.schemas.load().value_schema_arc(1).unwrap();

    metadata.update_cache(false).await.unwrap();
    let second = metadata.schemas.load().value_schema_arc(1).unwrap();

    assert!(
        Arc::ptr_eq(&first, &second),
        "a value schema whose definition did not change must keep its allocation \
         across a refresh: transcoders downstream cache decode plans keyed on the \
         address of the borrowed Schema, so reallocating an identical schema lets a \
         later schema reuse the address and silently inherit the wrong plan"
    );
}

#[tokio::test]
async fn test_refresh_reuses_allocation_for_unchanged_key_schema() {
    let config = ClientConfig::for_test_no_warmup();

    let client: Arc<dyn TransportClient> = Arc::new(MockMetadataHttpClient {
        return_discovery: true,
    });
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client.clone());
    metadata.set_metadata_transport_client(client);
    metadata.discover_d2_service().await.unwrap();

    // `get_key_schema` is public and hands out this Arc, so refreshing an
    // unchanged key schema must not hand callers a different allocation.
    metadata.update_cache(false).await.unwrap();
    let first = metadata.get_key_schema().unwrap();

    metadata.update_cache(false).await.unwrap();
    let second = metadata.get_key_schema().unwrap();

    assert!(Arc::ptr_eq(&first, &second));
}

#[tokio::test]
async fn test_refresh_replaces_allocation_when_value_schema_changes() {
    let config = ClientConfig::for_test_no_warmup();

    // The definition served for id 1 changes between the two refreshes, so the
    // replace path inside `update_cache` is what is under test here — reuse must
    // be keyed on the definition, not merely on the id.
    let client: Arc<dyn TransportClient> = Arc::new(MockEvolvingSchemaClient {
        inner: MockMetadataHttpClient {
            return_discovery: true,
        },
        definitions: vec!["\"int\"", "\"long\""],
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client.clone());
    metadata.set_metadata_transport_client(client);
    metadata.discover_d2_service().await.unwrap();

    metadata.update_cache(false).await.unwrap();
    let first = metadata.schemas.load().value_schema_arc(1).unwrap();
    assert_eq!(first.as_ref(), &Schema::Int);

    metadata.update_cache(false).await.unwrap();
    let changed = metadata.schemas.load().value_schema_arc(1).unwrap();

    assert!(
        !Arc::ptr_eq(&first, &changed),
        "a value schema whose definition changed must be re-parsed and republished"
    );
    assert_eq!(changed.as_ref(), &Schema::Long);
}

#[tokio::test]
async fn test_update_cache_without_discovery_fails() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockMetadataHttpClient {
        return_discovery: false,
    });
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Update cache without discovery should fail
    let result = metadata.update_cache(true).await;
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), VeniceError::MetadataError(_)));
}

#[tokio::test]
async fn test_start_completes_successfully() {
    let config = ClientConfig::for_test_no_warmup();

    let client: Arc<dyn TransportClient> = Arc::new(MockMetadataHttpClient {
        return_discovery: true,
    });
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config,
        client.clone(),
    ));
    metadata.set_metadata_transport_client(client);

    // Start should complete successfully
    let metadata_clone = Arc::clone(&metadata);
    let start_task = tokio::spawn(async move { metadata_clone.start().await });

    // Wait a bit for start to complete
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify metadata is ready
    assert!(metadata.is_ready());

    // Cleanup
    metadata.close().await;

    // Cancel the start task if still running
    start_task.abort();
}

/// Hangs the first metadata fetch and serves the mock metadata after that.
struct MockHangFirstMetadataClient {
    inner: MockMetadataHttpClient,
    metadata_calls: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl TransportClient for MockHangFirstMetadataClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("/metadata/")
            && self.metadata_calls.fetch_add(1, Ordering::SeqCst) == 0
        {
            std::future::pending::<()>().await;
        }
        self.inner.get(request_path).await
    }
}

/// Java's refresh() schedules the next refresh whatever happened (RequestBasedMetadata.java lines
/// 870-876). A start() dropped during the initial refresh, here by a timeout, still leaves the
/// refresh loop running, and the loop makes the metadata ready.
#[tokio::test(start_paused = true)]
async fn a_start_dropped_during_the_initial_refresh_still_leaves_the_refresh_loop() {
    let client: Arc<dyn TransportClient> = Arc::new(MockHangFirstMetadataClient {
        inner: MockMetadataHttpClient {
            return_discovery: true,
        },
        metadata_calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test_no_warmup(),
        client.clone(),
    );
    metadata.set_metadata_transport_client(client);

    let start = tokio::time::timeout(Duration::from_secs(1), metadata.start()).await;
    assert!(start.is_err(), "the first metadata fetch hangs");
    assert!(!metadata.is_ready());

    tokio::time::timeout(Duration::from_secs(30), metadata.wait_until_ready())
        .await
        .expect("the refresh loop makes the metadata ready");
    metadata.close().await;
}

/// Serves the mock metadata, panicking on the metadata fetch with index `panic_on`.
struct MockPanickingMetadataClient {
    inner: MockMetadataHttpClient,
    panic_on: usize,
    metadata_calls: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl TransportClient for MockPanickingMetadataClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("/metadata/")
            && self.metadata_calls.fetch_add(1, Ordering::SeqCst) == self.panic_on
        {
            panic!("the transport panicked");
        }
        self.inner.get(request_path).await
    }
}

/// Java catches every exception a refresh throws, so the periodic refresh goes on
/// (RequestBasedMetadata.java lines 867-868). A refresh that panics, here in the transport, fails
/// only that refresh, whether it is start()'s initial refresh or a later one.
#[tokio::test(start_paused = true)]
async fn a_refresh_that_panics_fails_only_that_refresh() {
    for panic_on in [0, 1] {
        let client = Arc::new(MockPanickingMetadataClient {
            inner: MockMetadataHttpClient {
                return_discovery: true,
            },
            panic_on,
            metadata_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let metadata = RequestBasedMetadata::set_cluster_discovery_client(
            ClientConfig::for_test_no_warmup(),
            Arc::clone(&client) as Arc<dyn TransportClient>,
        );
        metadata.set_metadata_transport_client(Arc::clone(&client) as Arc<dyn TransportClient>);

        tokio::time::timeout(Duration::from_secs(30), metadata.start())
            .await
            .expect("start() finishes once a refresh succeeds")
            .expect("start() succeeds");
        tokio::time::sleep(Duration::from_secs(DEFAULT_REFRESH_INTERVAL_SECS * 2 + 1)).await;
        assert!(
            client.metadata_calls.load(Ordering::SeqCst) >= 3,
            "panic_on {panic_on}: the refresh loop must keep refreshing"
        );
        metadata.close().await;
    }
}

/// The mock metadata transport, recording when it is dropped.
struct DropRecordingClient {
    inner: MockMetadataHttpClient,
    dropped: Arc<AtomicBool>,
}

impl Drop for DropRecordingClient {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl TransportClient for DropRecordingClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        self.inner.get(request_path).await
    }
}

/// Java shuts its warmup executor down in close() (RequestBasedMetadata.java line 911). Here
/// close() also drops the discovery and metadata transports, since with ZooKeeper discovery each
/// keeps a watch task running until it is dropped, even while the closed client is still held.
#[tokio::test]
async fn close_drops_the_transports_and_cancels_warmups() {
    let discovery_dropped = Arc::new(AtomicBool::new(false));
    let metadata_dropped = Arc::new(AtomicBool::new(false));
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test_no_warmup(),
        Arc::new(DropRecordingClient {
            inner: MockMetadataHttpClient {
                return_discovery: true,
            },
            dropped: Arc::clone(&discovery_dropped),
        }),
    );
    metadata.set_metadata_transport_client(Arc::new(DropRecordingClient {
        inner: MockMetadataHttpClient {
            return_discovery: true,
        },
        dropped: Arc::clone(&metadata_dropped),
    }));
    metadata.start().await.unwrap();

    struct SetOnDrop(Arc<AtomicBool>);
    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let warmup_cancelled = Arc::new(AtomicBool::new(false));
    let guard = SetOnDrop(Arc::clone(&warmup_cancelled));
    metadata.warmup_futures.insert(
        "http://host1:8080".to_string(),
        crate::meta::connection_warmup::WarmupEntry {
            handle: tokio::spawn(async move {
                let _guard = guard;
                std::future::pending::<()>().await;
            }),
            succeeded: Arc::new(AtomicBool::new(false)),
        },
    );
    assert!(!discovery_dropped.load(Ordering::SeqCst));
    assert!(!metadata_dropped.load(Ordering::SeqCst));

    metadata.close().await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(discovery_dropped.load(Ordering::SeqCst));
    assert!(metadata_dropped.load(Ordering::SeqCst));
    assert!(warmup_cancelled.load(Ordering::SeqCst));
    assert!(metadata.warmup_futures.is_empty());
}

#[tokio::test]
async fn test_close_clears_caches() {
    let config = ClientConfig::for_test_no_warmup();

    let client: Arc<dyn TransportClient> = Arc::new(MockMetadataHttpClient {
        return_discovery: true,
    });
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client.clone());
    metadata.set_metadata_transport_client(client);

    // Discover and update cache to populate data
    metadata.discover_d2_service().await.unwrap();
    metadata.update_cache(false).await.unwrap();

    // Verify some data exists
    assert_eq!(metadata.get_batch_get_limit(), 100);

    // Close should clear all caches
    metadata.close().await;

    // Verify caches are cleared
    assert!(metadata.ready_to_serve_instances_map.is_empty());
    assert!(metadata.version_partition_count_map.is_empty());
    assert!(metadata.version_compression_strategy_map.is_empty());
}

#[tokio::test]
async fn test_start_and_close() {
    let config = ClientConfig::for_test_no_warmup();

    let client: Arc<dyn TransportClient> = Arc::new(MockMetadataHttpClient {
        return_discovery: true,
    });
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config,
        client.clone(),
    ));
    metadata.set_metadata_transport_client(client);

    let metadata_clone = Arc::clone(&metadata);
    let start_task = tokio::spawn(async move { metadata_clone.start().await });

    // Wait for metadata to be ready
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Should be ready after start
    assert!(metadata.is_ready());

    // Close should stop the refresh loop
    metadata.close().await;

    // Cancel start task
    start_task.abort();
}

#[test]
fn test_whether_to_switch_to_fetched_current_version() {
    use std::collections::HashSet;

    let mut active_versions = HashSet::new();
    active_versions.insert(1);
    active_versions.insert(2);

    let mut routing_info = HashMap::new();
    routing_info.insert(0, vec!["host1".to_string()]);
    routing_info.insert(1, vec!["host2".to_string()]);

    // Same version - no switch
    assert!(
        !RequestBasedMetadata::whether_to_switch_to_fetched_current_version(
            "test",
            &active_versions,
            1,
            1,
            2,
            &routing_info
        )
    );

    // Current not active - should switch
    assert!(
        RequestBasedMetadata::whether_to_switch_to_fetched_current_version(
            "test",
            &active_versions,
            99,
            2,
            2,
            &routing_info
        )
    );

    // Partitions ready - should switch
    assert!(
        RequestBasedMetadata::whether_to_switch_to_fetched_current_version(
            "test",
            &active_versions,
            1,
            2,
            2,
            &routing_info
        )
    );
}

#[test]
fn test_is_partition_resources_ready() {
    let mut routing_info = HashMap::new();

    // Empty routing - not ready
    assert!(!RequestBasedMetadata::is_partition_resources_ready(
        1,
        2,
        &routing_info
    ));

    // Add partitions
    routing_info.insert(0, vec!["host1".to_string()]);
    routing_info.insert(1, vec!["host2".to_string()]);

    // All partitions present - ready
    assert!(RequestBasedMetadata::is_partition_resources_ready(
        1,
        2,
        &routing_info
    ));

    // Missing partition - not ready
    assert!(!RequestBasedMetadata::is_partition_resources_ready(
        1,
        3,
        &routing_info
    ));

    // Empty replica list - not ready
    routing_info.insert(2, vec![]);
    assert!(!RequestBasedMetadata::is_partition_resources_ready(
        1,
        3,
        &routing_info
    ));
}

#[tokio::test]
async fn test_get_replicas() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Add some replicas manually for testing
    metadata
        .ready_to_serve_instances_map
        .insert("1_0".to_string(), vec!["host1:8080".to_string()]);

    let replicas = metadata.get_replicas(1, 0);
    assert_eq!(replicas.len(), 1);
    assert_eq!(replicas[0], "host1:8080");

    // Non-existent partition
    let replicas = metadata.get_replicas(1, 99);
    assert_eq!(replicas.len(), 0);
}

#[test]
fn test_get_key_schema() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Initially None
    assert!(metadata.get_key_schema().is_none());

    // Set a key schema via the ArcSwap test helper.
    metadata.set_key_schema_for_test("\"string\"");

    // Now should return the schema
    assert!(metadata.get_key_schema().is_some());
}

#[test]
fn test_get_value_schema() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Add value schema via the ArcSwap test helper.
    metadata.insert_value_schema_str_for_test(1, "\"int\"".to_string());

    // Should return the schema
    assert!(metadata.get_value_schema(1).is_some());
    assert!(metadata.get_value_schema(99).is_none());
}

#[test]
fn test_get_value_schema_id() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Add value schema via the ArcSwap test helper.
    metadata.insert_value_schema_str_for_test(5, "\"string\"".to_string());

    // Should find the schema ID
    assert_eq!(metadata.get_value_schema_id(&Schema::String), Some(5));
    assert_eq!(metadata.get_value_schema_id(&Schema::Int), None);
}

#[test]
fn test_get_compressor_noop() {
    use crate::compression::CompressionStrategy;
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);
    let result = metadata.get_compressor(CompressionStrategy::NoOp, 1);
    assert!(result.is_ok());
    assert_eq!(
        result.unwrap().compression_strategy(),
        CompressionStrategy::NoOp
    );
}

#[test]
fn test_get_compressor_gzip() {
    use crate::compression::CompressionStrategy;
    let config = ClientConfig::for_test();

    let metadata =
        RequestBasedMetadata::set_cluster_discovery_client(config, Arc::new(MockHttpClient));
    let result = metadata.get_compressor(CompressionStrategy::Gzip, 1);
    assert!(result.is_ok());
    assert_eq!(
        result.unwrap().compression_strategy(),
        CompressionStrategy::Gzip
    );
}

#[test]
fn test_get_compressor_zstd_with_dict_no_dictionary_returns_error() {
    use crate::compression::CompressionStrategy;
    let config = ClientConfig::for_test();

    let metadata =
        RequestBasedMetadata::set_cluster_discovery_client(config, Arc::new(MockHttpClient));
    // No dictionary stored — must return an error.
    let result = metadata.get_compressor(CompressionStrategy::ZstdWithDict, 1);
    assert!(matches!(result, Err(VeniceError::ClientException(_))));
}

#[test]
fn test_get_compressor_zstd_with_dict_with_dictionary() {
    use crate::compression::CompressionStrategy;
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Insert a real dictionary so the factory can create the compressor.
    let samples: Vec<Vec<u8>> = (0..50)
        .map(|i| format!("sample_data_{:04}", i).into_bytes())
        .collect();
    let sample_refs: Vec<&[u8]> = samples.iter().map(|s| s.as_slice()).collect();
    let dict =
        zstd::dict::from_samples(&sample_refs, 1024).expect("failed to build test dictionary");

    metadata.version_zstd_dictionary_map.insert(3, dict);

    let result = metadata.get_compressor(CompressionStrategy::ZstdWithDict, 3);
    assert!(result.is_ok());
    assert_eq!(
        result.unwrap().compression_strategy(),
        CompressionStrategy::ZstdWithDict
    );
}

/// Responses written with v5 and v6 decode with the embedded schemas, and carry the retry
/// policy v5 added.
#[tokio::test]
async fn test_deserialize_metadata_response_written_with_v5_and_v6() {
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test(),
        Arc::new(MockHttpClient),
    );
    for schema_id in [5, 6] {
        let schema = crate::schema::embedded_metadata_response_schema(schema_id)
            .unwrap()
            .unwrap();
        let (payload, expected) =
            crate::schema::test_schemas::SyntheticStore::small().encode(&schema);
        let response = TransportClientResponse {
            schema_id,
            compression_strategy: CompressionStrategy::NoOp,
            body: payload.into(),
        };
        let record = metadata
            .deserialize_metadata_response(&response)
            .await
            .unwrap();
        assert_eq!(record.multi_key_long_tail_retry_thresholds_in_ms, "1-:50");
        assert_eq!(serde_json::to_value(&record).unwrap(), expected);
    }
}

#[tokio::test]
async fn test_deserialize_metadata_response_with_valid_avro() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // A metadata response written with schema id 2, one of the embedded
    // writer schemas.
    let schema = crate::schema::embedded_metadata_response_schema(2)
        .unwrap()
        .unwrap();
    let (payload, _) = crate::schema::test_schemas::SyntheticStore::small().encode(&schema);

    // Create response with valid schema ID
    let response = TransportClientResponse {
        schema_id: 2,
        compression_strategy: CompressionStrategy::NoOp,
        body: payload.into(),
    };

    let result = metadata.deserialize_metadata_response(&response).await;
    assert!(result.is_ok());

    let metadata_record = result.unwrap();
    assert!(metadata_record.version_properties.is_some());
    assert_eq!(metadata_record.batch_get_limit, 500);
}

/// Serves `MetadataResponseRecord` schemas as routers do, from
/// `value_schema/venice_system_store_SERVER_METADATA_RESPONSE/<id>`, and counts the requests.
struct SchemaRouter {
    schemas: HashMap<i32, String>,
    requests: std::sync::atomic::AtomicUsize,
}

impl SchemaRouter {
    fn new(schemas: impl IntoIterator<Item = (i32, String)>) -> Self {
        Self {
            schemas: schemas.into_iter().collect(),
            requests: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl TransportClient for SchemaRouter {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        let schema = request_path
            .strip_prefix("/value_schema/venice_system_store_SERVER_METADATA_RESPONSE/")
            .and_then(|id| id.parse::<i32>().ok())
            .and_then(|id| self.schemas.get(&id).map(|schema| (id, schema)));
        // A router answers an unknown schema id with 404.
        let Some((id, schema)) = schema else {
            return Err(VeniceError::KeyNotFound);
        };
        let body = serde_json::json!({
            "cluster": "venice-cluster0",
            "name": "venice_system_store_SERVER_METADATA_RESPONSE",
            "error": null,
            "errorType": null,
            "id": id,
            "derivedSchemaId": -1,
            "schemaStr": schema,
        });
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            serde_json::to_vec(&body).unwrap(),
        ))
    }
}

/// A server newer than the client writes a `MetadataResponseRecord` version the client does not
/// embed. As the Java client does, the client fetches that version's schema from the routers and
/// reads the response into the newest version it embeds. The version here, standing in for a
/// future one, is v4 with a field added inside `VersionProperties`, as v4 did, which shifts every
/// field after it, and one appended at the top level. The added field is a timestamp, which the
/// client's conversion of records does not handle, so the record has to be resolved before it is
/// converted; the fields v5 and v6 added take their defaults.
#[tokio::test]
async fn test_deserialize_metadata_response_from_a_newer_server() {
    use apache_avro::types::Value;

    let v4 = crate::schema::embedded_metadata_response_schema(4)
        .unwrap()
        .unwrap();
    let (v4_bytes, expected) = crate::schema::test_schemas::SyntheticStore::small().encode(&v4);

    let mut v7: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/resources/schema/MetadataResponseRecordV4.avsc"
    )))
    .unwrap();
    assert_eq!(v7["fields"][0]["name"], "versionMetadata");
    v7["fields"][0]["type"][1]["fields"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "name": "addedInside",
            "type": {"type": "long", "logicalType": "timestamp-millis"},
            "default": 0
        }));
    v7["fields"].as_array_mut().unwrap().push(
        serde_json::json!({"name": "appendedText", "type": ["null", "string"], "default": null}),
    );
    let v7_text = v7.to_string();
    let v7 = apache_avro::Schema::parse_str(&v7_text).unwrap();

    let Value::Record(mut fields) =
        apache_avro::from_avro_datum(&v4, &mut v4_bytes.as_slice(), None).unwrap()
    else {
        panic!("MetadataResponseRecord is a record");
    };
    let Value::Union(_, version_properties) = &mut fields[0].1 else {
        panic!("versionMetadata is a union");
    };
    let Value::Record(version_fields) = version_properties.as_mut() else {
        panic!("VersionProperties is a record");
    };
    version_fields.push(("addedInside".to_string(), Value::TimestampMillis(1_234_567)));
    fields.push((
        "appendedText".to_string(),
        Value::Union(1, Box::new(Value::String("appended".to_string()))),
    ));
    let v7_bytes = apache_avro::to_avro_datum(&v7, Value::Record(fields)).unwrap();
    // Read with v4 instead, the bytes do not give the record back.
    let as_v4 = crate::schema::deserialize_metadata_response(&v7_bytes, &v4, None);
    assert!(as_v4.is_err_and(|e| e.to_string().contains("Avro decode")));

    let router = Arc::new(SchemaRouter::new([(7, v7_text)]));
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test(),
        router.clone(),
    );
    // An embedded version is read without asking the routers.
    let embedded = TransportClientResponse {
        schema_id: 4,
        compression_strategy: CompressionStrategy::NoOp,
        body: v4_bytes.into(),
    };
    let record = metadata
        .deserialize_metadata_response(&embedded)
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(&record).unwrap(), expected);
    assert_eq!(router.requests(), 0);

    let newer = TransportClientResponse {
        schema_id: 7,
        compression_strategy: CompressionStrategy::NoOp,
        body: v7_bytes.into(),
    };
    for _ in 0..2 {
        let record = metadata
            .deserialize_metadata_response(&newer)
            .await
            .expect("a schema id 7 response decodes with the routers' schema");
        assert_eq!(serde_json::to_value(&record).unwrap(), expected);
    }
    // The fetched schema is kept.
    assert_eq!(router.requests(), 1);
}

/// When the routers cannot provide the schema a response was written with, the response is not
/// read at all, even if its bytes would decode with an embedded schema; the next refresh asks the
/// routers again. The Java client also fails the refresh in this case.
#[tokio::test]
async fn test_metadata_response_with_a_schema_the_routers_lack_fails() {
    let v4 = crate::schema::embedded_metadata_response_schema(4)
        .unwrap()
        .unwrap();
    let (v4_bytes, _) = crate::schema::test_schemas::SyntheticStore::small().encode(&v4);
    let router = Arc::new(SchemaRouter::new([]));
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test(),
        router.clone(),
    );
    let response = TransportClientResponse {
        schema_id: 7,
        compression_strategy: CompressionStrategy::NoOp,
        body: v4_bytes.into(),
    };
    for attempt in 1..=2 {
        let error = metadata
            .deserialize_metadata_response(&response)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("no metadata response schema 7"),
            "{error}"
        );
        assert_eq!(router.requests(), attempt);
    }
}

#[tokio::test]
async fn test_deserialize_metadata_response_with_invalid_schema_id() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Create JSON response with invalid schema ID (should use JSON path)
    let json_data = r#"{
        "versionMetadata": {
            "currentVersion": 1,
            "compressionStrategy": 0,
            "partitionCount": 2,
            "partitionerClass": "com.linkedin.venice.partitioner.DefaultVenicePartitioner",
            "partitionerParams": {},
            "amplificationFactor": 1
        },
        "versions": [1],
        "keySchema": null,
        "valueSchemas": null,
        "latestSuperSetValueSchemaId": -1,
        "routingInfo": null,
        "helixGroupInfo": null,
        "batchGetLimit": 150
    }"#;

    let response = TransportClientResponse {
        schema_id: -1, // Invalid schema ID, should trigger JSON path
        compression_strategy: CompressionStrategy::NoOp,
        body: json_data.as_bytes().to_vec().into(),
    };

    let result = metadata.deserialize_metadata_response(&response).await;
    assert!(result.is_ok());

    let metadata_record = result.unwrap();
    assert!(metadata_record.version_properties.is_some());
    assert_eq!(metadata_record.batch_get_limit, 150);
}

#[tokio::test]
async fn test_deserialize_metadata_response_avro_fallback_to_json() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Create JSON response with valid schema ID but non-Avro data
    // This should try Avro first, fail, then fall back to JSON
    let json_data = r#"{
        "versionMetadata": {
            "currentVersion": 2,
            "compressionStrategy": 1,
            "partitionCount": 3,
            "partitionerClass": "com.linkedin.venice.partitioner.DefaultVenicePartitioner",
            "partitionerParams": {"key": "value"},
            "amplificationFactor": 2
        },
        "versions": [1, 2],
        "keySchema": {"1": "test_schema"},
        "valueSchemas": {"1": "value_schema"},
        "latestSuperSetValueSchemaId": 2,
        "routingInfo": {"0": ["host1:8080"]},
        "helixGroupInfo": {"host1": 0},
        "batchGetLimit": 200
    }"#;

    let response = TransportClientResponse {
        schema_id: 1, // Valid schema ID, will try Avro first
        compression_strategy: CompressionStrategy::NoOp,
        body: json_data.as_bytes().to_vec().into(),
    };

    let result = metadata.deserialize_metadata_response(&response).await;
    assert!(result.is_ok());

    let metadata_record = result.unwrap();
    assert!(metadata_record.version_properties.is_some());
    let version_properties = metadata_record.version_properties.unwrap();
    assert_eq!(version_properties.current_version, 2);
    assert_eq!(metadata_record.batch_get_limit, 200);
}

#[tokio::test]
async fn test_deserialize_metadata_response_invalid_json() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Create response with invalid JSON data
    let invalid_data = b"not valid json or avro";

    let response = TransportClientResponse {
        schema_id: -1, // Invalid schema ID, will use JSON path
        compression_strategy: CompressionStrategy::NoOp,
        body: invalid_data.to_vec().into(),
    };

    let result = metadata.deserialize_metadata_response(&response).await;
    assert!(result.is_err());
    match result {
        Err(VeniceError::InvalidMetadataResponse(_)) => {
            // Expected error
        }
        _ => panic!("Expected InvalidMetadataResponse error"),
    }
}

#[tokio::test]
async fn test_deserialize_metadata_response_json_fallback_with_valid_schema_id() {
    let config = ClientConfig::for_test();

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Create response with valid schema ID but data that will cause issues
    // We'll use JSON data that should fall back after Avro fails
    let json_data = r#"{
        "versionMetadata": null,
        "versions": [],
        "keySchema": null,
        "valueSchemas": null,
        "latestSuperSetValueSchemaId": -1,
        "routingInfo": null,
        "helixGroupInfo": null,
        "batchGetLimit": 150
    }"#;

    let response = TransportClientResponse {
        schema_id: 5, // Valid schema ID
        compression_strategy: CompressionStrategy::NoOp,
        body: json_data.as_bytes().to_vec().into(),
    };

    // Should successfully fall back to JSON even with valid schema ID
    let result = metadata.deserialize_metadata_response(&response).await;
    assert!(result.is_ok());

    let metadata_record = result.unwrap();
    assert!(metadata_record.version_properties.is_none());
    assert_eq!(metadata_record.versions.len(), 0);
    assert_eq!(metadata_record.batch_get_limit, 150);
}

#[tokio::test]
async fn test_route_request() {
    use crate::partitioner::DefaultVenicePartitioner;

    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Setup: Add partitioner and replicas
    let partitioner = Arc::new(DefaultVenicePartitioner::new());
    metadata
        .version_partitioner_map
        .insert(1, partitioner.clone());
    metadata.version_partition_count_map.insert(1, 3);

    // Add replica instances for all partitions (0, 1, 2)
    let mut all_replicas = Vec::new();
    for partition_id in 0..3 {
        let key = RequestBasedMetadata::get_version_partition_map_key(1, partition_id);
        let replicas = vec![
            format!("http://host1-p{}:8080", partition_id),
            format!("http://host2-p{}:8080", partition_id),
        ];
        all_replicas.extend(replicas.clone());
        metadata.ready_to_serve_instances_map.insert(key, replicas);
    }

    // Setup helix group info for routing strategy
    let mut helix_info = std::collections::HashMap::new();
    for (idx, replica) in all_replicas.iter().enumerate() {
        helix_info.insert(replica.clone(), idx as i32);
    }
    metadata
        .routing_strategy
        .update_helix_group_info(helix_info);

    // Test routing a key
    let test_key = b"test_key";
    let mut request_context: GetRequestContext<VeniceKey<String>> = GetRequestContext::new();
    request_context.set_serialized_key(test_key.to_vec());
    request_context.base_mut().set_current_version(1);

    let result = metadata.route_request(&mut request_context).await;

    assert!(result.is_ok());
    let partition_id = request_context.get_partition_id();
    let replica = request_context.get_route();
    assert!((0..3).contains(&partition_id));
    // Check that replica is not empty and matches one of the expected replicas
    assert!(!replica.is_empty());
    assert!(replica.starts_with("http://"));
    assert!(replica.contains(&format!("-p{}", partition_id)));
}

#[tokio::test]
async fn test_route_request_no_replicas() {
    use crate::partitioner::DefaultVenicePartitioner;

    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Setup: Add partitioner but NO replicas
    let partitioner = Arc::new(DefaultVenicePartitioner::new());
    metadata
        .version_partitioner_map
        .insert(1, partitioner.clone());
    metadata.version_partition_count_map.insert(1, 3);

    // Test routing a key - should fail with no replicas
    let test_key = b"test_key";
    let mut request_context: GetRequestContext<VeniceKey<String>> = GetRequestContext::new();
    request_context.set_serialized_key(test_key.to_vec());
    request_context.base_mut().set_current_version(1);

    let result = metadata.route_request(&mut request_context).await;

    // Should succeed but route should be empty (non-available partition added)
    assert!(result.is_ok());
    // Check that the partition is marked as non-available
    assert!(
        request_context
            .base()
            .get_non_available_replica_partitions()
            .contains(&request_context.get_partition_id())
    );
}

#[tokio::test]
async fn test_route_request_auto_serializes_key() {
    use crate::partitioner::DefaultVenicePartitioner;

    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Set a string key schema via the ArcSwap test helper.
    metadata.set_key_schema_for_test("\"string\"");

    // Setup partitioner and replicas
    let partitioner = Arc::new(DefaultVenicePartitioner::new());
    metadata.version_partitioner_map.insert(1, partitioner);
    metadata.version_partition_count_map.insert(1, 3);

    let mut all_replicas = Vec::new();
    for partition_id in 0..3 {
        let key = RequestBasedMetadata::get_version_partition_map_key(1, partition_id);
        let replicas = vec![
            format!("http://host1-p{}:8080", partition_id),
            format!("http://host2-p{}:8080", partition_id),
        ];
        all_replicas.extend(replicas.clone());
        metadata.ready_to_serve_instances_map.insert(key, replicas);
    }
    let mut helix_info = std::collections::HashMap::new();
    for (idx, replica) in all_replicas.iter().enumerate() {
        helix_info.insert(replica.clone(), idx as i32);
    }
    metadata
        .routing_strategy
        .update_helix_group_info(helix_info);

    // Create request context with a typed key but NO serialized_key set
    let mut request_context: GetRequestContext<VeniceKey<String>> = GetRequestContext::new();
    request_context.set_key(VeniceKey::from_string("my_store_key".to_string()));
    request_context.base_mut().set_current_version(1);
    assert!(
        request_context.get_serialized_key().is_empty(),
        "serialized_key should be empty before route_request"
    );

    let result = metadata.route_request(&mut request_context).await;

    assert!(result.is_ok(), "route_request failed: {:?}", result);
    assert!(
        !request_context.get_serialized_key().is_empty(),
        "serialized_key should be populated after route_request"
    );
    assert!(request_context.get_partition_id() >= 0);
    assert!(!request_context.get_route().is_empty());
}

#[test]
fn test_get_replica() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Setup: Add replica instances
    let key = RequestBasedMetadata::get_version_partition_map_key(1, 0);
    let replicas = vec![
        "http://host1:8080".to_string(),
        "http://host2:8080".to_string(),
        "http://host3:8080".to_string(),
    ];
    metadata
        .ready_to_serve_instances_map
        .insert(key, replicas.clone());

    // Setup helix group info for routing strategy
    let mut helix_info = HashMap::new();
    helix_info.insert("http://host1:8080".to_string(), 0);
    helix_info.insert("http://host2:8080".to_string(), 1);
    helix_info.insert("http://host3:8080".to_string(), 2);
    metadata
        .routing_strategy
        .update_helix_group_info(helix_info);

    // Test without exclusions
    let excluded = std::collections::HashSet::new();
    let result = metadata.get_replica(12345, None, 1, 0, &excluded);
    assert!(result.is_ok());

    // Test with exclusions
    let mut excluded = std::collections::HashSet::new();
    excluded.insert("http://host1:8080".to_string());
    let result = metadata.get_replica(12345, None, 1, 0, &excluded);
    assert!(result.is_ok());
    let replica = result.unwrap();
    assert_ne!(replica, "http://host1:8080");
    assert!(replica == "http://host2:8080" || replica == "http://host3:8080");
}

#[test]
fn test_get_replica_all_excluded() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Setup: Add replica instances
    let key = RequestBasedMetadata::get_version_partition_map_key(1, 0);
    metadata.ready_to_serve_instances_map.insert(
        key,
        vec![
            "http://host1:8080".to_string(),
            "http://host2:8080".to_string(),
        ],
    );

    // Test with all instances excluded
    let mut excluded = std::collections::HashSet::new();
    excluded.insert("http://host1:8080".to_string());
    excluded.insert("http://host2:8080".to_string());
    let result = metadata.get_replica(12345, None, 1, 0, &excluded);

    assert!(result.is_err());
    match result {
        Err(VeniceError::ClientException(msg)) => {
            assert!(msg.contains("No available replicas"));
            assert!(msg.contains("after filtering"));
        }
        _ => panic!("Expected ClientException error"),
    }
}

#[test]
fn test_get_replica_request_id_distribution() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Setup: Add replica instances
    let key = RequestBasedMetadata::get_version_partition_map_key(1, 0);
    let replicas = vec![
        "http://host1:8080".to_string(),
        "http://host2:8080".to_string(),
        "http://host3:8080".to_string(),
    ];
    metadata
        .ready_to_serve_instances_map
        .insert(key, replicas.clone());

    // Setup helix group info for routing strategy
    let mut helix_info = HashMap::new();
    helix_info.insert("http://host1:8080".to_string(), 0);
    helix_info.insert("http://host2:8080".to_string(), 1);
    helix_info.insert("http://host3:8080".to_string(), 2);
    metadata
        .routing_strategy
        .update_helix_group_info(helix_info);

    let excluded = std::collections::HashSet::new();

    // Test that different request IDs can select different replicas
    let replica1 = metadata.get_replica(0, None, 1, 0, &excluded).unwrap();
    let replica2 = metadata.get_replica(1, None, 1, 0, &excluded).unwrap();
    let replica3 = metadata.get_replica(2, None, 1, 0, &excluded).unwrap();

    // All should be valid replicas
    let valid_replicas = [
        "http://host1:8080",
        "http://host2:8080",
        "http://host3:8080",
    ];
    assert!(valid_replicas.contains(&replica1.as_str()));
    assert!(valid_replicas.contains(&replica2.as_str()));
    assert!(valid_replicas.contains(&replica3.as_str()));
}

#[test]
fn test_get_routing_strategy() {
    let config = ClientConfig::test_builder()
        .client_routing_strategy_type(crate::meta::ClientRoutingStrategyType::HelixAssisted)
        .least_loaded_routing_strategy_for_helix_group_routing(false)
        .build()
        .expect("Failed to build config");
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Get the routing strategy
    let strategy = &metadata.routing_strategy;

    // Setup replicas
    let replicas = vec![
        "http://host1:8080".to_string(),
        "http://host2:8080".to_string(),
    ];

    // Test that strategy can select replicas
    // Note: Will return None since no helix group info is set up
    let result = strategy.get_replicas(12345, 0, &replicas);
    // Without helix group info, should return None
    assert!(result.is_none());

    // Setup helix group info
    let mut helix_info = HashMap::new();
    helix_info.insert("http://host1:8080".to_string(), 0);
    helix_info.insert("http://host2:8080".to_string(), 1);
    strategy.update_helix_group_info(helix_info);

    // Now should be able to select a replica
    let result = strategy.get_replicas(12345, 0, &replicas);
    assert!(result.is_some());
    let selected = result.unwrap();
    assert!(selected == "http://host1:8080" || selected == "http://host2:8080");
}

/// With Helix-assisted routing, `least_loaded_routing_strategy_for_helix_group_routing(true)` builds
/// the least-loaded group strategy, which sends every request to the group that answered multi-key
/// requests fastest; `false` builds round-robin, which alternates over the same history.
#[tokio::test(start_paused = true)]
async fn test_helix_routing_follows_the_least_loaded_setting() {
    use crate::client::request_context::{RequestContext, RequestType};
    use std::collections::HashSet;

    for least_loaded in [true, false] {
        let config = ClientConfig::test_builder()
            .client_routing_strategy_type(crate::meta::ClientRoutingStrategyType::HelixAssisted)
            .least_loaded_routing_strategy_for_helix_group_routing(least_loaded)
            .build()
            .expect("Failed to build config");
        let metadata =
            RequestBasedMetadata::set_cluster_discovery_client(config, Arc::new(MockHttpClient));
        let strategy = &metadata.routing_strategy;
        strategy.update_helix_group_info(HashMap::from([
            ("http://host1:8080".to_string(), 0),
            ("http://host2:8080".to_string(), 1),
        ]));

        let fast = RequestContext::new(1, RequestType::MultiGet).with_helix_group_id(0);
        let slow = RequestContext::new(2, RequestType::MultiGet).with_helix_group_id(1);
        assert!(strategy.track_request(&fast));
        assert!(strategy.track_request(&slow));
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        fast.complete_request();
        tokio::time::sleep(std::time::Duration::from_millis(90)).await;
        slow.complete_request();

        let groups: HashSet<i32> = (0..20)
            .map(|request_id| strategy.get_helix_group_id(request_id, -1))
            .collect();
        let expected = if least_loaded {
            HashSet::from([0])
        } else {
            HashSet::from([0, 1])
        };
        assert_eq!(groups, expected, "least_loaded {least_loaded}");
    }
}

// ========== fetch_compression_dictionary tests ==========

struct MockDictionaryHttpClient {
    dictionary_body: Vec<u8>,
}

#[async_trait]
impl TransportClient for MockDictionaryHttpClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("/dictionary/") {
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                self.dictionary_body.clone(),
            ))
        } else {
            Err(VeniceError::TransportError(anyhow::anyhow!(
                "Unexpected request path: {}",
                request_path
            )))
        }
    }
}

struct MockFailingDictionaryHttpClient;

#[async_trait]
impl TransportClient for MockFailingDictionaryHttpClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("/dictionary/") {
            Err(VeniceError::TransportError(anyhow::anyhow!(
                "Problem fetching zstd compression dictionary from URL:{}",
                request_path
            )))
        } else {
            Err(VeniceError::TransportError(anyhow::anyhow!(
                "Unexpected request path: {}",
                request_path
            )))
        }
    }
}

#[tokio::test]
async fn test_fetch_compression_dictionary_success() {
    let config = ClientConfig::for_test();

    let dictionary_data = b"mock-zstd-dictionary-data".to_vec();
    let client: Arc<dyn TransportClient> = Arc::new(MockDictionaryHttpClient {
        dictionary_body: dictionary_data.clone(),
    });
    let metadata =
        RequestBasedMetadata::set_cluster_discovery_client(config, Arc::new(MockHttpClient));
    metadata.set_replica_transport(client);

    let result = metadata
        .fetch_compression_dictionary(5, vec!["http://host1:8080".to_string()])
        .await;
    assert!(result.is_ok());

    // Verify dictionary was stored in the map
    let stored = metadata.version_zstd_dictionary_map.get(&5);
    assert!(stored.is_some());
    assert_eq!(*stored.unwrap(), dictionary_data);
}

#[tokio::test]
async fn test_fetch_compression_dictionary_stores_correct_version() {
    let config = ClientConfig::for_test();

    let client: Arc<dyn TransportClient> = Arc::new(MockDictionaryHttpClient {
        dictionary_body: b"dict-v1".to_vec(),
    });
    let metadata =
        RequestBasedMetadata::set_cluster_discovery_client(config, Arc::new(MockHttpClient));
    metadata.set_replica_transport(client);

    // Fetch dictionaries for two different versions
    metadata
        .fetch_compression_dictionary(1, vec!["http://host1:8080".to_string()])
        .await
        .unwrap();
    metadata
        .fetch_compression_dictionary(2, vec!["http://host1:8080".to_string()])
        .await
        .unwrap();

    // Both should be stored independently
    assert!(metadata.version_zstd_dictionary_map.contains_key(&1));
    assert!(metadata.version_zstd_dictionary_map.contains_key(&2));
    assert!(!metadata.version_zstd_dictionary_map.contains_key(&3));
}

#[tokio::test]
async fn test_fetch_compression_dictionary_transport_error() {
    let config = ClientConfig::for_test();

    let client: Arc<dyn TransportClient> = Arc::new(MockFailingDictionaryHttpClient);
    let metadata =
        RequestBasedMetadata::set_cluster_discovery_client(config, Arc::new(MockHttpClient));
    metadata.set_replica_transport(client);

    let result = metadata
        .fetch_compression_dictionary(5, vec!["http://host1:8080".to_string()])
        .await;
    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        VeniceError::TransportError(_)
    ));

    // Dictionary should NOT be stored on failure
    assert!(!metadata.version_zstd_dictionary_map.contains_key(&5));
}

#[tokio::test]
async fn test_fetch_compression_dictionary_without_replicas() {
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test(),
        Arc::new(MockHttpClient),
    );
    let err = metadata
        .fetch_compression_dictionary(1, Vec::new())
        .await
        .expect_err("no replica to ask");
    assert!(
        matches!(err, VeniceError::ClientException(ref m) if m.contains("no ready-to-serve replica")),
        "{err:?}"
    );
}

/// Answers dictionary requests per replica: 404 from the replicas in `not_hosting`, an empty
/// body from those in `empty`, the dictionary from any other, and records every URL.
struct ReplicaDictionaryClient {
    not_hosting: Vec<&'static str>,
    empty: Vec<&'static str>,
    requested: std::sync::Mutex<Vec<String>>,
}

impl ReplicaDictionaryClient {
    fn new(not_hosting: Vec<&'static str>, empty: Vec<&'static str>) -> Arc<Self> {
        Arc::new(Self {
            not_hosting,
            empty,
            requested: Default::default(),
        })
    }

    fn requested(&self) -> Vec<String> {
        self.requested.lock().unwrap().clone()
    }
}

#[async_trait]
impl TransportClient for ReplicaDictionaryClient {
    async fn get(&self, url: &str) -> VeniceResult<TransportClientResponse> {
        self.requested.lock().unwrap().push(url.to_string());
        let replica = url.split("/dictionary/").next().unwrap_or_default();
        if self.not_hosting.contains(&replica) {
            return Err(VeniceError::KeyNotFound);
        }
        let body = if self.empty.contains(&replica) {
            Vec::new()
        } else {
            b"dictionary".to_vec()
        };
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            body,
        ))
    }
}

fn replicas(hosts: &[&str]) -> Vec<String> {
    hosts.iter().map(|h| h.to_string()).collect()
}

/// A replica that does not host the version answers 404 and one may send an empty body; the
/// fetch moves on to the next replica until one sends the dictionary.
#[tokio::test]
async fn a_dictionary_fetch_moves_to_the_next_replica() {
    let client = ReplicaDictionaryClient::new(vec!["http://a:1"], vec!["http://b:1"]);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test(),
        Arc::new(MockHttpClient),
    );
    metadata.set_replica_transport(Arc::clone(&client) as Arc<dyn TransportClient>);

    metadata
        .fetch_compression_dictionary(4, replicas(&["http://a:1", "http://b:1", "http://c:1"]))
        .await
        .expect("the third replica has it");
    assert_eq!(
        client.requested(),
        [
            "http://a:1/dictionary/test_store/4",
            "http://b:1/dictionary/test_store/4",
            "http://c:1/dictionary/test_store/4",
        ]
    );
    assert_eq!(
        *metadata.version_zstd_dictionary_map.get(&4).unwrap(),
        b"dictionary"
    );
}

/// One fetch asks at most `MAX_DICTIONARY_FETCH_ATTEMPTS` replicas.
#[tokio::test]
async fn a_dictionary_fetch_asks_at_most_three_replicas() {
    let hosts = ["http://a:1", "http://b:1", "http://c:1", "http://d:1"];
    let client = ReplicaDictionaryClient::new(hosts.to_vec(), Vec::new());
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test(),
        Arc::new(MockHttpClient),
    );
    metadata.set_replica_transport(Arc::clone(&client) as Arc<dyn TransportClient>);

    let err = metadata
        .fetch_compression_dictionary(4, replicas(&hosts))
        .await
        .expect_err("no replica hosts it");
    assert!(matches!(err, VeniceError::KeyNotFound), "{err:?}");
    assert_eq!(client.requested().len(), MAX_DICTIONARY_FETCH_ATTEMPTS);
    assert!(!metadata.version_zstd_dictionary_map.contains_key(&4));
}

struct MockHangingDictionaryHttpClient;

#[async_trait]
impl TransportClient for MockHangingDictionaryHttpClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("/dictionary/") {
            // Simulate a hung request that never completes
            tokio::time::sleep(std::time::Duration::MAX).await;
            unreachable!()
        } else {
            Err(VeniceError::TransportError(anyhow::anyhow!(
                "Unexpected request path: {}",
                request_path
            )))
        }
    }
}

/// `fetch_compression_dictionary_with_timeout` should succeed and store the dictionary
/// when the inner fetch completes within the deadline.
#[tokio::test]
async fn test_fetch_compression_dictionary_with_timeout_success() {
    let config = ClientConfig::for_test();

    let dictionary_data = b"timeout-test-dict".to_vec();
    let client: Arc<dyn TransportClient> = Arc::new(MockDictionaryHttpClient {
        dictionary_body: dictionary_data.clone(),
    });
    let metadata =
        RequestBasedMetadata::set_cluster_discovery_client(config, Arc::new(MockHttpClient));
    metadata.set_replica_transport(client);

    let result = metadata
        .fetch_compression_dictionary_with_timeout(7, vec!["http://host1:8080".to_string()])
        .await;
    assert!(result.is_ok());

    let stored = metadata.version_zstd_dictionary_map.get(&7);
    assert!(stored.is_some());
    assert_eq!(*stored.unwrap(), dictionary_data);
}

/// `fetch_compression_dictionary_with_timeout` should return a `ClientException`
/// whose message includes the timeout duration, store name, and version when the
/// inner fetch does not complete within `ZSTD_DICT_FETCH_TIMEOUT_SECS`.
#[tokio::test(start_paused = true)]
async fn test_fetch_compression_dictionary_with_timeout_fires() {
    let config = ClientConfig::for_test();

    let client: Arc<dyn TransportClient> = Arc::new(MockHangingDictionaryHttpClient);
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config,
        Arc::new(MockHttpClient),
    ));
    metadata.set_replica_transport(client);

    // Spawn so we can advance mock time while the future is pending
    let metadata_clone = Arc::clone(&metadata);
    let task = tokio::spawn(async move {
        metadata_clone
            .fetch_compression_dictionary_with_timeout(3, vec!["http://host1:8080".to_string()])
            .await
    });

    // Advance mock clock past the deadline to fire the timeout
    tokio::time::advance(std::time::Duration::from_secs(
        ZSTD_DICT_FETCH_TIMEOUT_SECS + 1,
    ))
    .await;

    let result = task.await.expect("task panicked");
    assert!(result.is_err());
    match result.unwrap_err() {
        VeniceError::ClientException(msg) => {
            assert!(
                msg.contains("Dictionary fetch timed out after"),
                "unexpected message: {msg}"
            );
            assert!(
                msg.contains(&ZSTD_DICT_FETCH_TIMEOUT_SECS.to_string()),
                "timeout seconds missing from message: {msg}"
            );
            assert!(msg.contains("test_store"), "store name missing: {msg}");
            assert!(
                msg.contains('3'.to_string().as_str()),
                "version missing: {msg}"
            );
        }
        other => panic!("Expected ClientException, got: {other:?}"),
    }

    // Dictionary must NOT be stored when the fetch timed out
    assert!(!metadata.version_zstd_dictionary_map.contains_key(&3));
}

/// Mock that returns metadata with ZstdWithDict compression and also handles dictionary URLs.
struct MockZstdDictMetadataHttpClient;

#[async_trait]
impl TransportClient for MockZstdDictMetadataHttpClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("discover_cluster") {
            let response = D2ServiceDiscoveryResponse {
                cluster: Some("test-cluster".to_string()),
                name: Some("test_store".to_string()),
                error: None,
                error_type: None,
                d2_service: Some(DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME.to_string()),
                server_d2_service: Some("venice-server".to_string()),
                zk_address: Some("zk1:2181".to_string()),
                kafka_bootstrap_servers: Some("kafka1:9092".to_string()),
            };
            let body = serde_json::to_vec(&response).unwrap();
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                body,
            ))
        } else if request_path.contains("/metadata/") {
            let mut key_schema_map = HashMap::new();
            key_schema_map.insert("1".to_string(), "\"string\"".to_string());
            let mut value_schemas_map = HashMap::new();
            value_schemas_map.insert("1".to_string(), "\"int\"".to_string());
            let mut routing_info = HashMap::new();
            routing_info.insert("0".to_string(), vec!["http://host1:8080".to_string()]);
            routing_info.insert("1".to_string(), vec!["http://host2:8080".to_string()]);

            let response = MetadataResponseRecord {
                version_properties: Some(VersionProperties {
                    current_version: 1,
                    compression_strategy: CompressionStrategy::ZstdWithDict as i32,
                    partition_count: 2,
                    partitioner_class: DEFAULT_PARTITIONER_CLASS.to_string(),
                    partitioner_params: HashMap::new(),
                    amplification_factor: 1,
                    storage_mode: 0,
                }),
                versions: vec![1],
                key_schema: Some(key_schema_map),
                value_schemas: Some(value_schemas_map),
                routing_info: Some(routing_info),
                helix_group_info: None,
                batch_get_limit: 100,
                latest_super_set_value_schema_id: 1,
                external_storage_read_mode: 0,
                multi_key_long_tail_retry_thresholds_in_ms: String::new(),
            };
            let body = serde_json::to_vec(&response).unwrap();
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                body,
            ))
        } else if request_path.contains("/dictionary/") {
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                b"zstd-dictionary-bytes".to_vec(),
            ))
        } else {
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                vec![],
            ))
        }
    }
}

/// Serves the ZstdWithDict metadata with version 1 as the current and only active version on the
/// first call, and version 2 after that.
struct MockZstdVersionSwitchClient {
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl TransportClient for MockZstdVersionSwitchClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        let response = MockZstdDictMetadataHttpClient.get(request_path).await?;
        if !request_path.contains("/metadata/") {
            return Ok(response);
        }
        let version = if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            1
        } else {
            2
        };
        let mut record: MetadataResponseRecord = serde_json::from_slice(&response.body).unwrap();
        record.version_properties.as_mut().unwrap().current_version = version;
        record.versions = vec![version];
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            serde_json::to_vec(&record).unwrap(),
        ))
    }
}

/// Java evicts a retired version's compression strategy (RequestBasedMetadata.java line 634) and
/// frees compressors in close() (line 924). Here a retired version's compressor is freed with its
/// dictionary, and close() frees the rest.
#[tokio::test]
async fn retired_versions_lose_their_compression_entries_and_compressors() {
    let client: Arc<dyn TransportClient> = Arc::new(MockZstdVersionSwitchClient {
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test_no_warmup(),
        client.clone(),
    );
    metadata.set_metadata_transport_client(Arc::clone(&client));
    metadata.set_replica_transport(client);
    metadata.discover_d2_service().await.unwrap();

    metadata.update_cache(false).await.unwrap();
    metadata
        .get_compressor(CompressionStrategy::ZstdWithDict, 1)
        .unwrap();
    assert!(metadata.get_version_specific_compressor(1).is_some());

    metadata.update_cache(false).await.unwrap();
    assert_eq!(metadata.current_version.load(Ordering::Acquire), 2);
    assert!(!metadata.version_compression_strategy_map.contains_key(&1));
    assert!(metadata.get_version_specific_compressor(1).is_none());

    metadata
        .get_compressor(CompressionStrategy::ZstdWithDict, 2)
        .unwrap();
    metadata.close().await;
    assert!(metadata.get_version_specific_compressor(2).is_none());
}

#[tokio::test]
async fn test_update_cache_fetches_dictionary_for_zstd_with_dict() {
    let config = ClientConfig::for_test_no_warmup();

    let client: Arc<dyn TransportClient> = Arc::new(MockZstdDictMetadataHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client.clone());
    metadata.set_metadata_transport_client(Arc::clone(&client));
    metadata.set_replica_transport(client);

    // Discover D2 service first
    metadata.discover_d2_service().await.unwrap();

    // Dictionary should not exist yet
    assert!(!metadata.version_zstd_dictionary_map.contains_key(&1));

    // update_cache should trigger dictionary fetch for ZstdWithDict
    metadata.update_cache(false).await.unwrap();

    // Dictionary should now be stored
    let stored = metadata.version_zstd_dictionary_map.get(&1);
    assert!(stored.is_some());
    assert_eq!(*stored.unwrap(), b"zstd-dictionary-bytes");
}

#[tokio::test]
async fn test_update_cache_skips_dictionary_if_already_cached() {
    let config = ClientConfig::for_test_no_warmup();

    let client: Arc<dyn TransportClient> = Arc::new(MockZstdDictMetadataHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client.clone());
    metadata.set_metadata_transport_client(Arc::clone(&client));
    metadata.set_replica_transport(client);

    metadata.discover_d2_service().await.unwrap();

    // Pre-populate the dictionary cache
    metadata
        .version_zstd_dictionary_map
        .insert(1, b"existing-dict".to_vec());

    // update_cache should skip dictionary fetch since version 1 is already cached
    metadata.update_cache(false).await.unwrap();

    // Should still have the original dictionary, not the mock one
    let stored = metadata.version_zstd_dictionary_map.get(&1);
    assert_eq!(*stored.unwrap(), b"existing-dict");
}

#[test]
fn test_get_instance_health_monitor() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    // Get the instance health monitor
    let monitor = metadata.get_instance_health_monitor();

    // Verify it's the expected type (Arc<InstanceHealthMonitor>)
    assert!(Arc::strong_count(&monitor) >= 1);
}

// -----------------------------------------------------------------------
// route_batch_request tests
// -----------------------------------------------------------------------

/// Helper: build a `RequestBasedMetadata` with ready routing tables and
/// a "string" key schema for batch-get testing with `String` keys.
async fn make_batch_routable_metadata(partition_count: i32) -> RequestBasedMetadata {
    make_batch_routable_metadata_with_config(partition_count, ClientConfig::for_test()).await
}

async fn make_batch_routable_metadata_with_config(
    partition_count: i32,
    config: ClientConfig,
) -> RequestBasedMetadata {
    use crate::partitioner::DefaultVenicePartitioner;

    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    metadata.set_ready_with_version(1);
    metadata.insert_version_partitioner(
        1,
        partition_count,
        Arc::new(DefaultVenicePartitioner::new()),
    );

    // Set "string" key schema so route_batch_request can serialize String keys.
    metadata.set_key_schema_for_test("\"string\"");

    let mut helix_info = std::collections::HashMap::new();
    for p in 0..partition_count {
        let replica = format!("http://host-p{p}:8080");
        metadata.insert_replicas_for_test(1, p, vec![replica.clone()]);
        helix_info.insert(replica, 0);
    }
    metadata.update_helix_group_info_for_test(helix_info);

    metadata
}

#[tokio::test]
async fn test_route_batch_request_groups_keys_by_route() {
    let metadata = make_batch_routable_metadata(1).await;

    // All keys land on partition 0 (single partition) → same route
    let mut ctx = MultiKeyRequestContext::<VeniceKey<String>>::new(3, false);
    ctx.set_keys(
        [
            VeniceKey::from_string("k1".into()),
            VeniceKey::from_string("k2".into()),
            VeniceKey::from_string("k3".into()),
        ]
        .into_iter()
        .collect(),
    );

    metadata
        .route_batch_request(
            &mut ctx,
            &crate::client::KeySerializer::Schema(std::sync::Arc::new(
                Schema::parse_str("\"string\"").unwrap(),
            )),
        )
        .await
        .unwrap();

    assert_eq!(ctx.get_fanout_size(), 1, "single partition → one route");
    let routes: Vec<&String> = ctx.get_routes().collect();
    assert_eq!(routes.len(), 1);
    assert_eq!(ctx.keys_for_route(routes[0]).len(), 3);

    // get_keys() must still return the original keys after routing
    let keys = ctx.get_keys();
    assert_eq!(keys.len(), 3);
    assert!(keys.contains(&VeniceKey::from_string("k1".to_string())));
    assert!(keys.contains(&VeniceKey::from_string("k2".to_string())));
    assert!(keys.contains(&VeniceKey::from_string("k3".to_string())));
}

#[tokio::test]
async fn test_route_batch_request_sets_version_and_ids() {
    // Helix-assisted routing assigns a group; LeastLoaded, the default, leaves it at -1, as Java's
    // does.
    let config = ClientConfig::test_builder()
        .client_routing_strategy_type(crate::meta::ClientRoutingStrategyType::HelixAssisted)
        .build()
        .expect("Failed to build config");
    let metadata = make_batch_routable_metadata_with_config(1, config).await;

    let mut ctx = MultiKeyRequestContext::<VeniceKey<String>>::new(1, false);
    ctx.set_keys([VeniceKey::from_string("key".into())].into_iter().collect());

    metadata
        .route_batch_request(
            &mut ctx,
            &crate::client::KeySerializer::Schema(std::sync::Arc::new(
                Schema::parse_str("\"string\"").unwrap(),
            )),
        )
        .await
        .unwrap();

    assert_eq!(ctx.base().get_current_version(), 1);
    assert!(ctx.base().get_request_id() >= 0);
    assert!(ctx.base().get_helix_group_id() >= 0);
}

/// With Helix-assisted routing a request is served from the group it was assigned, which is also the
/// group its latency is recorded under and the group a retry avoids. Java passes that group to the
/// strategy as is (`AbstractStoreMetadata.getReplica`).
#[tokio::test]
async fn reads_are_served_from_the_helix_group_they_were_assigned() {
    use crate::partitioner::DefaultVenicePartitioner;

    for least_loaded in [false, true] {
        let config = ClientConfig::test_builder()
            .client_routing_strategy_type(crate::meta::ClientRoutingStrategyType::HelixAssisted)
            .least_loaded_routing_strategy_for_helix_group_routing(least_loaded)
            .build()
            .expect("Failed to build config");
        let metadata =
            RequestBasedMetadata::set_cluster_discovery_client(config, Arc::new(MockHttpClient));
        metadata.set_ready_with_version(1);
        metadata.insert_version_partitioner(1, 4, Arc::new(DefaultVenicePartitioner::new()));
        metadata.set_key_schema_for_test("\"string\"");
        let mut group_of = std::collections::HashMap::new();
        for partition in 0..4 {
            let replicas: Vec<String> = (0..3)
                .map(|group| format!("http://g{group}-p{partition}:8080"))
                .collect();
            for (group, replica) in replicas.iter().enumerate() {
                group_of.insert(replica.clone(), group as i32);
            }
            metadata.insert_replicas_for_test(1, partition, replicas);
        }
        metadata.update_helix_group_info_for_test(group_of.clone());
        let serializer = crate::client::KeySerializer::Schema(Arc::new(
            Schema::parse_str("\"string\"").unwrap(),
        ));

        for attempt in 0..6 {
            let mut single: GetRequestContext<VeniceKey<String>> = GetRequestContext::new();
            single.set_serialized_key(format!("key-{attempt}").into_bytes());
            metadata.route_request(&mut single).await.unwrap();
            assert_eq!(
                group_of[single.get_route()],
                single.base().get_helix_group_id(),
                "single get, least_loaded={least_loaded}"
            );

            let keys: std::collections::HashSet<VeniceKey<String>> = (0..20)
                .map(|i| VeniceKey::from_string(format!("key-{attempt}-{i}")))
                .collect();
            let mut batch = MultiKeyRequestContext::<VeniceKey<String>>::new(keys.len(), false);
            batch.set_keys(keys);
            metadata
                .route_batch_request(&mut batch, &serializer)
                .await
                .unwrap();
            let group = batch.base().get_helix_group_id();
            for route in batch.get_routes() {
                assert_eq!(
                    group_of[route], group,
                    "batch get, least_loaded={least_loaded}"
                );
            }
        }
    }
}

#[tokio::test]
async fn test_route_batch_request_multiple_partitions() {
    // With 4 partitions, different keys should fan out to different routes
    let metadata = make_batch_routable_metadata(4).await;

    // Generate enough keys that at least two will hash to different partitions
    let keys: std::collections::HashSet<VeniceKey<String>> = (0..20)
        .map(|i| VeniceKey::from_string(format!("key_{i}")))
        .collect();

    let mut ctx = MultiKeyRequestContext::<VeniceKey<String>>::new(keys.len(), false);
    ctx.set_keys(keys);

    metadata
        .route_batch_request(
            &mut ctx,
            &crate::client::KeySerializer::Schema(std::sync::Arc::new(
                Schema::parse_str("\"string\"").unwrap(),
            )),
        )
        .await
        .unwrap();

    // With 20 keys and 4 partitions, we expect at least 2 distinct routes
    assert!(
        ctx.get_fanout_size() >= 2,
        "20 keys across 4 partitions should fan out to at least 2 routes, got {}",
        ctx.get_fanout_size()
    );
    // No partitions should be unavailable
    assert!(!ctx.base().has_non_available_partition());
}

#[tokio::test]
async fn test_route_batch_request_partition_with_no_replica() {
    use crate::partitioner::DefaultVenicePartitioner;

    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    metadata.set_ready_with_version(1);
    // 1 partition, but NO replicas inserted → routing should mark it unavailable
    metadata.insert_version_partitioner(1, 1, Arc::new(DefaultVenicePartitioner::new()));
    metadata.update_helix_group_info_for_test(std::collections::HashMap::new());
    // Set "string" key schema via the ArcSwap test helper.
    metadata.set_key_schema_for_test("\"string\"");

    let mut ctx = MultiKeyRequestContext::<VeniceKey<String>>::new(1, false);
    ctx.set_keys([VeniceKey::from_string("key".into())].into_iter().collect());

    metadata
        .route_batch_request(
            &mut ctx,
            &crate::client::KeySerializer::Schema(std::sync::Arc::new(
                Schema::parse_str("\"string\"").unwrap(),
            )),
        )
        .await
        .unwrap();

    // Key's partition has no replicas → should be flagged
    assert!(ctx.base().has_non_available_partition());
    assert_eq!(ctx.get_fanout_size(), 0);
}

#[tokio::test]
async fn test_route_batch_request_empty_keys() {
    let metadata = make_batch_routable_metadata(1).await;

    let mut ctx = MultiKeyRequestContext::<VeniceKey<String>>::new(0, false);

    metadata
        .route_batch_request(
            &mut ctx,
            &crate::client::KeySerializer::Schema(std::sync::Arc::new(
                Schema::parse_str("\"string\"").unwrap(),
            )),
        )
        .await
        .unwrap();

    assert_eq!(ctx.get_fanout_size(), 0);
    assert!(!ctx.base().has_non_available_partition());
}

#[tokio::test]
async fn test_route_batch_request_retry_inherits_version() {
    let metadata = make_batch_routable_metadata(1).await;

    let mut ctx = MultiKeyRequestContext::<VeniceKey<String>>::new(1, false);
    ctx.base_mut().set_current_version(1);
    ctx.set_keys([VeniceKey::from_string("key".into())].into_iter().collect());

    metadata
        .route_batch_request(
            &mut ctx,
            &crate::client::KeySerializer::Schema(std::sync::Arc::new(
                Schema::parse_str("\"string\"").unwrap(),
            )),
        )
        .await
        .unwrap();

    // Version should not change for retry
    assert_eq!(ctx.base().get_current_version(), 1);
}

#[tokio::test]
async fn test_route_batch_request_partition_route_reuse() {
    // Two keys on the same partition should use the same route
    let metadata = make_batch_routable_metadata(1).await;

    let mut ctx = MultiKeyRequestContext::<VeniceKey<String>>::new(2, false);
    ctx.set_keys(
        [
            VeniceKey::from_string("a".into()),
            VeniceKey::from_string("b".into()),
        ]
        .into_iter()
        .collect(),
    );

    metadata
        .route_batch_request(
            &mut ctx,
            &crate::client::KeySerializer::Schema(std::sync::Arc::new(
                Schema::parse_str("\"string\"").unwrap(),
            )),
        )
        .await
        .unwrap();

    // Single partition → single route, both keys grouped under it
    let routes: Vec<&String> = ctx.get_routes().collect();
    assert_eq!(routes.len(), 1);
    assert_eq!(ctx.keys_for_route(routes[0]).len(), 2);
}

/// Mock transport that simulates a transient dictionary 404: metadata always
/// succeeds (with ZstdWithDict compression), but the `/dictionary/` fetch
/// fails the first N times before succeeding. This reproduces the real-world
/// scenario where a store's dictionary is temporarily unavailable.
struct MockDictFailThenSucceedClient {
    dict_call_count: std::sync::atomic::AtomicU32,
    dict_failures_before_success: u32,
}

impl MockDictFailThenSucceedClient {
    fn new(dict_failures_before_success: u32) -> Self {
        Self {
            dict_call_count: std::sync::atomic::AtomicU32::new(0),
            dict_failures_before_success,
        }
    }
}

#[async_trait]
impl TransportClient for MockDictFailThenSucceedClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("discover_cluster") {
            let response = D2ServiceDiscoveryResponse {
                cluster: Some("test-cluster".to_string()),
                name: Some("test_store".to_string()),
                error: None,
                error_type: None,
                d2_service: Some(DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME.to_string()),
                server_d2_service: Some("venice-server".to_string()),
                zk_address: Some("zk1:2181".to_string()),
                kafka_bootstrap_servers: Some("kafka1:9092".to_string()),
            };
            let body = serde_json::to_vec(&response).unwrap();
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                body,
            ))
        } else if request_path.contains("/dictionary/") {
            let call = self
                .dict_call_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if call < self.dict_failures_before_success {
                // Simulate transient dictionary 404
                Err(VeniceError::TransportError(anyhow::anyhow!(
                    "GET {} on service venice-server returned non-success status 404 Not Found",
                    request_path
                )))
            } else {
                // Return a valid (dummy) zstd dictionary
                Ok(TransportClientResponse::new(
                    INVALID_VALUE_SCHEMA_ID,
                    CompressionStrategy::NoOp,
                    vec![0u8; 16],
                ))
            }
        } else if request_path.contains("/metadata/") {
            // Always return valid metadata requiring ZstdWithDict compression,
            // so that update_cache triggers a /dictionary/ fetch.
            let mut key_schema_map = HashMap::new();
            key_schema_map.insert("1".to_string(), "\"string\"".to_string());
            let mut value_schemas_map = HashMap::new();
            value_schemas_map.insert("1".to_string(), "\"int\"".to_string());
            let mut routing_info = HashMap::new();
            routing_info.insert("0".to_string(), vec!["http://host1:8080".to_string()]);

            let response = MetadataResponseRecord {
                version_properties: Some(VersionProperties {
                    current_version: 1,
                    compression_strategy: CompressionStrategy::ZstdWithDict as i32,
                    partition_count: 1,
                    partitioner_class: DEFAULT_PARTITIONER_CLASS.to_string(),
                    partitioner_params: HashMap::new(),
                    amplification_factor: 1,
                    storage_mode: 0,
                }),
                versions: vec![1],
                key_schema: Some(key_schema_map),
                value_schemas: Some(value_schemas_map),
                routing_info: Some(routing_info),
                helix_group_info: None,
                batch_get_limit: 100,
                latest_super_set_value_schema_id: 1,
                external_storage_read_mode: 0,
                multi_key_long_tail_retry_thresholds_in_ms: String::new(),
            };
            let body = serde_json::to_vec(&response).unwrap();
            Ok(TransportClientResponse::new(
                INVALID_VALUE_SCHEMA_ID,
                CompressionStrategy::NoOp,
                body,
            ))
        } else {
            Err(VeniceError::ClientException(format!(
                "Unexpected request path in MockDictFailThenSucceedClient: {}",
                request_path
            )))
        }
    }
}

/// Serves discovery like [`MockMetadataHttpClient`] and answers every metadata request with
/// `status`, counting them.
struct MockMetadataStatusClient {
    status: u16,
    metadata_requests: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl TransportClient for MockMetadataStatusClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("/metadata/") {
            self.metadata_requests
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Err(VeniceError::HttpStatus {
                status: self.status,
                request_path: request_path.to_string(),
            });
        }
        MockMetadataHttpClient {
            return_discovery: true,
        }
        .get(request_path)
        .await
    }
}

/// Fails every metadata fetch with a transport's configuration error.
struct MockMetadataConfigErrorClient;

#[async_trait]
impl TransportClient for MockMetadataConfigErrorClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("/metadata/") {
            return Err(VeniceError::ConfigError(
                "the HTTP client has no TLS configuration".to_string(),
            ));
        }
        MockMetadataHttpClient {
            return_discovery: true,
        }
        .get(request_path)
        .await
    }
}

/// A transport's configuration error, such as https hosts for a client without TLS, can't go
/// away by retrying, so start() returns it as it returns a refused fetch.
#[tokio::test(start_paused = true)]
async fn start_returns_a_transport_configuration_error() {
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test_no_warmup(),
        Arc::new(MockMetadataConfigErrorClient),
    );
    metadata.set_metadata_transport_client(Arc::new(MockMetadataConfigErrorClient));
    let wait = Duration::from_secs(INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS * 3);
    match tokio::time::timeout(wait, metadata.start()).await {
        Ok(Err(VeniceError::ConfigError(msg))) => assert!(msg.contains("TLS"), "{msg}"),
        other => panic!("expected a ConfigError from start(), got {other:?}"),
    }
    metadata.close().await;
}

/// Servers refuse metadata for a store without storage-node read quota (HTTP 403). As in Java,
/// `start()` then returns a configuration error, after the one retry with rediscovery, and
/// leaves no refresh loop behind. Any other failure is retried until the metadata arrives.
#[tokio::test(start_paused = true)]
async fn test_start_fails_when_servers_refuse_metadata() {
    let wait = Duration::from_secs(INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS * 3);
    for status in [403u16, 500] {
        let client = Arc::new(MockMetadataStatusClient {
            status,
            metadata_requests: std::sync::atomic::AtomicUsize::new(0),
        });
        let metadata = RequestBasedMetadata::set_cluster_discovery_client(
            ClientConfig::for_test_no_warmup(),
            Arc::clone(&client) as Arc<dyn TransportClient>,
        );
        metadata.set_metadata_transport_client(Arc::clone(&client) as Arc<dyn TransportClient>);
        let requests = || {
            client
                .metadata_requests
                .load(std::sync::atomic::Ordering::SeqCst)
        };

        let result = tokio::time::timeout(wait, metadata.start()).await;
        if status == 403 {
            assert!(
                matches!(result, Ok(Err(VeniceError::ConfigError(ref m))) if m.contains("read quota")),
                "{result:?}"
            );
            tokio::time::sleep(wait).await;
            assert_eq!(requests(), 2, "no refresh loop may run after start() fails");
        } else {
            assert!(
                result.is_err(),
                "status {status}: start() must keep waiting, got {result:?}"
            );
            assert!(requests() > 2, "the refresh loop must keep retrying");
        }
        assert!(!metadata.is_ready());
        metadata.close().await;
    }
}

/// Regression test: `start()` must not deadlock when the initial
/// `refresh_internal()` fails due to a dictionary 404. The background
/// refresh loop should retry and eventually unblock `start()` once
/// the dictionary becomes available.
#[tokio::test(start_paused = true)]
async fn test_start_does_not_deadlock_when_initial_refresh_fails() {
    let config = ClientConfig::for_test_no_warmup();

    // First dictionary fetch returns 404, second succeeds.
    let client: Arc<dyn TransportClient> = Arc::new(MockDictFailThenSucceedClient::new(1));
    let metadata = Arc::new(RequestBasedMetadata::set_cluster_discovery_client(
        config,
        client.clone(),
    ));
    metadata.set_metadata_transport_client(Arc::clone(&client));
    metadata.set_replica_transport(client);

    // With `start_paused = true`, Tokio auto-advances simulated time when
    // all tasks are blocked on timers. The flow is:
    //   1. start() calls refresh_internal() → metadata OK, dictionary 404 → fails
    //   2. start() calls start_refresh_loop() → spawns background task
    //   3. start() enters `while !is_ready() { ready_notify.notified().await }`
    //   4. Background loop sleeps INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS
    //      → auto-advanced instantly → retries → dictionary succeeds → notifies
    //   5. start() wakes up and returns Ok
    let timeout_duration = Duration::from_secs(INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS * 3);
    let result = tokio::time::timeout(timeout_duration, metadata.start()).await;

    assert!(
        result.is_ok(),
        "start() should not deadlock — it must complete after background retry succeeds"
    );
    assert!(result.unwrap().is_ok(), "start() should succeed");
    assert!(metadata.is_ready(), "metadata must be ready after start()");

    metadata.close().await;
}

/// Serves the mock store's metadata and counts the metadata requests.
struct CountingMetadataClient {
    inner: MockMetadataHttpClient,
    status: Option<u16>,
    metadata_requests: std::sync::atomic::AtomicUsize,
}

impl CountingMetadataClient {
    /// Answers every metadata request with `status` when given, and with the mock store's
    /// metadata otherwise.
    fn new(status: Option<u16>) -> Arc<Self> {
        Arc::new(Self {
            inner: MockMetadataHttpClient {
                return_discovery: true,
            },
            status,
            metadata_requests: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn metadata_requests(&self) -> usize {
        self.metadata_requests
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl TransportClient for CountingMetadataClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        if request_path.contains("/metadata/") {
            self.metadata_requests
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(status) = self.status {
                return Err(VeniceError::HttpStatus {
                    status,
                    request_path: request_path.to_string(),
                });
            }
        }
        self.inner.get(request_path).await
    }
}

fn metadata_over(client: &Arc<CountingMetadataClient>) -> Arc<RequestBasedMetadata> {
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test_no_warmup(),
        Arc::clone(client) as Arc<dyn TransportClient>,
    );
    metadata.set_metadata_transport_client(Arc::clone(client) as Arc<dyn TransportClient>);
    Arc::new(metadata)
}

/// A second `start()` reuses the refresh loop the first one started, so the metadata keeps
/// being refreshed once per interval.
#[tokio::test(start_paused = true)]
async fn a_second_start_reuses_the_refresh_loop() {
    let client = CountingMetadataClient::new(None);
    let metadata = metadata_over(&client);
    metadata.set_refresh_interval_secs(10);

    metadata.start().await.expect("first start");
    metadata.start().await.expect("second start");
    let after_start = client.metadata_requests();

    tokio::time::sleep(Duration::from_secs(35)).await;
    assert_eq!(
        client.metadata_requests() - after_start,
        3,
        "one refresh per 10 s interval over 35 s"
    );
    metadata.close().await;
}

/// `close()` while `start()` waits for metadata that does not come ends the wait with an
/// error and leaves no refresh loop behind, and a closed instance cannot be started again.
#[tokio::test(start_paused = true)]
async fn close_ends_a_waiting_start_and_stops_the_refresh_loop() {
    let client = CountingMetadataClient::new(Some(500));
    let metadata = metadata_over(&client);

    let starting = tokio::spawn({
        let metadata = Arc::clone(&metadata);
        async move { metadata.start().await }
    });
    // Let start() fail its first fetch and begin waiting on the refresh loop.
    tokio::time::sleep(Duration::from_secs(
        INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS + 1,
    ))
    .await;
    assert!(
        !starting.is_finished(),
        "start() waits while the metadata fails"
    );

    metadata.close().await;
    let started = tokio::time::timeout(Duration::from_secs(1), starting)
        .await
        .expect("close() ends the wait")
        .expect("start task");
    assert!(
        matches!(started, Err(VeniceError::ClientException(ref m)) if m.contains("closed")),
        "{started:?}"
    );

    let after_close = client.metadata_requests();
    tokio::time::sleep(Duration::from_secs(
        INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS * 4,
    ))
    .await;
    assert_eq!(
        client.metadata_requests(),
        after_close,
        "no refresh after close()"
    );

    assert!(
        matches!(metadata.start().await, Err(VeniceError::ClientException(ref m)) if m.contains("closed"))
    );
    metadata.start_refresh_loop().await;
    tokio::time::sleep(Duration::from_secs(
        INITIAL_METADATA_FETCH_REFRESH_INTERVAL_SECS * 4,
    ))
    .await;
    assert_eq!(
        client.metadata_requests(),
        after_close,
        "a closed instance starts no refresh loop"
    );
}

/// The heartbeat runs from `start()` to `close()`, also for a client created outside a Tokio
/// runtime, where creating the health monitor cannot start one.
#[test]
fn the_heartbeat_runs_from_start_to_close() {
    let client = CountingMetadataClient::new(None);
    let metadata = metadata_over(&client);
    let monitor = metadata.get_instance_health_monitor();
    assert!(
        !monitor.is_heartbeat_running(),
        "no heartbeat before start()"
    );

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("runtime");
    runtime.block_on(async {
        metadata.start().await.expect("start");
        assert!(monitor.is_heartbeat_running(), "start() starts it");
        metadata.close().await;
        assert!(!monitor.is_heartbeat_running(), "close() stops it");
        monitor.start_heartbeat();
        assert!(!monitor.is_heartbeat_running(), "and it stays stopped");
    });
}

/// Clients built from clones of one config each own a health monitor, so the refresh of one
/// store, which prunes its monitor to that store's replicas, cannot clear another store's
/// health state.
#[tokio::test(start_paused = true)]
async fn clients_built_from_one_config_do_not_share_health_state() {
    const SLOW: &str = "http://slow:1";
    let config = ClientConfig::for_test_no_warmup();
    let transport = CountingMetadataClient::new(None) as Arc<dyn TransportClient>;
    let first =
        RequestBasedMetadata::set_cluster_discovery_client(config.clone(), Arc::clone(&transport));
    let second = RequestBasedMetadata::set_cluster_discovery_client(config, transport);

    let mut request = first
        .get_instance_health_monitor()
        .track_health_based_on_request_to_instance(SLOW);
    request.timed_out().await;
    assert!(
        first
            .get_instance_health_monitor()
            .is_instance_suspicious(SLOW)
    );

    second
        .get_instance_health_monitor()
        .update_live_instance_set(std::collections::HashSet::from([
            "http://other:1".to_string()
        ]));
    assert!(
        first
            .get_instance_health_monitor()
            .is_instance_suspicious(SLOW),
        "the other store's replica set must not prune this store's monitor"
    );
}

/// Serves discovery and metadata from records a test can change between refreshes.
struct ScriptedMetadataClient {
    cluster: std::sync::Mutex<String>,
    server_d2_service: std::sync::Mutex<String>,
    metadata: std::sync::Mutex<MetadataResponseRecord>,
    /// When set, metadata requests fail with this status.
    metadata_status: std::sync::Mutex<Option<u16>>,
}

impl ScriptedMetadataClient {
    /// Version 1 over two partitions, served by `http://host0:8080` and `http://host1:8080`.
    fn new() -> Arc<Self> {
        Arc::new(Self {
            cluster: std::sync::Mutex::new("test-cluster".to_string()),
            server_d2_service: std::sync::Mutex::new("venice-server".to_string()),
            metadata_status: std::sync::Mutex::new(None),
            metadata: std::sync::Mutex::new(MetadataResponseRecord {
                version_properties: Some(VersionProperties {
                    current_version: 1,
                    compression_strategy: CompressionStrategy::NoOp as i32,
                    partition_count: 2,
                    partitioner_class: DEFAULT_PARTITIONER_CLASS.to_string(),
                    partitioner_params: HashMap::new(),
                    amplification_factor: 1,
                    storage_mode: 0,
                }),
                versions: vec![1],
                key_schema: Some(HashMap::from([("1".to_string(), "\"string\"".to_string())])),
                value_schemas: Some(HashMap::from([("1".to_string(), "\"int\"".to_string())])),
                routing_info: Some(
                    (0..2)
                        .map(|p| (p.to_string(), vec![format!("http://host{p}:8080")]))
                        .collect(),
                ),
                helix_group_info: None,
                batch_get_limit: 100,
                latest_super_set_value_schema_id: 1,
                external_storage_read_mode: 0,
                multi_key_long_tail_retry_thresholds_in_ms: String::new(),
            }),
        })
    }

    fn edit(&self, change: impl FnOnce(&mut MetadataResponseRecord)) {
        change(&mut self.metadata.lock().unwrap());
    }

    /// Discovery answers that the store lives in `cluster`, served by `service`.
    fn move_to(&self, cluster: &str, service: &str) {
        *self.cluster.lock().unwrap() = cluster.to_string();
        *self.server_d2_service.lock().unwrap() = service.to_string();
    }
}

#[async_trait]
impl TransportClient for ScriptedMetadataClient {
    async fn get(&self, request_path: &str) -> VeniceResult<TransportClientResponse> {
        let body = if request_path.contains("discover_cluster") {
            serde_json::to_vec(&D2ServiceDiscoveryResponse {
                cluster: Some(self.cluster.lock().unwrap().clone()),
                name: Some("test_store".to_string()),
                error: None,
                error_type: None,
                d2_service: Some(DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME.to_string()),
                server_d2_service: Some(self.server_d2_service.lock().unwrap().clone()),
                zk_address: None,
                kafka_bootstrap_servers: None,
            })
            .unwrap()
        } else if request_path.contains("/metadata/") {
            if let Some(status) = *self.metadata_status.lock().unwrap() {
                return Err(VeniceError::HttpStatus {
                    status,
                    request_path: request_path.to_string(),
                });
            }
            serde_json::to_vec(&*self.metadata.lock().unwrap()).unwrap()
        } else {
            Vec::new()
        };
        Ok(TransportClientResponse::new(
            INVALID_VALUE_SCHEMA_ID,
            CompressionStrategy::NoOp,
            body,
        ))
    }
}

/// A metadata instance for `test_store` that has discovered its cluster through `client`.
async fn discovered_over(client: &Arc<ScriptedMetadataClient>) -> RequestBasedMetadata {
    let transport = Arc::clone(client) as Arc<dyn TransportClient>;
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        ClientConfig::for_test_no_warmup(),
        Arc::clone(&transport),
    );
    metadata.set_metadata_transport_client(transport);
    metadata.discover_d2_service().await.unwrap();
    metadata
}

/// Hands out the transport registered for each service name.
struct ServiceMapFactory(HashMap<&'static str, Arc<dyn TransportClient>>);

#[async_trait]
impl ServiceTransportFactory for ServiceMapFactory {
    async fn create(
        &self,
        service_name: &str,
        _http_client: Arc<dyn TransportClient>,
    ) -> VeniceResult<Arc<dyn TransportClient>> {
        self.0.get(service_name).cloned().ok_or_else(|| {
            VeniceError::ClientException(format!("no transport for service {service_name}"))
        })
    }
}

/// A store that moves is followed: once the old cluster stops serving its metadata, the
/// refresh runs discovery again and fetches from the new cluster's service, and the cluster
/// name used by request metrics and the retry policy becomes the new cluster.
#[tokio::test]
async fn metadata_follows_a_store_to_its_new_cluster() {
    let discovery = ScriptedMetadataClient::new();
    discovery.move_to("cluster-a", "venice-server-a");
    let source = ScriptedMetadataClient::new();
    let destination = ScriptedMetadataClient::new();
    destination.edit(|m| m.batch_get_limit = 200);
    let factory = ServiceMapFactory(HashMap::from([
        (
            DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME,
            Arc::clone(&discovery) as Arc<dyn TransportClient>,
        ),
        (
            "venice-server-a",
            Arc::clone(&source) as Arc<dyn TransportClient>,
        ),
        (
            "venice-server-b",
            Arc::clone(&destination) as Arc<dyn TransportClient>,
        ),
    ]));
    let config = ClientConfig::test_builder()
        .is_metadata_conn_warmup_enabled(false)
        .service_transport_factory(Arc::new(factory))
        .build()
        .unwrap();
    let metadata = RequestBasedMetadata::from_config(config).await.unwrap();
    // The metrics' cluster dimension reads the same cluster, Java's placeholder until discovery.
    let cluster_dimension = metadata.cluster_name_dimension();
    assert_eq!(cluster_dimension.value(), "unknown_cluster");
    metadata.discover_d2_service().await.unwrap();
    metadata.update_cache(false).await.unwrap();
    assert_eq!(metadata.get_batch_get_limit(), 100);
    assert_eq!(metadata.get_cluster_name(), "cluster-a");
    assert_eq!(cluster_dimension.value(), "cluster-a");

    discovery.move_to("cluster-b", "venice-server-b");
    *source.metadata_status.lock().unwrap() = Some(404);
    metadata
        .update_cache(false)
        .await
        .expect("the refresh follows the store");
    assert_eq!(
        metadata.get_batch_get_limit(),
        200,
        "served by the new cluster"
    );
    assert_eq!(metadata.get_cluster_name(), "cluster-b");
    assert_eq!(cluster_dimension.value(), "cluster-b");
    assert_eq!(
        metadata.get_cluster_metrics().cluster_for_test(),
        "cluster-b",
        "the staleness gauge reports the new cluster"
    );
}

/// A refresh fetches a ZstdWithDict dictionary from a replica of the version that the
/// response names, not from the metadata service, which may not host the version.
#[tokio::test]
async fn a_refresh_fetches_the_dictionary_from_a_replica_of_the_version() {
    let client = ScriptedMetadataClient::new();
    client.edit(|m| {
        m.version_properties.as_mut().unwrap().compression_strategy =
            CompressionStrategy::ZstdWithDict as i32;
    });
    let metadata = discovered_over(&client).await;
    let replica_client = ReplicaDictionaryClient::new(Vec::new(), Vec::new());
    metadata.set_replica_transport(Arc::clone(&replica_client) as Arc<dyn TransportClient>);

    metadata.update_cache(false).await.expect("refresh");
    let requested = replica_client.requested();
    assert!(
        matches!(
            requested.as_slice(),
            [url] if url == "http://host0:8080/dictionary/test_store/1"
                || url == "http://host1:8080/dictionary/test_store/1"
        ),
        "{requested:?}"
    );
    assert_eq!(
        *metadata.version_zstd_dictionary_map.get(&1).unwrap(),
        b"dictionary"
    );
}

/// **Java equivalent**: the version-switch and store-config listener tests in
/// `RequestBasedMetadataTest`
#[tokio::test]
async fn listeners_are_told_about_version_switches_and_store_config_changes() {
    let client = ScriptedMetadataClient::new();
    let metadata = Arc::new(discovered_over(&client).await);

    // Each switch with the version the metadata returned while the listener ran.
    let switches = Arc::new(std::sync::Mutex::new(Vec::new()));
    let snapshots = Arc::new(std::sync::Mutex::new(Vec::new()));
    fn failing_listener(_: i32, _: i32) {
        panic!("a failing listener");
    }
    fn failing_config_listener(_: Option<&StoreConfigSnapshot>, _: &StoreConfigSnapshot) {
        panic!("a failing listener");
    }
    metadata.register_version_switch_listener(Arc::new(failing_listener));
    metadata.register_store_config_change_listener(Arc::new(failing_config_listener));
    let recorder: Arc<dyn StoreVersionSwitchListener> = {
        let switches = Arc::clone(&switches);
        let metadata = Arc::downgrade(&metadata);
        Arc::new(move |previous: i32, new: i32| {
            let served = metadata.upgrade().unwrap().get_current_store_version();
            switches.lock().unwrap().push((previous, new, served.ok()));
        })
    };
    metadata.register_version_switch_listener(Arc::clone(&recorder));
    metadata.register_version_switch_listener(recorder);
    {
        let snapshots = Arc::clone(&snapshots);
        metadata.register_store_config_change_listener(Arc::new(
            move |previous: Option<&StoreConfigSnapshot>, current: &StoreConfigSnapshot| {
                snapshots
                    .lock()
                    .unwrap()
                    .push((previous.copied(), *current));
            },
        ));
    }
    let snapshot = |read_mode, storage_mode| StoreConfigSnapshot {
        batch_get_limit: 100,
        external_storage_read_mode: read_mode,
        current_version_storage_mode: storage_mode,
    };
    let initial = snapshot(ExternalStorageReadMode::VeniceOnly, StorageMode::Internal);

    metadata.refresh_internal().await.expect("first refresh");
    assert_eq!(*switches.lock().unwrap(), vec![(-1, 1, Some(1))]);
    assert_eq!(*snapshots.lock().unwrap(), vec![(None, initial)]);

    metadata
        .refresh_internal()
        .await
        .expect("unchanged refresh");
    assert_eq!(
        switches.lock().unwrap().len(),
        1,
        "no switch without a change"
    );
    assert_eq!(snapshots.lock().unwrap().len(), 1, "no change, no call");

    client.edit(|m| m.external_storage_read_mode = ExternalStorageReadMode::ExternalOnly as i32);
    metadata
        .refresh_internal()
        .await
        .expect("read mode refresh");
    let external = snapshot(ExternalStorageReadMode::ExternalOnly, StorageMode::Internal);
    assert_eq!(snapshots.lock().unwrap()[1], (Some(initial), external));

    // Version 2 writes to external storage too, but its partition 1 has no replica yet, so the
    // client keeps serving version 1 and the snapshot keeps version 1's storage mode.
    client.edit(|m| {
        let version = m.version_properties.as_mut().unwrap();
        version.current_version = 2;
        version.storage_mode = StorageMode::DualWrite as i32;
        m.versions = vec![1, 2];
        m.routing_info.as_mut().unwrap().remove("1");
    });
    metadata
        .refresh_internal()
        .await
        .expect("deferred switch refresh");
    assert_eq!(switches.lock().unwrap().len(), 1, "the switch waits");
    assert_eq!(
        snapshots.lock().unwrap().len(),
        2,
        "version 1 is still served"
    );

    client.edit(|m| {
        m.routing_info
            .as_mut()
            .unwrap()
            .insert("1".to_string(), vec!["http://host1:8080".to_string()]);
    });
    metadata.refresh_internal().await.expect("switch refresh");
    assert_eq!(switches.lock().unwrap()[1], (1, 2, Some(2)));
    let dual_write = snapshot(
        ExternalStorageReadMode::ExternalOnly,
        StorageMode::DualWrite,
    );
    assert_eq!(snapshots.lock().unwrap()[2], (Some(external), dual_write));

    // Values this client does not know read as the modes that keep reads on Venice.
    client.edit(|m| {
        m.external_storage_read_mode = 9;
        m.version_properties.as_mut().unwrap().current_version = 3;
        m.version_properties.as_mut().unwrap().storage_mode = 42;
        m.versions = vec![2, 3];
    });
    metadata
        .refresh_internal()
        .await
        .expect("unknown values refresh");
    assert_eq!(switches.lock().unwrap()[2], (2, 3, Some(3)));
    assert_eq!(snapshots.lock().unwrap()[3], (Some(dual_write), initial));
}

/// The replicas of a dictionary fetch are each replica once, in a random order so that a
/// fleet of clients spreads its fetches.
#[test]
fn dictionary_replicas_are_distinct_and_shuffled() {
    let routing = HashMap::from([
        ("0".to_string(), replicas(&["http://a:1", "http://b:1"])),
        ("1".to_string(), replicas(&["http://b:1", "http://c:1"])),
    ]);
    let mut orders = std::collections::HashSet::new();
    for _ in 0..64 {
        let collected = RequestBasedMetadata::collect_replicas(Some(&routing));
        let mut sorted = collected.clone();
        sorted.sort();
        assert_eq!(
            sorted,
            replicas(&["http://a:1", "http://b:1", "http://c:1"])
        );
        orders.insert(collected);
    }
    assert!(orders.len() > 1, "always the same order");
}

/// A partition left with no ready-to-serve replica loses its route on the next refresh,
/// whether the server leaves it out or lists no replicas, instead of keeping the replicas it
/// had for as long as the version stays active.
#[tokio::test]
async fn a_partition_with_no_ready_replica_loses_its_route() {
    let client = ScriptedMetadataClient::new();
    let metadata = discovered_over(&client).await;
    metadata.update_cache(false).await.expect("first refresh");
    assert_eq!(metadata.get_replicas(1, 0), vec!["http://host0:8080"]);
    assert_eq!(metadata.get_replicas(1, 1), vec!["http://host1:8080"]);

    client.edit(|m| {
        let routes = m.routing_info.as_mut().unwrap();
        routes.remove("0");
        routes.insert("1".to_string(), Vec::new());
    });
    metadata.update_cache(false).await.expect("second refresh");
    assert!(metadata.get_replicas(1, 0).is_empty(), "left out");
    assert!(
        metadata.get_replicas(1, 1).is_empty(),
        "listed with no replicas"
    );
}

/// Each refresh builds the schema snapshot from the response alone, so a value schema the
/// servers stop advertising is gone afterwards.
#[tokio::test]
async fn a_value_schema_the_servers_stop_advertising_leaves_the_snapshot() {
    let client = ScriptedMetadataClient::new();
    client.edit(|m| {
        m.value_schemas
            .as_mut()
            .unwrap()
            .insert("2".to_string(), "\"long\"".to_string());
    });
    let metadata = discovered_over(&client).await;
    metadata.update_cache(false).await.expect("first refresh");
    assert!(metadata.get_value_schema(2).is_some());

    client.edit(|m| {
        m.value_schemas.as_mut().unwrap().remove("2");
    });
    metadata.update_cache(false).await.expect("second refresh");
    assert!(metadata.get_value_schema(2).is_none());
    assert!(metadata.get_value_schema(1).is_some());
}

/// An advertised schema that does not parse fails the refresh and keeps the previous snapshot,
/// rather than publishing one without the new schema.
#[tokio::test]
async fn an_advertised_schema_that_does_not_parse_fails_the_refresh() {
    let client = ScriptedMetadataClient::new();
    let metadata = discovered_over(&client).await;
    metadata.update_cache(false).await.expect("first refresh");
    let before = metadata.schemas.load_full();

    client.edit(|m| {
        let schemas = m.value_schemas.as_mut().unwrap();
        schemas.insert("2".to_string(), "\"long\"".to_string());
        schemas.insert("3".to_string(), "{\"type\": \"no-such-type\"}".to_string());
    });
    let err = metadata
        .update_cache(false)
        .await
        .expect_err("refresh fails");
    assert!(
        matches!(err, VeniceError::SchemaError(ref m) if m.contains("value schema 3")),
        "{err:?}"
    );
    assert!(
        Arc::ptr_eq(&before, &metadata.schemas.load_full()),
        "the previous snapshot stays published"
    );
}

/// `from_config` rejects intervals the builder would have rejected but that were set on the
/// config after `build()`.
#[tokio::test]
async fn from_config_rejects_intervals_below_one_second() {
    let mut config = ClientConfig::for_test_no_warmup();
    config.metadata_refresh_interval = Duration::from_millis(500);
    let err = RequestBasedMetadata::from_config(config).await.err();
    assert!(
        matches!(err, Some(VeniceError::ConfigError(ref m)) if m.contains("metadata_refresh_interval")),
        "{err:?}"
    );

    let mut config = ClientConfig::for_test_no_warmup();
    config
        .instance_health_monitor_config
        .heartbeat_interval_secs = 0;
    let err = RequestBasedMetadata::from_config(config).await.err();
    assert!(
        matches!(err, Some(VeniceError::ConfigError(ref m)) if m.contains("heartbeat_interval_secs")),
        "{err:?}"
    );
}

/// `set_cluster_discovery_client` takes the config unvalidated, so the refresh loop waits at
/// least a second between refreshes instead of refreshing continuously on a sub-second interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sub_second_refresh_interval_refreshes_at_most_once_per_second() {
    let client = CountingMetadataClient::new(None);
    let mut config = ClientConfig::for_test_no_warmup();
    config.metadata_refresh_interval = Duration::from_millis(500);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(
        config,
        Arc::clone(&client) as Arc<dyn TransportClient>,
    );
    metadata.set_metadata_transport_client(Arc::clone(&client) as Arc<dyn TransportClient>);

    metadata.start().await.expect("start");
    let after_start = client.metadata_requests();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let refreshes = client.metadata_requests() - after_start;
    metadata.close().await;
    assert!(refreshes <= 1, "{refreshes} refreshes in 300 ms");
}

#[tokio::test]
async fn test_warmup_succeeds_with_default_http_client() {
    let config = ClientConfig::for_test();
    let metadata =
        RequestBasedMetadata::set_cluster_discovery_client(config, Arc::new(MockHttpClient));

    // warmup_connection_to_instances should succeed using the http_client
    // built during config construction, even though there are no replicas
    // to warm up.
    let result = metadata.warmup_connection_to_instances(1, 1).await;
    assert!(result.is_ok());
}

// -----------------------------------------------------------------------
// route_batch_request transcode timing tests
// -----------------------------------------------------------------------

/// Primitive-key store: no key transcoder → transcode_time_ns stays 0.
#[tokio::test]
async fn test_route_batch_request_transcode_time_zero_for_primitive_key_store() {
    let metadata = make_batch_routable_metadata(1).await;

    let mut ctx = MultiKeyRequestContext::<VeniceKey<String>>::new(3, false);
    ctx.set_keys(
        ["a", "b", "c"]
            .into_iter()
            .map(|s| VeniceKey::from_string(s.to_string()))
            .collect(),
    );

    metadata
        .route_batch_request(
            &mut ctx,
            &crate::client::KeySerializer::Schema(std::sync::Arc::new(
                Schema::parse_str("\"string\"").unwrap(),
            )),
        )
        .await
        .unwrap();

    // No key transcoder → time_transcode is false → transcode time not accumulated
    assert_eq!(ctx.base().get_transcode_time_ns(), 0);
}

/// Transcode timing is derived from the `key_serializer` variant, not the
/// `has_key_transcoder()` flag. Passing `KeySerializer::Schema` means
/// `time_transcode = false` even if a key transcoder exists on metadata,
/// so no transcode time is accumulated.
#[tokio::test]
async fn test_route_batch_request_transcode_time_zero_when_schema_serializer_used() {
    let metadata = make_batch_routable_metadata_with_config(1, config_with_key_transcoder()).await;
    assert!(
        metadata
            .extension()
            .and_then(|extension| extension.key_transcoder())
            .is_some()
    );

    let mut ctx = MultiKeyRequestContext::<VeniceKey<String>>::new(3, false);
    ctx.set_keys(
        ["a", "b", "c"]
            .into_iter()
            .map(|s| VeniceKey::from_string(s.to_string()))
            .collect(),
    );

    metadata
        .route_batch_request(
            &mut ctx,
            &crate::client::KeySerializer::Schema(std::sync::Arc::new(
                Schema::parse_str("\"string\"").unwrap(),
            )),
        )
        .await
        .unwrap();

    // Schema serializer → time_transcode is false → no transcode time accumulated
    assert_eq!(ctx.base().get_transcode_time_ns(), 0);
}

/// `abort_refresh_loop` is what a `Drop` reaches, so it has to stop the task
/// without awaiting it.
#[tokio::test]
async fn abort_refresh_loop_stops_the_background_task() {
    let config = ClientConfig::for_test();
    let client = Arc::new(MockHttpClient);
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client);

    metadata.start_refresh_loop().await;

    let task = metadata
        .refresh_task
        .write()
        .await
        .take()
        .expect("start_refresh_loop should record a task handle");
    assert!(
        !task.is_finished(),
        "refresh loop should be running before it is aborted"
    );

    metadata.abort_refresh_loop();

    // Awaiting the handle drives the cancellation to completion. Polling
    // `is_finished` after a yield would instead depend on the runtime choosing
    // to poll the aborted task, which it does not promise to do. The deadline
    // keeps a regression reporting as a failure rather than stalling the run.
    let joined = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("abort_refresh_loop must stop the task the loop runs on");

    assert!(
        joined
            .expect_err("an aborted task should not report success")
            .is_cancelled(),
        "the task should end through cancellation"
    );
}

// ========== Extension points: ServiceTransportFactory and MetadataExtension ==========

use crate::client::KeySerializer;
use crate::meta::metadata_extension::test_support::{
    PrefixKeyTranscoder, RecordingExtensionFactory, recording_extension,
};
use crate::transport::ServiceTransportFactory;

/// A store whose metadata extension provides a key transcoder.
fn config_with_key_transcoder() -> ClientConfig {
    ClientConfig::test_builder()
        .metadata_extension_factory(Arc::new(RecordingExtensionFactory {
            with_key_transcoder: true,
        }))
        .build()
        .expect("valid config")
}

/// Hands out `transport` for every service name, recording the names and the
/// HTTP client it was given.
struct RecordingServiceFactory {
    transport: Arc<dyn TransportClient>,
    requested: std::sync::Mutex<Vec<String>>,
    http_clients: std::sync::Mutex<Vec<Arc<dyn TransportClient>>>,
}

#[async_trait]
impl ServiceTransportFactory for RecordingServiceFactory {
    async fn create(
        &self,
        service_name: &str,
        http_client: Arc<dyn TransportClient>,
    ) -> VeniceResult<Arc<dyn TransportClient>> {
        self.requested
            .lock()
            .unwrap()
            .push(service_name.to_string());
        self.http_clients.lock().unwrap().push(http_client);
        Ok(Arc::clone(&self.transport))
    }
}

#[tokio::test]
async fn test_service_transport_factory_creates_the_discovery_and_server_transports() {
    let factory = Arc::new(RecordingServiceFactory {
        transport: Arc::new(MockMetadataHttpClient {
            return_discovery: true,
        }),
        requested: Default::default(),
        http_clients: Default::default(),
    });
    let config = ClientConfig::test_builder()
        .is_metadata_conn_warmup_enabled(false)
        .cluster_discovery_d2_service("my-discovery")
        .service_transport_factory(factory.clone())
        .build()
        .unwrap();
    let own_http_client = Arc::clone(&config.http_client);

    let metadata = RequestBasedMetadata::from_config(config).await.unwrap();
    assert_eq!(*factory.requested.lock().unwrap(), vec!["my-discovery"]);

    // Discovery names the server service; its transport comes from the factory too.
    metadata.discover_d2_service().await.unwrap();
    assert_eq!(
        *factory.requested.lock().unwrap(),
        vec!["my-discovery", "venice-server"]
    );
    // Both times the factory received the client's own HTTP transport.
    for http_client in factory.http_clients.lock().unwrap().iter() {
        assert!(std::ptr::addr_eq(
            Arc::as_ptr(http_client),
            Arc::as_ptr(&own_http_client)
        ));
    }

    // The metadata fetch goes through the server transport.
    metadata.update_cache(false).await.unwrap();
    assert_eq!(metadata.get_batch_get_limit(), 100);
}

#[tokio::test]
async fn test_metadata_extension_is_notified_after_each_refresh() {
    let config = ClientConfig::test_builder()
        .is_metadata_conn_warmup_enabled(false)
        .metadata_extension_factory(Arc::new(RecordingExtensionFactory::default()))
        .build()
        .unwrap();
    let client: Arc<dyn TransportClient> = Arc::new(MockMetadataHttpClient {
        return_discovery: true,
    });
    let metadata = RequestBasedMetadata::set_cluster_discovery_client(config, client.clone());
    metadata.set_metadata_transport_client(client);
    metadata.discover_d2_service().await.unwrap();

    let extension = recording_extension(&metadata);
    assert_eq!(extension.store_name, "test_store");
    assert!(extension.refreshed.lock().unwrap().is_empty());

    metadata.update_cache(false).await.unwrap();
    metadata.update_cache(false).await.unwrap();

    let max_value_schema_id = metadata.schemas.load().get_max_value_schema_id();
    assert_eq!(max_value_schema_id, 1);
    assert_eq!(
        *extension.refreshed.lock().unwrap(),
        vec![max_value_schema_id, max_value_schema_id]
    );
}

#[tokio::test]
async fn test_key_serializer_uses_the_extensions_key_transcoder() {
    let metadata = make_batch_routable_metadata_with_config(1, config_with_key_transcoder()).await;
    match metadata.build_key_serializer().await.unwrap() {
        KeySerializer::Transcoder(transcoder) => assert_eq!(
            transcoder.transcode_key(b"k").unwrap(),
            vec![PrefixKeyTranscoder::PREFIX, b'k']
        ),
        KeySerializer::Schema(_) => panic!("expected the extension's key transcoder"),
    }

    // Without one the key schema is used.
    let metadata = make_batch_routable_metadata(1).await;
    assert!(matches!(
        metadata.build_key_serializer().await.unwrap(),
        KeySerializer::Schema(_)
    ));
}

use crate::meta::metadata_extension::test_support::TranscodedKey;

/// Routing a batch with the extension's key transcoder transcodes every key
/// and records the transcoding time.
#[tokio::test]
async fn test_route_batch_request_with_key_transcoder_records_transcode_time() {
    let metadata = make_batch_routable_metadata_with_config(1, config_with_key_transcoder()).await;
    let serializer = metadata.build_key_serializer().await.unwrap();

    let mut ctx = MultiKeyRequestContext::<TranscodedKey>::new(2, false);
    ctx.set_keys(
        [TranscodedKey(b"a".to_vec()), TranscodedKey(b"b".to_vec())]
            .into_iter()
            .collect(),
    );
    metadata
        .route_batch_request(&mut ctx, &serializer)
        .await
        .unwrap();

    assert!(ctx.base().get_transcode_time_ns() > 0);
}

/// Java falls back to its 20-second default for a warmup timeout that is not positive; a zero one
/// would end every warmup on its first poll.
#[test]
fn a_zero_warmup_timeout_means_the_default() {
    assert_eq!(
        effective_warmup_timeout(Duration::ZERO),
        crate::config::client_config::DEFAULT_CONN_WARMUP_TIMEOUT
    );
    assert_eq!(
        effective_warmup_timeout(Duration::from_secs(3)),
        Duration::from_secs(3)
    );
}
