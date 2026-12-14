package com.linkedin.venice.controller;

import static com.linkedin.venice.CommonConfigKeys.SSL_FACTORY_CLASS_NAME;
import static com.linkedin.venice.ConfigConstants.CONTROLLER_DEFAULT_HELIX_RESOURCE_CAPACITY_KEY;
import static com.linkedin.venice.ConfigConstants.DEFAULT_MAX_RECORD_SIZE_BYTES_BACKFILL;
import static com.linkedin.venice.ConfigConstants.DEFAULT_PUSH_STATUS_STORE_HEARTBEAT_EXPIRATION_TIME_IN_SECONDS;
import static com.linkedin.venice.ConfigConstants.DEFAULT_VERSION_SWAP_BROADCAST_TIMEOUT_IN_SECONDS;
import static com.linkedin.venice.ConfigKeys.ACTIVE_ACTIVE_REAL_TIME_SOURCE_FABRIC_LIST;
import static com.linkedin.venice.ConfigKeys.ADMIN_CHECK_READ_METHOD_FOR_KAFKA;
import static com.linkedin.venice.ConfigKeys.ADMIN_CONSUMPTION_CYCLE_TIMEOUT_MS;
import static com.linkedin.venice.ConfigKeys.ADMIN_CONSUMPTION_MAX_WORKER_THREAD_POOL_SIZE;
import static com.linkedin.venice.ConfigKeys.ADMIN_HELIX_MESSAGING_CHANNEL_ENABLED;
import static com.linkedin.venice.ConfigKeys.ADMIN_HOSTNAME;
import static com.linkedin.venice.ConfigKeys.ADMIN_PORT;
import static com.linkedin.venice.ConfigKeys.ADMIN_SECURE_PORT;
import static com.linkedin.venice.ConfigKeys.ADMIN_TOPIC_REPLICATION_FACTOR;
import static com.linkedin.venice.ConfigKeys.ADMIN_TOPIC_SOURCE_REGION;
import static com.linkedin.venice.ConfigKeys.AGGREGATE_REAL_TIME_SOURCE_REGION;
import static com.linkedin.venice.ConfigKeys.ALLOW_CLUSTER_WIPE;
import static com.linkedin.venice.ConfigKeys.CHILD_CLUSTER_ALLOWLIST;
import static com.linkedin.venice.ConfigKeys.CHILD_CLUSTER_D2_PREFIX;
import static com.linkedin.venice.ConfigKeys.CHILD_CLUSTER_D2_SERVICE_NAME;
import static com.linkedin.venice.ConfigKeys.CHILD_CLUSTER_URL_PREFIX;
import static com.linkedin.venice.ConfigKeys.CHILD_CLUSTER_WHITELIST;
import static com.linkedin.venice.ConfigKeys.CHILD_DATA_CENTER_KAFKA_URL_PREFIX;
import static com.linkedin.venice.ConfigKeys.CLUSTER_DISCOVERY_D2_SERVICE;
import static com.linkedin.venice.ConfigKeys.CLUSTER_ENCRYPTION_ENABLED;
import static com.linkedin.venice.ConfigKeys.CLUSTER_NAME;
import static com.linkedin.venice.ConfigKeys.CLUSTER_TO_D2;
import static com.linkedin.venice.ConfigKeys.CLUSTER_TO_SERVER_D2;
import static com.linkedin.venice.ConfigKeys.CONCURRENT_INIT_ROUTINES_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ADMIN_GRPC_PORT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ADMIN_SECURE_GRPC_PORT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_AUTO_MATERIALIZE_DAVINCI_PUSH_STATUS_SYSTEM_STORE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_AUTO_MATERIALIZE_META_SYSTEM_STORE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_BACKUP_VERSION_DEFAULT_RETENTION_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_BACKUP_VERSION_DELETION_SLEEP_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_BACKUP_VERSION_METADATA_FETCH_BASED_CLEANUP_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_BACKUP_VERSION_MIN_CLEANUP_DELAY_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_BACKUP_VERSION_REPLICA_REDUCTION_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_BACKUP_VERSION_RETENTION_BASED_CLEANUP_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_CLUSTER;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_CLUSTER_HELIX_CLOUD_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_CLUSTER_LEADER_HAAS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_CLUSTER_REPLICA;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_CLUSTER_ZK_ADDRESSS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_DANGLING_TOPIC_CLEAN_UP_INTERVAL_SECOND;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_DANGLING_TOPIC_OCCURRENCE_THRESHOLD_FOR_CLEANUP;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_DEFAULT_READ_QUOTA_PER_ROUTER;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_DEFERRED_VERSION_SWAP_SERVICE_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_DEFERRED_VERSION_SWAP_SLEEP_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_DISABLED_REPLICA_ENABLER_INTERVAL_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_DISABLED_ROUTES;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_DISABLE_PARENT_REQUEST_TOPIC_FOR_STREAM_PUSHES;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_DISABLE_PARENT_TOPIC_TRUNCATION_UPON_COMPLETION;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_EARLY_DELETE_BACKUP_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ENABLE_DISABLED_REPLICA_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ENABLE_STREAM_PUSH_SOURCE_GRID_FABRIC_OVERRIDE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ENFORCE_SSL;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_GRPC_SERVER_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_GRPC_SERVER_THREAD_COUNT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HAAS_SUPER_CLUSTER_NAME;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_CLOUD_INFO_PROCESSOR_NAME;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_CLOUD_INFO_PROCESSOR_PACKAGE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_CLOUD_INFO_SOURCES;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_CLOUD_PROVIDER;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_INSTANCE_CAPACITY;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_PARTICIPANT_DEREGISTRATION_TIMEOUT_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_REBALANCE_PREFERENCE_EVENNESS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_REBALANCE_PREFERENCE_FORCE_BASELINE_CONVERGE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_REBALANCE_PREFERENCE_LESS_MOVEMENT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_RESOURCE_CAPACITY_WEIGHT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_REST_CUSTOMIZED_HEALTH_URL;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_SERVER_CLUSTER_FAULT_ZONE_TYPE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_SERVER_CLUSTER_TOPOLOGY;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_HELIX_SERVER_CLUSTER_TOPOLOGY_AWARE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_INSTANCE_TAG_LIST;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_JETTY_CONFIG_OVERRIDE_PREFIX;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_MIN_SCHEMA_COUNT_TO_KEEP;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_NAME;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ORPHAN_TOPIC_MARKER_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ORPHAN_TOPIC_MARKER_INTERVAL_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PARENT_EXTERNAL_SUPERSET_SCHEMA_GENERATION_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PARENT_MODE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PARENT_ORPHAN_TOPIC_MARKER_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PARENT_REGION_STATE;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PARENT_SYSTEM_STORE_HEALTH_CHECK_OVERRIDE_CLASS_NAME;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PARENT_SYSTEM_STORE_HEARTBEAT_CHECK_WAIT_TIME_SECONDS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PARENT_SYSTEM_STORE_REPAIR_CHECK_INTERVAL_SECONDS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PARENT_SYSTEM_STORE_REPAIR_MAX_PER_ROUND;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PARENT_SYSTEM_STORE_REPAIR_SERVICE_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PARENT_SYSTEM_STORE_VERSION_REFRESH_THRESHOLD_IN_DAYS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PER_VERSION_ZNODE_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PROTOCOL_VERSION_AUTO_DETECTION_SERVICE_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PROTOCOL_VERSION_AUTO_DETECTION_SLEEP_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_ALL;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_JOB_HEARTBEAT_STORE_RT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_JOB_HEARTBEAT_STORE_VT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_USER_STORE_VT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_EXCLUSION_LIST;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_HYBRID_USER_STORE_RT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_HYBRID_USER_STORE_VT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_INCLUSION_LIST;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_META_SYSTEM_STORE_RT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_META_SYSTEM_STORE_VT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_PUSH_STATUS_SYSTEM_STORE_RT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_PUSH_STATUS_SYSTEM_STORE_VT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUSH_JOB_SLA_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUSH_RETRY_COOLDOWN_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_PUSH_STATUS_LOAD_THREAD_COUNT;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_REPUSH_PREFIX;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_RESOURCE_INSTANCE_GROUP_TAG;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ROLLED_BACK_VERSION_RETENTION_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_SCHEMA_VALIDATION_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_SSL_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_STANDBY_TO_LEADER_TRANSITION_TIMEOUT_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_STATE_PROTOCOL_SCHEMA_STARTUP_REGISTRATION_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_STORAGE_CLUSTER_HELIX_CLOUD_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_STORE_GRAVEYARD_CLEANUP_DELAY_MINUTES;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_STORE_GRAVEYARD_CLEANUP_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_STORE_GRAVEYARD_CLEANUP_SLEEP_INTERVAL_BETWEEN_LIST_FETCH_MINUTES;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_STORE_RECREATION_AFTER_DELETION_TIME_WINDOW_SECONDS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_SYSTEM_SCHEMA_CLUSTER_NAME;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_SYSTEM_STORE_ACL_SYNCHRONIZATION_DELAY_MS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_UNUSED_SCHEMA_CLEANUP_INTERVAL_SECONDS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_UNUSED_VALUE_SCHEMA_CLEANUP_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_VERSION_SWAP_BROADCAST_TIMEOUT_SECONDS;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ZK_SHARED_DAVINCI_PUSH_STATUS_SYSTEM_SCHEMA_STORE_AUTO_CREATION_ENABLED;
import static com.linkedin.venice.ConfigKeys.CONTROLLER_ZK_SHARED_META_SYSTEM_SCHEMA_STORE_AUTO_CREATION_ENABLED;
import static com.linkedin.venice.ConfigKeys.DAVINCI_PUSH_STATUS_SCAN_ENABLED;
import static com.linkedin.venice.ConfigKeys.DAVINCI_PUSH_STATUS_SCAN_INTERVAL_IN_SECONDS;
import static com.linkedin.venice.ConfigKeys.DAVINCI_PUSH_STATUS_SCAN_MAX_OFFLINE_INSTANCE_COUNT;
import static com.linkedin.venice.ConfigKeys.DAVINCI_PUSH_STATUS_SCAN_MAX_OFFLINE_INSTANCE_RATIO;
import static com.linkedin.venice.ConfigKeys.DAVINCI_PUSH_STATUS_SCAN_NO_REPORT_RETRY_MAX_ATTEMPTS;
import static com.linkedin.venice.ConfigKeys.DAVINCI_PUSH_STATUS_SCAN_THREAD_NUMBER;
import static com.linkedin.venice.ConfigKeys.DEFAULT_CONTROLLER_ENABLE_REAL_TIME_TOPIC_VERSIONING;
import static com.linkedin.venice.ConfigKeys.DEFAULT_MAX_NUMBER_OF_PARTITIONS;
import static com.linkedin.venice.ConfigKeys.DEFAULT_MAX_RECORD_SIZE_BYTES;
import static com.linkedin.venice.ConfigKeys.DEFAULT_NUMBER_OF_PARTITION;
import static com.linkedin.venice.ConfigKeys.DEFAULT_NUMBER_OF_PARTITION_FOR_HYBRID;
import static com.linkedin.venice.ConfigKeys.DEFAULT_OFFLINE_PUSH_STRATEGY;
import static com.linkedin.venice.ConfigKeys.DEFAULT_PARTITION_SIZE;
import static com.linkedin.venice.ConfigKeys.DEFAULT_READ_STRATEGY;
import static com.linkedin.venice.ConfigKeys.DEFAULT_REPLICA_FACTOR;
import static com.linkedin.venice.ConfigKeys.DEFAULT_ROUTING_STRATEGY;
import static com.linkedin.venice.ConfigKeys.DEFAULT_SYSTEM_STORE_VERSION_RETENTION_COUNT;
import static com.linkedin.venice.ConfigKeys.DEFAULT_USER_STORE_VERSION_RETENTION_COUNT;
import static com.linkedin.venice.ConfigKeys.DEFERRED_VERSION_SWAP_BUFFER_TIME;
import static com.linkedin.venice.ConfigKeys.DEFERRED_VERSION_SWAP_FOR_EMPTY_PUSH_ENABLED;
import static com.linkedin.venice.ConfigKeys.DEFERRED_VERSION_SWAP_REGION_ROLL_FORWARD_ORDER;
import static com.linkedin.venice.ConfigKeys.DEFERRED_VERSION_SWAP_THREAD_POOL_SIZE;
import static com.linkedin.venice.ConfigKeys.DELAY_TO_REBALANCE_MS;
import static com.linkedin.venice.ConfigKeys.DEPRECATED_REAL_TIME_TOPIC_RETENTION_MS;
import static com.linkedin.venice.ConfigKeys.DEPRECATED_TOPIC_MAX_RETENTION_MS;
import static com.linkedin.venice.ConfigKeys.DEPRECATED_TOPIC_RETENTION_MS;
import static com.linkedin.venice.ConfigKeys.EMERGENCY_SOURCE_REGION;
import static com.linkedin.venice.ConfigKeys.ENABLE_ACTIVE_ACTIVE_REPLICATION_AS_DEFAULT_FOR_HYBRID_STORE;
import static com.linkedin.venice.ConfigKeys.ENABLE_HYBRID_PUSH_SSL_ALLOWLIST;
import static com.linkedin.venice.ConfigKeys.ENABLE_HYBRID_PUSH_SSL_WHITELIST;
import static com.linkedin.venice.ConfigKeys.ENABLE_INCREMENTAL_PUSH_FOR_HYBRID_ACTIVE_ACTIVE_USER_STORES;
import static com.linkedin.venice.ConfigKeys.ENABLE_OFFLINE_PUSH_SSL_ALLOWLIST;
import static com.linkedin.venice.ConfigKeys.ENABLE_OFFLINE_PUSH_SSL_WHITELIST;
import static com.linkedin.venice.ConfigKeys.ENABLE_PARTIAL_UPDATE_FOR_HYBRID_ACTIVE_ACTIVE_USER_STORES;
import static com.linkedin.venice.ConfigKeys.ENABLE_PARTIAL_UPDATE_FOR_HYBRID_NON_ACTIVE_ACTIVE_USER_STORES;
import static com.linkedin.venice.ConfigKeys.ENABLE_PARTITION_COUNT_ROUND_UP;
import static com.linkedin.venice.ConfigKeys.ENABLE_SEPARATE_REAL_TIME_TOPIC_FOR_STORE_WITH_INCREMENTAL_PUSH;
import static com.linkedin.venice.ConfigKeys.ERROR_PARTITION_AUTO_RESET_LIMIT;
import static com.linkedin.venice.ConfigKeys.ERROR_PARTITION_PROCESSING_CYCLE_DELAY;
import static com.linkedin.venice.ConfigKeys.FATAL_DATA_VALIDATION_FAILURE_TOPIC_RETENTION_MS;
import static com.linkedin.venice.ConfigKeys.FORCE_LEADER_ERROR_REPLICA_FAIL_OVER_ENABLED;
import static com.linkedin.venice.ConfigKeys.HELIX_REBALANCE_ALG;
import static com.linkedin.venice.ConfigKeys.HELIX_SEND_MESSAGE_TIMEOUT_MS;
import static com.linkedin.venice.ConfigKeys.IDENTITY_PARSER_CLASS;
import static com.linkedin.venice.ConfigKeys.IS_DARK_CLUSTER;
import static com.linkedin.venice.ConfigKeys.KAFKA_BOOTSTRAP_SERVERS;
import static com.linkedin.venice.ConfigKeys.KAFKA_LOG_COMPACTION_FOR_HYBRID_STORES;
import static com.linkedin.venice.ConfigKeys.KAFKA_MIN_IN_SYNC_REPLICAS;
import static com.linkedin.venice.ConfigKeys.KAFKA_MIN_IN_SYNC_REPLICAS_ADMIN_TOPICS;
import static com.linkedin.venice.ConfigKeys.KAFKA_MIN_IN_SYNC_REPLICAS_RT_TOPICS;
import static com.linkedin.venice.ConfigKeys.KAFKA_OVER_SSL;
import static com.linkedin.venice.ConfigKeys.KAFKA_REPLICATION_FACTOR;
import static com.linkedin.venice.ConfigKeys.KAFKA_REPLICATION_FACTOR_RT_TOPICS;
import static com.linkedin.venice.ConfigKeys.KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE_RT_TOPICS;
import static com.linkedin.venice.ConfigKeys.KME_REGISTRATION_FROM_MESSAGE_HEADER_ENABLED;
import static com.linkedin.venice.ConfigKeys.LEAKED_PUSH_STATUS_CLEAN_UP_SERVICE_SLEEP_INTERVAL_MS;
import static com.linkedin.venice.ConfigKeys.LEAKED_RESOURCE_ALLOWED_LINGER_TIME_MS;
import static com.linkedin.venice.ConfigKeys.LOG_COMPACTION_BACKUP_STRATEGY;
import static com.linkedin.venice.ConfigKeys.LOG_COMPACTION_BATCH_VERSION_STALENESS_THRESHOLD_MS;
import static com.linkedin.venice.ConfigKeys.LOG_COMPACTION_DUPLICATE_KEY_THRESHOLD;
import static com.linkedin.venice.ConfigKeys.LOG_COMPACTION_ENABLED;
import static com.linkedin.venice.ConfigKeys.LOG_COMPACTION_INTERVAL_MS;
import static com.linkedin.venice.ConfigKeys.LOG_COMPACTION_PRESERVE_BACKUP_VERSION_ENABLED;
import static com.linkedin.venice.ConfigKeys.LOG_COMPACTION_SCHEDULING_ENABLED;
import static com.linkedin.venice.ConfigKeys.LOG_COMPACTION_THREAD_COUNT;
import static com.linkedin.venice.ConfigKeys.LOG_COMPACTION_THRESHOLD_MS;
import static com.linkedin.venice.ConfigKeys.LOG_COMPACTION_VERSION_STALENESS_THRESHOLD_MS;
import static com.linkedin.venice.ConfigKeys.META_STORE_WRITER_CLOSE_CONCURRENCY;
import static com.linkedin.venice.ConfigKeys.META_STORE_WRITER_CLOSE_TIMEOUT_MS;
import static com.linkedin.venice.ConfigKeys.MIN_NUMBER_OF_STORE_VERSIONS_TO_PRESERVE;
import static com.linkedin.venice.ConfigKeys.MIN_NUMBER_OF_UNUSED_KAFKA_TOPICS_TO_PRESERVE;
import static com.linkedin.venice.ConfigKeys.MULTI_REGION;
import static com.linkedin.venice.ConfigKeys.NATIVE_REPLICATION_FABRIC_ALLOWLIST;
import static com.linkedin.venice.ConfigKeys.NATIVE_REPLICATION_FABRIC_WHITELIST;
import static com.linkedin.venice.ConfigKeys.NATIVE_REPLICATION_SOURCE_FABRIC;
import static com.linkedin.venice.ConfigKeys.NATIVE_REPLICATION_SOURCE_FABRIC_AS_DEFAULT_FOR_BATCH_ONLY_STORES;
import static com.linkedin.venice.ConfigKeys.NATIVE_REPLICATION_SOURCE_FABRIC_AS_DEFAULT_FOR_HYBRID_STORES;
import static com.linkedin.venice.ConfigKeys.OFFLINE_JOB_START_TIMEOUT_MS;
import static com.linkedin.venice.ConfigKeys.PARENT_CONTROLLER_MAX_ERRORED_TOPIC_NUM_TO_KEEP;
import static com.linkedin.venice.ConfigKeys.PARENT_CONTROLLER_METADATA_STORE_CLUSTER_NAME;
import static com.linkedin.venice.ConfigKeys.PARENT_CONTROLLER_WAITING_TIME_FOR_CONSUMPTION_MS;
import static com.linkedin.venice.ConfigKeys.PARENT_KAFKA_CLUSTER_FABRIC_LIST;
import static com.linkedin.venice.ConfigKeys.PARTICIPANT_MESSAGE_STORE_ENABLED;
import static com.linkedin.venice.ConfigKeys.PARTITION_COUNT_ROUND_UP_SIZE;
import static com.linkedin.venice.ConfigKeys.PERSISTENCE_TYPE;
import static com.linkedin.venice.ConfigKeys.PUBSUB_PRODUCER_TIMESTAMP_FALLBACK_ENABLED;
import static com.linkedin.venice.ConfigKeys.PUBSUB_TOPIC_MANAGER_METADATA_FETCHER_CONSUMER_POOL_SIZE;
import static com.linkedin.venice.ConfigKeys.PUBSUB_TOPIC_MANAGER_METADATA_FETCHER_THREAD_POOL_SIZE;
import static com.linkedin.venice.ConfigKeys.PUSH_JOB_FAILURE_CHECKPOINTS_TO_DEFINE_USER_ERROR;
import static com.linkedin.venice.ConfigKeys.PUSH_JOB_STATUS_STORE_CLUSTER_NAME;
import static com.linkedin.venice.ConfigKeys.PUSH_SSL_ALLOWLIST;
import static com.linkedin.venice.ConfigKeys.PUSH_SSL_WHITELIST;
import static com.linkedin.venice.ConfigKeys.PUSH_STATUS_STORE_ENABLED;
import static com.linkedin.venice.ConfigKeys.PUSH_STATUS_STORE_HEARTBEAT_EXPIRATION_TIME_IN_SECONDS;
import static com.linkedin.venice.ConfigKeys.REFRESH_ATTEMPTS_FOR_ZK_RECONNECT;
import static com.linkedin.venice.ConfigKeys.REFRESH_INTERVAL_FOR_ZK_RECONNECT_MS;
import static com.linkedin.venice.ConfigKeys.REPLICATION_METADATA_VERSION;
import static com.linkedin.venice.ConfigKeys.REPUSH_CANDIDATE_FILTER_CLASS_NAMES;
import static com.linkedin.venice.ConfigKeys.REPUSH_CANDIDATE_TRIGGER_CLASS_NAMES;
import static com.linkedin.venice.ConfigKeys.REPUSH_ORCHESTRATOR_CLASS_NAME;
import static com.linkedin.venice.ConfigKeys.SERVICE_DISCOVERY_REGISTRATION_RETRY_MS;
import static com.linkedin.venice.ConfigKeys.SKIP_DEFERRED_VERSION_SWAP_FOR_DVC_ENABLED;
import static com.linkedin.venice.ConfigKeys.SKIP_HYBRID_STORE_RT_TOPIC_COMPACTION_POLICY_UPDATE_ENABLED;
import static com.linkedin.venice.ConfigKeys.SSL_KAFKA_BOOTSTRAP_SERVERS;
import static com.linkedin.venice.ConfigKeys.SSL_TO_KAFKA_LEGACY;
import static com.linkedin.venice.ConfigKeys.STORAGE_ENGINE_OVERHEAD_RATIO;
import static com.linkedin.venice.ConfigKeys.SYSTEM_SCHEMA_INITIALIZATION_AT_START_TIME_ENABLED;
import static com.linkedin.venice.ConfigKeys.SYSTEM_STORE_VERSION_RETENTION_COUNT;
import static com.linkedin.venice.ConfigKeys.TERMINAL_STATE_TOPIC_CHECK_DELAY_MS;
import static com.linkedin.venice.ConfigKeys.TOPIC_CLEANUP_DELAY_FACTOR;
import static com.linkedin.venice.ConfigKeys.TOPIC_CLEANUP_MAX_ORPHAN_RT_TOPICS_PER_CYCLE;
import static com.linkedin.venice.ConfigKeys.TOPIC_CLEANUP_SLEEP_INTERVAL_BETWEEN_TOPIC_LIST_FETCH_MS;
import static com.linkedin.venice.ConfigKeys.UNREGISTER_METRIC_FOR_DELETED_STORE_ENABLED;
import static com.linkedin.venice.ConfigKeys.USER_STORE_VERSION_RETENTION_COUNT;
import static com.linkedin.venice.ConfigKeys.USE_DA_VINCI_SPECIFIC_EXECUTION_STATUS_FOR_ERROR;
import static com.linkedin.venice.ConfigKeys.USE_PUSH_STATUS_STORE_FOR_INCREMENTAL_PUSH;
import static com.linkedin.venice.ConfigKeys.VENICE_STORAGE_CLUSTER_LEADER_HAAS;
import static com.linkedin.venice.ConfigKeys.ZOOKEEPER_ADDRESS;
import static com.linkedin.venice.PushJobCheckpoints.DEFAULT_PUSH_JOB_USER_ERROR_CHECKPOINTS;
import static com.linkedin.venice.SSLConfig.DEFAULT_CONTROLLER_SSL_ENABLED;
import static com.linkedin.venice.VeniceConstants.DEFAULT_PER_ROUTER_READ_QUOTA;
import static com.linkedin.venice.VeniceConstants.DEFAULT_SSL_FACTORY_CLASS_NAME;
import static com.linkedin.venice.controller.ParentControllerRegionState.ACTIVE;
import static com.linkedin.venice.pubsub.PubSubConstants.DEFAULT_KAFKA_REPLICATION_FACTOR;
import static com.linkedin.venice.pubsub.PubSubConstants.DEFAULT_TOPIC_RETENTION_POLICY_MS;
import static com.linkedin.venice.pubsub.PubSubConstants.PUBSUB_TOPIC_MANAGER_METADATA_FETCHER_CONSUMER_POOL_SIZE_DEFAULT_VALUE;
import static com.linkedin.venice.utils.ByteUtils.BYTES_PER_MB;
import static com.linkedin.venice.utils.ByteUtils.generateHumanReadableByteCountString;

import com.linkedin.venice.ConfigKeys;
import com.linkedin.venice.PushJobCheckpoints;
import com.linkedin.venice.SSLConfig;
import com.linkedin.venice.acl.VeniceComponent;
import com.linkedin.venice.authorization.DefaultIdentityParser;
import com.linkedin.venice.client.store.ClientConfig;
import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.controller.helix.HelixCapacityConfig;
import com.linkedin.venice.controllerapi.ControllerRoute;
import com.linkedin.venice.exceptions.ConfigurationException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.BackupStrategy;
import com.linkedin.venice.meta.OfflinePushStrategy;
import com.linkedin.venice.meta.PersistenceType;
import com.linkedin.venice.meta.ReadStrategy;
import com.linkedin.venice.meta.RoutingStrategy;
import com.linkedin.venice.pubsub.PubSubAdminAdapterFactory;
import com.linkedin.venice.pubsub.PubSubClientsFactory;
import com.linkedin.venice.pubsub.PubSubPositionDeserializer;
import com.linkedin.venice.pubsub.PubSubPositionTypeRegistry;
import com.linkedin.venice.pubsub.PubSubUtil;
import com.linkedin.venice.pushmonitor.LeakedPushStatusCleanUpService;
import com.linkedin.venice.status.BatchJobHeartbeatConfigs;
import com.linkedin.venice.utils.HelixUtils;
import com.linkedin.venice.utils.LogContext;
import com.linkedin.venice.utils.RegionUtils;
import com.linkedin.venice.utils.Time;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.VeniceProperties;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.helix.cloud.constants.CloudProvider;
import org.apache.helix.controller.rebalancer.strategy.CrushEdRebalanceStrategy;
import org.apache.helix.model.CloudConfig;
import org.apache.helix.model.ClusterConfig;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * Configuration which is specific to a Venice controller.
 */
public class VeniceControllerClusterConfig {
  private static final Logger LOGGER = LogManager.getLogger(VeniceControllerClusterConfig.class);
  private static final String LIST_SEPARATOR = ",\\s*";

  private final VeniceProperties props;
  private final String clusterName;
  private final String zkAddress;
  private final String controllerName;
  private final String adminHostname;
  private final int adminPort;
  private final int adminSecurePort;
  private final int adminGrpcPort;
  private final int adminSecureGrpcPort;
  private final int controllerClusterReplica;
  // Name of the Helix cluster for controllers
  private final String controllerClusterName;
  private final String controllerClusterZkAddress;
  private final String controllerResourceInstanceGroupTag;
  private final List<String> controllerInstanceTagList;
  private final boolean multiRegion;
  private final boolean parent;
  private final ParentControllerRegionState parentControllerRegionState;
  private final Map<String, String> childDataCenterControllerUrlMap;
  private final String d2ServiceName;
  private final String clusterDiscoveryD2ServiceName;
  private final Map<String, String> childDataCenterControllerD2Map;
  private final int parentControllerWaitingTimeForConsumptionMs;
  private final String batchJobHeartbeatStoreCluster;// Name of cluster where the batch job liveness heartbeat store
                                                     // should exist.
  private final boolean batchJobHeartbeatEnabled; // whether the controller is enabled to use batch job liveness
                                                  // heartbeat.
  private final Duration batchJobHeartbeatTimeout;
  private final Duration batchJobHeartbeatInitialBufferTime;
  private final long adminConsumptionCycleTimeoutMs;
  private final int adminConsumptionMaxWorkerThreadPoolSize;
  private final double storageEngineOverheadRatio;
  private final long deprecatedJobTopicRetentionMs;
  private final long deprecatedRealTimeTopicRetentionMs;
  private final long pushRetryCooldownMs;
  private final long pushJobSlaMs;

  private final long fatalDataValidationFailureRetentionMs;
  private final long deprecatedJobTopicMaxRetentionMs;
  private final long topicCleanupSleepIntervalBetweenTopicListFetchMs;

  private final long disabledReplicaEnablerServiceIntervalMs;

  private final int topicCleanupDelayFactor;
  private final int topicCleanupMaxOrphanRTTopicsPerCycle;
  private final boolean orphanTopicMarkerEnabled;
  private final boolean parentOrphanTopicMarkerEnabled;
  private final long orphanTopicMarkerIntervalMs;
  private final int topicManagerMetadataFetcherConsumerPoolSize;
  private final int topicManagerMetadataFetcherThreadPoolSize;
  private final int minNumberOfUnusedKafkaTopicsToPreserve;
  private final int minNumberOfStoreVersionsToPreserve;
  private final int parentControllerMaxErroredTopicNumToKeep;
  private final String pushJobStatusStoreClusterName;
  private final String parentControllerMetadataStoreClusterName;
  private final boolean participantMessageStoreEnabled;
  private final String systemSchemaClusterName;
  private final boolean adminHelixMessagingChannelEnabled;
  private final boolean isControllerClusterLeaderHAAS;
  private final boolean isVeniceClusterLeaderHAAS;
  private final String controllerHAASSuperClusterName;
  private final boolean earlyDeleteBackUpEnabled;
  private final boolean adminCheckReadMethodForKafka;
  private final Map<String, String> childDataCenterKafkaUrlMap;
  private final List<String> activeActiveRealTimeSourceKafkaURLs;
  private final String nativeReplicationSourceFabric;
  private final int errorPartitionAutoResetLimit;
  private final long errorPartitionProcessingCycleDelay;
  private final long backupVersionDefaultRetentionMs;
  private final long backupVersionCleanupSleepMs;
  private final long backupVersionMinCleanupDelayMs;
  private final long rolledBackVersionRetentionMs;

  private final boolean backupVersionRetentionBasedCleanupEnabled;
  private final boolean backupVersionMetadataFetchBasedCleanupEnabled;

  private final boolean grpcServerEnabled;
  private final int grpcServerThreadCount;
  private final boolean enforceSSLOnly;
  private final long terminalStateTopicCheckerDelayMs;
  private final List<ControllerRoute> disabledRoutes;
  /**
   * Test only config used to disable parent topic truncation upon job completion. This is needed because kafka cluster
   * in test environment is shared between parent and child controllers. Truncating topic upon completion will confuse
   * child controllers in certain scenarios.
   */
  private final boolean disableParentTopicTruncationUponCompletion;
  private final Set<String> parentFabrics;
  private final boolean zkSharedMetaSystemSchemaStoreAutoCreationEnabled;
  /**
   * To decide whether to initialize push status store related components.
   */
  private final boolean isDaVinciPushStatusStoreEnabled;

  private final boolean daVinciPushStatusScanEnabled;
  private final int daVinciPushStatusScanIntervalInSeconds;

  private final int daVinciPushStatusScanThreadNumber;

  private final boolean enableDisabledReplicaEnabled;

  private final int daVinciPushStatusScanNoReportRetryMaxAttempt;

  private final int daVinciPushStatusScanMaxOfflineInstanceCount;

  private final double daVinciPushStatusScanMaxOfflineInstanceRatio;

  private final boolean zkSharedDaVinciPushStatusSystemSchemaStoreAutoCreationEnabled;

  /**
   * Used to decide if an instance is stale.
   */
  private final long pushStatusStoreHeartbeatExpirationTimeInSeconds;
  private final long systemStoreAclSynchronizationDelayMs;

  /**
   * Region name from the controller config, which might not be the same region name inside LI. The region name can
   * be used by controller admin commands.
   */
  private final String regionName;

  /**
   * A config flag to decide whether child controllers will consume remotely from the source admin topic.
   */
  private final boolean adminTopicRemoteConsumptionEnabled;

  /**
   * Region name of the source admin topic.
   */
  private final String adminTopicSourceRegion;

  /**
   * Region name of aggregate hybrid store real-time data when native replication is enabled.
   */
  private final String aggregateRealTimeSourceRegion;

  /**
   * Automatically perform empty push to create a new version for corresponding meta system store upon new user store
   * creation.
   */
  private final boolean isAutoMaterializeMetaSystemStoreEnabled;

  /**
   * Automatically perform empty push to create a new version for corresponding da-vinci push status system store upon
   * new user store creation.
   */
  private final boolean isAutoMaterializeDaVinciPushStatusSystemStoreEnabled;

  private final String emergencySourceRegion;

  private final boolean allowClusterWipe;

  private final boolean concurrentInitRoutinesEnabled;

  private final boolean controllerClusterHelixCloudEnabled;
  private final boolean storageClusterHelixCloudEnabled;
  private final CloudConfig helixCloudConfig;

  private final long controllerHelixParticipantDeregistrationTimeoutMs;
  private final long controllerStandbyToLeaderTransitionTimeoutMs;
  private final int pushStatusLoadThreadCount;

  private final String helixRestCustomizedHealthUrl;

  private final boolean serverHelixClusterTopologyAware;
  private final String serverHelixClusterTopology;
  private final String serverHelixClusterFaultZoneType;

  private final boolean usePushStatusStoreForIncrementalPushStatusReads;

  private final long metaStoreWriterCloseTimeoutInMS;

  private final int metaStoreWriterCloseConcurrency;

  private final boolean unregisterMetricForDeletedStoreEnabled;

  private final String identityParserClassName;

  private final boolean storeGraveyardCleanupEnabled;

  private final int storeGraveyardCleanupDelayMinutes;

  private final int storeGraveyardCleanupSleepIntervalBetweenListFetchMinutes;

  private final int storeRecreationAfterDeletionTimeWindowSeconds;

  private final boolean parentSystemStoreRepairServiceEnabled;

  private final int parentSystemStoreRepairCheckIntervalSeconds;

  private final int parentSystemStoreHeartbeatCheckWaitTimeSeconds;

  private final int parentSystemStoreVersionRefreshThresholdInDays;

  private final int systemStoreRepairMaxPerRound;

  private final String systemStoreHealthCheckOverrideClassName;

  private final boolean parentExternalSupersetSchemaGenerationEnabled;

  private final boolean systemSchemaInitializationAtStartTimeEnabled;

  private final boolean stateProtocolSchemaStartupRegistrationEnabled;

  private final boolean isKMERegistrationFromMessageHeaderEnabled;
  private final boolean producerTimestampFallbackEnabled;
  private final boolean unusedValueSchemaCleanupServiceEnabled;

  private final int unusedSchemaCleanupIntervalSeconds;

  private final int minSchemaCountToKeep;
  private final boolean useDaVinciSpecificExecutionStatusForError;
  private final PubSubClientsFactory pubSubClientsFactory;
  private final PubSubPositionTypeRegistry pubSubPositionTypeRegistry;
  private final PubSubPositionDeserializer pubSubPositionDeserializer;

  private final PubSubAdminAdapterFactory sourceOfTruthAdminAdapterFactory;

  private final long danglingTopicCleanupIntervalSeconds;
  private final int danglingTopicOccurrenceThresholdForCleanup;

  private final PersistenceType persistenceType;
  private final ReadStrategy readStrategy;

  private final OfflinePushStrategy offlinePushStrategy;
  private final RoutingStrategy routingStrategy;
  private final int replicationFactor;
  private final int minNumberOfPartitions;
  private final int minNumberOfPartitionsForHybrid;
  private final int maxNumberOfPartitions;
  private final long partitionSize;
  private final boolean partitionCountRoundUpEnabled;
  private final int partitionCountRoundUpSize;
  private final long offLineJobWaitTimeInMilliseconds;
  private final Map<String, String> clusterToD2Map;
  private final Map<String, String> clusterToServerD2Map;
  private final boolean sslToKafka;
  private final int helixSendMessageTimeoutMilliseconds;
  private final int adminTopicReplicationFactor;

  private final String pubSubSecurityProtocol;
  // SSL related config
  private final Optional<SSLConfig> sslConfig;
  private final String sslFactoryClassName;
  private final int refreshAttemptsForZkReconnect;
  private final long refreshIntervalForZkReconnectInMs;
  private final boolean perVersionZnodeEnabled;
  private final boolean enableOfflinePushSSLAllowlist;
  private final boolean enableNearlinePushSSLAllowlist;
  private final List<String> pushSSLAllowlist;

  private final String nativeReplicationSourceFabricAsDefaultForBatchOnly;
  private final String nativeReplicationSourceFabricAsDefaultForHybrid;

  /**
   * When the following option is enabled, active-active enabled new user hybrid store will automatically
   * have incremental push enabled.
   */
  private final boolean enabledIncrementalPushForHybridActiveActiveUserStores;

  /**
   * When the following option is enabled, new user hybrid store with incremental push enabled will automatically
   * have separate real time topic enabled.
   */
  private final boolean enabledSeparateRealTimeTopicForStoreWithIncrementalPush;

  private final boolean enablePartialUpdateForHybridActiveActiveUserStores;
  private final boolean enablePartialUpdateForHybridNonActiveActiveUserStores;

  /**
   * When this option is enabled, all new hybrid stores will have active-active replication enabled in store config so long
   * as the store has leader follower also enabled.
   */
  private final boolean activeActiveReplicationEnabledAsDefaultForHybrid;

  /**
   * When this option is enabled, the cluster is treated as an encryption cluster.
   */
  private final boolean isEncryptionCluster;

  /**
   * When this option is enabled, new schema registration will validate the schema against all existing store value schemas.
   */
  private final boolean controllerSchemaValidationEnabled;

  /**
   * After server disconnecting for delayToRebalanceMS, helix would trigger the re-balance immediately.
   */
  private final long delayToRebalanceMS;

  /**
   * kafka Bootstrap Urls . IF there is more than one url, they are separated by commas
   */
  private final String kafkaBootstrapServers;

  private final String sslKafkaBootStrapServers;

  /**
   * Number of replicas for each kafka topic. It can be different from the Venice Storage Node replication factor,
   * defined by {@value ConfigKeys#DEFAULT_REPLICA_FACTOR}.
   */
  private final int kafkaReplicationFactor;
  private final int kafkaReplicationFactorRTTopics;
  private final Optional<Integer> minInSyncReplicas;
  private final Optional<Integer> minInSyncReplicasRealTimeTopics;
  private final Optional<Integer> minInSyncReplicasAdminTopics;
  private final Optional<Boolean> uncleanLeaderElectionEnableRealTimeTopics;
  private final boolean kafkaLogCompactionForHybridStores;

  /**
   * Alg used by helix to decide the mapping between replicas and nodes.
   */
  private final String helixRebalanceAlg;

  /**
   * Sleep interval inside {@link LeakedPushStatusCleanUpService}
   */
  private final long leakedPushStatusCleanUpServiceSleepIntervalInMs;

  /**
   * The amount of time a leaked resource is allowed to linger before it is cleaned up.
   *
   * A leaked resource per store is allowed to linger for some time in order to gather troubleshooting information.
   */
  private final long leakedResourceAllowedLingerTimeInMs;

  /**
   * Jetty config overrides for Spark server
   */
  private final VeniceProperties jettyConfigOverrides;

  /**
   * Config which disables request_topic calls to the parent controller for stream pushes.  This is meant to discourage
   * the use of the parent colo for aggregating pushed data, users should instead push to their local colo and allow
   * Venice AA to aggregate the data.
   */
  private final boolean disableParentRequestTopicForStreamPushes;

  /**
   * Config to enable overriding PubSub bootstrap servers for stream push jobs based on source grid fabric.
   */
  private final boolean enableStreamPushSourceGridFabricOverride;

  private final int defaultReadQuotaPerRouter;

  private final int defaultMaxRecordSizeBytes; // default value for VeniceWriter.maxRecordSizeBytes
  private final int replicationMetadataVersion;

  private final boolean errorLeaderReplicaFailOverEnabled;

  private final Set<String> childDatacenters;
  private final long serviceDiscoveryRegistrationRetryMS;

  private final Set<PushJobCheckpoints> pushJobUserErrorCheckpoints;
  private final boolean isRealTimeTopicVersioningEnabled;
  private final boolean isHybridStorePartitionCountUpdateEnabled;

  /**
   * Configs for DeferredVersionSwapService
   */
  private final long deferredVersionSwapSleepMs;
  private final boolean deferredVersionSwapServiceEnabled;
  private final boolean skipDeferredVersionSwapForDVCEnabled;
  private final double deferredVersionSwapBufferTime;
  private final String deferredVersionSwapRegionRollforwardOrder;
  private final int deferredVersionSwapThreadPoolSize;
  private final boolean isDeferredVersionSwapForEmptyPushEnabled;

  private final Map<ClusterConfig.GlobalRebalancePreferenceKey, Integer> helixGlobalRebalancePreference;
  private final HelixCapacityConfig helixCapacityConfig;

  /**
   * Configs for repush
   */
  private String repushOrchestratorClassName;
  private Set<String> repushCandidateFilterClassNames;
  private Set<String> repushCandidateTriggerClassNames;
  private final VeniceProperties repushOrchestratorConfigs;

  /**
   * Configs for log compaction
   */
  private final boolean isLogCompactionEnabled;
  private final boolean isLogCompactionSchedulingEnabled;
  private final boolean isLogCompactionPreserveBackupVersionEnabled;
  private final BackupStrategy logCompactionBackupStrategy;
  private final int logCompactionThreadCount;
  private final long logCompactionIntervalMS;
  private final long logCompactionVersionStalenessThresholdMS;
  private final long logCompactionBatchVersionStalenessThresholdMS;
  private final long logCompactionDuplicateKeyThreshold;

  /**
   * Configs for Dead Store Endpoint
   */
  private final boolean isDeadStoreEndpointEnabled;
  private final String deadStoreStatsClassName;
  private final boolean isPreFetchDeadStoreStatsEnabled;
  private final long deadStoreStatsPreFetchIntervalInMs;
  private final VeniceProperties deadStoreStatsConfigs;
  private final LogContext logContext;

  /*
  * Configs for admin operation version auto-detection service
  */
  private final boolean isProtocolVersionAutoDetectionServiceEnabled;
  private final long protocolVersionAutoDetectionSleepMS;

  /**
   * Configs for dark cluster
   */
  private final boolean isDarkCluster;

  /**
   * Configs for MultiTaskSchedulerService
   */
  private final boolean isMultiTaskSchedulerServiceEnabled;
  private final int storeMigrationThreadPoolSize;
  private final int storeMigrationMaxRetryAttempts;
  private final int storeMigrationTaskIntervalInSeconds;
  private final List<String> storeMigrationFabricList;

  private final int storeChangeNotifierThreadPoolSize;

  private final boolean backupVersionReplicaReductionEnabled;
  private final boolean useMultiRegionRealTimeTopicSwitcher;
  private final int versionSwapBroadcastTimeoutSeconds;
  private final Set<String> activeActiveRealTimeSourceFabrics;

  private final boolean isSkipHybridStoreRTTopicCompactionPolicyUpdateEnabled;
  /**
   * Admin operation system store
   */
  private final boolean isAdminOperationSystemStoreEnabled;

  private final boolean degradedModeAutoRecoveryEnabled;

  private final int degradedModeRecoveryThreadPoolSize;

  private final int userStoreVersionRetentionCount;

  private final int systemStoreVersionRetentionCount;

  // --- Alternative PubSub backend configs ---

  /**
   * Granular flags controlling which topic types are created on the alternative PubSub backend.
   * Each value maps 1:1 to a config key and is read into an EnumMap at construction time.
   * Adding a new topic type requires: (1) a new enum constant here, and (2) a routing case in
   * {@link #resolveAlternativePubSubBackendTopic}.
   */
  enum AlternativePubSubBackendTopic {
    META_STORE_VT(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_META_SYSTEM_STORE_VT),
    META_STORE_RT(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_META_SYSTEM_STORE_RT),
    PUSH_STATUS_STORE_VT(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_PUSH_STATUS_SYSTEM_STORE_VT),
    PUSH_STATUS_STORE_RT(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_PUSH_STATUS_SYSTEM_STORE_RT),
    BATCH_JOB_HEARTBEAT_STORE_VT(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_JOB_HEARTBEAT_STORE_VT),
    BATCH_JOB_HEARTBEAT_STORE_RT(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_JOB_HEARTBEAT_STORE_RT),
    BATCH_USER_STORE_VT(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_USER_STORE_VT),
    HYBRID_USER_STORE_VT(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_HYBRID_USER_STORE_VT),
    HYBRID_USER_STORE_RT(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_HYBRID_USER_STORE_RT);

    private final String configKey;

    AlternativePubSubBackendTopic(String configKey) {
      this.configKey = configKey;
    }
  }

  private final EnumMap<AlternativePubSubBackendTopic, Boolean> alternativePubSubBackendEnabled;
  private final Set<String> alternativeBackendExclusionList;
  private final Set<String> alternativeBackendInclusionList;

  public VeniceControllerClusterConfig(VeniceProperties props) {
    this.props = props;
    this.clusterName = props.getString(CLUSTER_NAME);
    this.zkAddress = props.getString(ZOOKEEPER_ADDRESS);
    this.controllerName = props.getString(CONTROLLER_NAME);
    this.kafkaReplicationFactor = props.getInt(KAFKA_REPLICATION_FACTOR, DEFAULT_KAFKA_REPLICATION_FACTOR);
    this.kafkaReplicationFactorRTTopics = props.getInt(KAFKA_REPLICATION_FACTOR_RT_TOPICS, kafkaReplicationFactor);
    this.minInSyncReplicas = props.getOptionalInt(KAFKA_MIN_IN_SYNC_REPLICAS);
    this.minInSyncReplicasRealTimeTopics = props.getOptionalInt(KAFKA_MIN_IN_SYNC_REPLICAS_RT_TOPICS);
    this.minInSyncReplicasAdminTopics = props.getOptionalInt(KAFKA_MIN_IN_SYNC_REPLICAS_ADMIN_TOPICS);
    this.uncleanLeaderElectionEnableRealTimeTopics = props.containsKey(KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE_RT_TOPICS)
        ? Optional.of(props.getBoolean(KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE_RT_TOPICS))
        : Optional.empty();
    this.kafkaLogCompactionForHybridStores = props.getBoolean(KAFKA_LOG_COMPACTION_FOR_HYBRID_STORES, true);
    this.replicationFactor = props.getInt(DEFAULT_REPLICA_FACTOR);
    this.minNumberOfPartitions = props.getInt(DEFAULT_NUMBER_OF_PARTITION);
    this.minNumberOfPartitionsForHybrid = props.getInt(DEFAULT_NUMBER_OF_PARTITION_FOR_HYBRID, minNumberOfPartitions);
    this.kafkaBootstrapServers = props.getString(KAFKA_BOOTSTRAP_SERVERS);
    this.partitionSize = props.getSizeInBytes(DEFAULT_PARTITION_SIZE);
    this.maxNumberOfPartitions = props.getInt(DEFAULT_MAX_NUMBER_OF_PARTITIONS);
    this.partitionCountRoundUpEnabled = props.getBoolean(ENABLE_PARTITION_COUNT_ROUND_UP, false);
    this.partitionCountRoundUpSize = props.getInt(PARTITION_COUNT_ROUND_UP_SIZE, 1);
    // Controller-side ceiling for addVersion to wait for a new version's replicas to be assigned. The
    // controller client's per-request timeout (ControllerClient.DEFAULT_REQUEST_TIMEOUT_MS) is set above
    // this so the request_topic call does not expire client-side and retry the non-idempotent create
    // while the controller is still waiting.
    this.offLineJobWaitTimeInMilliseconds = props.getLong(OFFLINE_JOB_START_TIMEOUT_MS, TimeUnit.MINUTES.toMillis(16));
    this.pushRetryCooldownMs = props.getLong(CONTROLLER_PUSH_RETRY_COOLDOWN_MS, TimeUnit.MINUTES.toMillis(10));
    if (pushRetryCooldownMs < 0) {
      throw new ConfigurationException(CONTROLLER_PUSH_RETRY_COOLDOWN_MS + " cannot be negative.");
    }
    this.pushJobSlaMs = props.getLong(CONTROLLER_PUSH_JOB_SLA_MS, TimeUnit.HOURS.toMillis(24));
    if (pushJobSlaMs <= 0) {
      throw new ConfigurationException(CONTROLLER_PUSH_JOB_SLA_MS + " must be greater than 0.");
    }
    this.delayToRebalanceMS = props.getLong(DELAY_TO_REBALANCE_MS, TimeUnit.HOURS.toMillis(1));
    if (props.containsKey(PERSISTENCE_TYPE)) {
      this.persistenceType = PersistenceType.valueOf(props.getString(PERSISTENCE_TYPE));
    } else {
      this.persistenceType = PersistenceType.ROCKS_DB;
    }
    this.isSkipHybridStoreRTTopicCompactionPolicyUpdateEnabled =
        props.getBoolean(SKIP_HYBRID_STORE_RT_TOPIC_COMPACTION_POLICY_UPDATE_ENABLED, false);

    if (props.containsKey(DEFAULT_READ_STRATEGY)) {
      this.readStrategy = ReadStrategy.valueOf(props.getString(DEFAULT_READ_STRATEGY));
    } else {
      this.readStrategy = ReadStrategy.ANY_OF_ONLINE;
    }
    if (props.containsKey(DEFAULT_OFFLINE_PUSH_STRATEGY)) {
      this.offlinePushStrategy = OfflinePushStrategy.valueOf(props.getString(DEFAULT_OFFLINE_PUSH_STRATEGY));
    } else {
      this.offlinePushStrategy = OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION;
    }
    if (props.containsKey(DEFAULT_ROUTING_STRATEGY)) {
      this.routingStrategy = RoutingStrategy.valueOf(props.getString(DEFAULT_ROUTING_STRATEGY));
    } else {
      this.routingStrategy = RoutingStrategy.CONSISTENT_HASH;
    }

    this.nativeReplicationSourceFabricAsDefaultForBatchOnly =
        props.getString(NATIVE_REPLICATION_SOURCE_FABRIC_AS_DEFAULT_FOR_BATCH_ONLY_STORES, "");
    this.nativeReplicationSourceFabricAsDefaultForHybrid =
        props.getString(NATIVE_REPLICATION_SOURCE_FABRIC_AS_DEFAULT_FOR_HYBRID_STORES, "");
    this.activeActiveReplicationEnabledAsDefaultForHybrid =
        props.getBoolean(ENABLE_ACTIVE_ACTIVE_REPLICATION_AS_DEFAULT_FOR_HYBRID_STORE, false);
    this.isEncryptionCluster = props.getBoolean(CLUSTER_ENCRYPTION_ENABLED, false);
    this.controllerSchemaValidationEnabled = props.getBoolean(CONTROLLER_SCHEMA_VALIDATION_ENABLED, true);
    this.enabledIncrementalPushForHybridActiveActiveUserStores =
        props.getBoolean(ENABLE_INCREMENTAL_PUSH_FOR_HYBRID_ACTIVE_ACTIVE_USER_STORES, false);
    this.enabledSeparateRealTimeTopicForStoreWithIncrementalPush =
        props.getBoolean(ENABLE_SEPARATE_REAL_TIME_TOPIC_FOR_STORE_WITH_INCREMENTAL_PUSH, false);
    this.enablePartialUpdateForHybridActiveActiveUserStores =
        props.getBoolean(ENABLE_PARTIAL_UPDATE_FOR_HYBRID_ACTIVE_ACTIVE_USER_STORES, false);
    this.enablePartialUpdateForHybridNonActiveActiveUserStores =
        props.getBoolean(ENABLE_PARTIAL_UPDATE_FOR_HYBRID_NON_ACTIVE_ACTIVE_USER_STORES, false);

    this.clusterToD2Map = props.getMap(CLUSTER_TO_D2);
    this.clusterToServerD2Map = props.getMap(CLUSTER_TO_SERVER_D2, Collections.emptyMap());
    this.sslToKafka = props.getBooleanWithAlternative(KAFKA_OVER_SSL, SSL_TO_KAFKA_LEGACY, false);
    // In case ssl to kafka is enabled, ssl kafka broker list is a mandatory field
    this.sslKafkaBootStrapServers = sslToKafka ? props.getString(SSL_KAFKA_BOOTSTRAP_SERVERS) : null;
    this.helixSendMessageTimeoutMilliseconds = props.getInt(HELIX_SEND_MESSAGE_TIMEOUT_MS, 10000);
    this.pubSubSecurityProtocol = PubSubUtil.getPubSubSecurityProtocolOrDefault(props).name();
    if (doesControllerNeedsSslConfig()) {
      this.sslConfig = Optional.of(new SSLConfig(props));
    } else {
      this.sslConfig = Optional.empty();
    }
    this.sslFactoryClassName = props.getString(SSL_FACTORY_CLASS_NAME, DEFAULT_SSL_FACTORY_CLASS_NAME);
    this.refreshAttemptsForZkReconnect = props.getInt(REFRESH_ATTEMPTS_FOR_ZK_RECONNECT, 9);
    this.refreshIntervalForZkReconnectInMs =
        props.getLong(REFRESH_INTERVAL_FOR_ZK_RECONNECT_MS, TimeUnit.SECONDS.toMillis(10));
    this.perVersionZnodeEnabled = props.getBoolean(CONTROLLER_PER_VERSION_ZNODE_ENABLED, false);
    this.enableOfflinePushSSLAllowlist = props.getBooleanWithAlternative(
        ENABLE_OFFLINE_PUSH_SSL_ALLOWLIST,
        // go/inclusivecode deferred(Reference will be removed when clients have migrated)
        ENABLE_OFFLINE_PUSH_SSL_WHITELIST,
        true);
    this.enableNearlinePushSSLAllowlist = props.getBooleanWithAlternative(
        ENABLE_HYBRID_PUSH_SSL_ALLOWLIST,
        // go/inclusivecode deferred(Reference will be removed when clients have migrated)
        ENABLE_HYBRID_PUSH_SSL_WHITELIST,
        true);
    this.pushSSLAllowlist = props.getListWithAlternative(PUSH_SSL_ALLOWLIST, PUSH_SSL_WHITELIST, new ArrayList<>());
    this.helixRebalanceAlg = props.getString(HELIX_REBALANCE_ALG, CrushEdRebalanceStrategy.class.getName());
    this.adminTopicReplicationFactor = props.getInt(ADMIN_TOPIC_REPLICATION_FACTOR, 3);
    if (adminTopicReplicationFactor < 1) {
      throw new ConfigurationException(ADMIN_TOPIC_REPLICATION_FACTOR + " cannot be less than 1.");
    }
    this.leakedPushStatusCleanUpServiceSleepIntervalInMs =
        props.getLong(LEAKED_PUSH_STATUS_CLEAN_UP_SERVICE_SLEEP_INTERVAL_MS, TimeUnit.MINUTES.toMillis(15));
    // 7 days should be enough for detecting and troubleshooting a leaked push status.
    this.leakedResourceAllowedLingerTimeInMs =
        props.getLong(LEAKED_RESOURCE_ALLOWED_LINGER_TIME_MS, TimeUnit.DAYS.toMillis(7));
    this.jettyConfigOverrides = props.clipAndFilterNamespace(CONTROLLER_JETTY_CONFIG_OVERRIDE_PREFIX);
    this.disableParentRequestTopicForStreamPushes =
        props.getBoolean(CONTROLLER_DISABLE_PARENT_REQUEST_TOPIC_FOR_STREAM_PUSHES, false);
    this.enableStreamPushSourceGridFabricOverride =
        props.getBoolean(CONTROLLER_ENABLE_STREAM_PUSH_SOURCE_GRID_FABRIC_OVERRIDE, true);
    this.defaultReadQuotaPerRouter =
        props.getInt(CONTROLLER_DEFAULT_READ_QUOTA_PER_ROUTER, DEFAULT_PER_ROUTER_READ_QUOTA);
    this.defaultMaxRecordSizeBytes =
        props.getInt(DEFAULT_MAX_RECORD_SIZE_BYTES, DEFAULT_MAX_RECORD_SIZE_BYTES_BACKFILL);
    if (defaultMaxRecordSizeBytes < BYTES_PER_MB) {
      throw new VeniceException(
          "Default max record size must be at least " + generateHumanReadableByteCountString(BYTES_PER_MB));
    }
    this.replicationMetadataVersion = props.getInt(REPLICATION_METADATA_VERSION, 1);
    // go/inclusivecode deferred(Will be replaced when clients have migrated)
    this.childDatacenters = Utils.parseCommaSeparatedStringToSet(
        props.getStringWithAlternative(CHILD_CLUSTER_ALLOWLIST, CHILD_CLUSTER_WHITELIST, null));
    this.errorLeaderReplicaFailOverEnabled = props.getBoolean(FORCE_LEADER_ERROR_REPLICA_FAIL_OVER_ENABLED, true);

    this.adminPort = props.getInt(ADMIN_PORT);
    this.adminHostname = props.getString(ADMIN_HOSTNAME, Utils::getHostName);
    this.adminSecurePort = props.getInt(ADMIN_SECURE_PORT);
    this.adminGrpcPort = props.getInt(CONTROLLER_ADMIN_GRPC_PORT, -1);
    this.adminSecureGrpcPort = props.getInt(CONTROLLER_ADMIN_SECURE_GRPC_PORT, -1);
    this.grpcServerEnabled = props.getBoolean(CONTROLLER_GRPC_SERVER_ENABLED, false);
    this.grpcServerThreadCount =
        props.getInt(CONTROLLER_GRPC_SERVER_THREAD_COUNT, Runtime.getRuntime().availableProcessors());

    /**
     * Override the config to false if the "Read" method check is not working as expected.
     */
    this.adminCheckReadMethodForKafka = props.getBoolean(ADMIN_CHECK_READ_METHOD_FOR_KAFKA, true);
    this.controllerClusterName = props.getString(CONTROLLER_CLUSTER, "venice-controllers");
    this.controllerResourceInstanceGroupTag = props.getString(CONTROLLER_RESOURCE_INSTANCE_GROUP_TAG, "");

    if (props.getString(CONTROLLER_INSTANCE_TAG_LIST, "").isEmpty()) {
      this.controllerInstanceTagList = Collections.emptyList();
    } else {
      this.controllerInstanceTagList = props.getList(CONTROLLER_INSTANCE_TAG_LIST);
    }

    this.controllerClusterReplica = props.getInt(CONTROLLER_CLUSTER_REPLICA, 3);
    this.controllerClusterZkAddress = props.getString(CONTROLLER_CLUSTER_ZK_ADDRESSS, getZkAddress());
    this.parent = props.getBoolean(CONTROLLER_PARENT_MODE, false);
    this.parentControllerRegionState =
        ParentControllerRegionState.valueOf(props.getString(CONTROLLER_PARENT_REGION_STATE, ACTIVE.name()));

    if (childDatacenters.isEmpty()) {
      this.childDataCenterControllerUrlMap = Collections.emptyMap();
      this.childDataCenterControllerD2Map = Collections.emptyMap();
    } else {
      this.childDataCenterControllerUrlMap = parseClusterMap(props, childDatacenters);
      this.childDataCenterControllerD2Map = parseClusterMap(props, childDatacenters, true);
    }

    Set<String> nativeReplicationSourceFabricAllowlist = Utils.parseCommaSeparatedStringToSet(
        props.getStringWithAlternative(
            NATIVE_REPLICATION_FABRIC_ALLOWLIST,
            // go/inclusivecode deferred(will be removed once all configs have migrated)
            NATIVE_REPLICATION_FABRIC_WHITELIST,
            null));

    this.d2ServiceName =
        childDataCenterControllerD2Map.isEmpty() ? null : props.getString(CHILD_CLUSTER_D2_SERVICE_NAME);
    if (this.parent) {
      if (childDataCenterControllerUrlMap.isEmpty() && childDataCenterControllerD2Map.isEmpty()) {
        throw new VeniceException("child controller list can not be empty");
      }
      this.parentFabrics =
          Utils.parseCommaSeparatedStringToSet(props.getString(PARENT_KAFKA_CLUSTER_FABRIC_LIST, (String) null));
      this.childDataCenterKafkaUrlMap = parseChildDataCenterKafkaUrl(props, nativeReplicationSourceFabricAllowlist);
    } else {
      this.parentFabrics = Collections.emptySet();

      if (nativeReplicationSourceFabricAllowlist.isEmpty()) {
        this.childDataCenterKafkaUrlMap = Collections.emptyMap();
      } else {
        this.childDataCenterKafkaUrlMap = parseChildDataCenterKafkaUrl(props, nativeReplicationSourceFabricAllowlist);
      }
    }

    if (props.containsKey(MULTI_REGION)) {
      this.multiRegion = props.getBoolean(MULTI_REGION);
    } else {
      LOGGER.warn("Config '{}' is not set. Inferring multi-region setup from other configs.", MULTI_REGION);

      /**
       * Historically, {@link MULTI_REGION} was not a supported config. It was handled on a case-by-case basis by
       * carefully setting feature configs. While this works for ramping new features, it makes it hard to remove the
       * feature flags once the feature is fully ramped. Ideally, this should be a mandatory config, but that would break
       * backward compatibility and hence, we infer the multi-region setup through the presence of other configs.
       */
      if (parent) {
        // Parent controllers only run in multi-region mode
        LOGGER.info("Inferring multi-region mode since this is the parent controller.");
        this.multiRegion = true;
      } else if (!childDatacenters.isEmpty()) {
        LOGGER.info("Inferring multi-region mode since there are child regions configured.");
        this.multiRegion = true;
      } else if (!childDataCenterKafkaUrlMap.isEmpty()) {
        LOGGER.info("Inferring multi-region mode since PubSub URLs are set for child regions.");
        // This is implicitly a mandatory config for child controllers in multi-region mode since Admin topic remote
        // consumption is the only supported mode in multi-region setup, and that needs PubSub URLs to be set.
        this.multiRegion = true;
      } else {
        LOGGER.info("Inferring single-region mode.");
        this.multiRegion = false;
      }
    }

    Set<String> tmpActiveActiveRealTimeSourceFabrics = Utils
        .parseCommaSeparatedStringToSet(props.getString(ACTIVE_ACTIVE_REAL_TIME_SOURCE_FABRIC_LIST, (String) null));

    if (tmpActiveActiveRealTimeSourceFabrics.isEmpty()) {
      LOGGER.info(
          "'{}' not configured explicitly. Using '{}' from '{}'",
          ACTIVE_ACTIVE_REAL_TIME_SOURCE_FABRIC_LIST,
          nativeReplicationSourceFabricAllowlist,
          NATIVE_REPLICATION_FABRIC_ALLOWLIST);
      tmpActiveActiveRealTimeSourceFabrics = nativeReplicationSourceFabricAllowlist;
    }
    this.activeActiveRealTimeSourceFabrics = tmpActiveActiveRealTimeSourceFabrics;

    for (String aaSourceFabric: activeActiveRealTimeSourceFabrics) {
      if (!childDataCenterKafkaUrlMap.containsKey(aaSourceFabric)) {
        throw new VeniceException(String.format("No Kafka URL found for A/A source fabric '%s'", aaSourceFabric));
      }
    }

    this.activeActiveRealTimeSourceKafkaURLs = activeActiveRealTimeSourceFabrics.stream()
        .map(childDataCenterKafkaUrlMap::get)
        .collect(Collectors.collectingAndThen(Collectors.toList(), Collections::unmodifiableList));

    this.nativeReplicationSourceFabric = props.getString(NATIVE_REPLICATION_SOURCE_FABRIC, "");

    this.parentControllerWaitingTimeForConsumptionMs =
        props.getInt(PARENT_CONTROLLER_WAITING_TIME_FOR_CONSUMPTION_MS, 150 * Time.MS_PER_SECOND);
    this.batchJobHeartbeatStoreCluster = props.getString(
        BatchJobHeartbeatConfigs.HEARTBEAT_STORE_CLUSTER_CONFIG.getConfigName(),
        BatchJobHeartbeatConfigs.HEARTBEAT_STORE_CLUSTER_CONFIG.getDefaultValue());
    this.batchJobHeartbeatEnabled = props.getBoolean(
        BatchJobHeartbeatConfigs.HEARTBEAT_ENABLED_CONFIG.getConfigName(),
        BatchJobHeartbeatConfigs.HEARTBEAT_ENABLED_CONFIG.getDefaultValue());
    this.batchJobHeartbeatTimeout = Duration.ofMillis(
        props.getLong(
            BatchJobHeartbeatConfigs.HEARTBEAT_CONTROLLER_TIMEOUT_CONFIG.getConfigName(),
            BatchJobHeartbeatConfigs.HEARTBEAT_CONTROLLER_TIMEOUT_CONFIG.getDefaultValue()));
    this.batchJobHeartbeatInitialBufferTime = Duration.ofMillis(
        props.getLong(
            BatchJobHeartbeatConfigs.HEARTBEAT_CONTROLLER_INITIAL_DELAY_CONFIG.getConfigName(),
            BatchJobHeartbeatConfigs.HEARTBEAT_CONTROLLER_INITIAL_DELAY_CONFIG.getDefaultValue()));
    this.adminConsumptionCycleTimeoutMs =
        props.getLong(ADMIN_CONSUMPTION_CYCLE_TIMEOUT_MS, TimeUnit.MINUTES.toMillis(30));
    // Use multiple workers so a bad message for one store does not block admin consumption for other stores.
    this.adminConsumptionMaxWorkerThreadPoolSize = props.getInt(ADMIN_CONSUMPTION_MAX_WORKER_THREAD_POOL_SIZE, 3);
    this.storageEngineOverheadRatio = props.getDouble(STORAGE_ENGINE_OVERHEAD_RATIO, 0.85d);

    // The default retention will allow Kafka remove as much data as possible.
    this.deprecatedJobTopicRetentionMs = props.getLong(DEPRECATED_TOPIC_RETENTION_MS, TimeUnit.SECONDS.toMillis(15));
    this.deprecatedRealTimeTopicRetentionMs =
        props.getLong(DEPRECATED_REAL_TIME_TOPIC_RETENTION_MS, TimeUnit.DAYS.toMillis(1));
    if (this.deprecatedRealTimeTopicRetentionMs <= 0
        || this.deprecatedRealTimeTopicRetentionMs >= DEFAULT_TOPIC_RETENTION_POLICY_MS) {
      throw new VeniceException(
          "Config: " + DEPRECATED_REAL_TIME_TOPIC_RETENTION_MS + " must be positive and less than "
              + DEFAULT_TOPIC_RETENTION_POLICY_MS + " ms");
    }
    this.deprecatedJobTopicMaxRetentionMs =
        props.getLong(DEPRECATED_TOPIC_MAX_RETENTION_MS, TimeUnit.SECONDS.toMillis(60)); // 1 min
    if (this.deprecatedJobTopicMaxRetentionMs < this.deprecatedJobTopicRetentionMs) {
      throw new VeniceException(
          "Config: " + DEPRECATED_TOPIC_MAX_RETENTION_MS + " with value: " + this.deprecatedJobTopicMaxRetentionMs
              + " should be larger than config: " + DEPRECATED_TOPIC_RETENTION_MS + " with value: "
              + this.deprecatedJobTopicRetentionMs);
    }

    this.fatalDataValidationFailureRetentionMs =
        props.getLong(FATAL_DATA_VALIDATION_FAILURE_TOPIC_RETENTION_MS, TimeUnit.DAYS.toMillis(2));
    // 30 seconds
    this.topicCleanupSleepIntervalBetweenTopicListFetchMs =
        props.getLong(TOPIC_CLEANUP_SLEEP_INTERVAL_BETWEEN_TOPIC_LIST_FETCH_MS, TimeUnit.SECONDS.toMillis(30));
    this.topicCleanupDelayFactor = props.getInt(TOPIC_CLEANUP_DELAY_FACTOR, 20); // thisFactor *
                                                                                 // topicCleanupSleepIntervalBetweenTopicListFetchMs
                                                                                 // = delayBeforeTopicDeletion
    this.topicCleanupMaxOrphanRTTopicsPerCycle = props.getInt(TOPIC_CLEANUP_MAX_ORPHAN_RT_TOPICS_PER_CYCLE, 10);
    if (topicCleanupMaxOrphanRTTopicsPerCycle <= 0) {
      throw new VeniceException(TOPIC_CLEANUP_MAX_ORPHAN_RT_TOPICS_PER_CYCLE + " must be positive");
    }
    this.orphanTopicMarkerEnabled = props.getBoolean(CONTROLLER_ORPHAN_TOPIC_MARKER_ENABLED, false);
    this.parentOrphanTopicMarkerEnabled = props.getBoolean(CONTROLLER_PARENT_ORPHAN_TOPIC_MARKER_ENABLED, false);
    this.orphanTopicMarkerIntervalMs =
        props.getLong(CONTROLLER_ORPHAN_TOPIC_MARKER_INTERVAL_MS, TimeUnit.MINUTES.toMillis(5));
    if (orphanTopicMarkerIntervalMs <= 0) {
      throw new ConfigurationException(
          CONTROLLER_ORPHAN_TOPIC_MARKER_INTERVAL_MS + " must be positive, got " + orphanTopicMarkerIntervalMs);
    }

    this.disabledReplicaEnablerServiceIntervalMs =
        props.getLong(CONTROLLER_DISABLED_REPLICA_ENABLER_INTERVAL_MS, TimeUnit.HOURS.toMillis(16));
    this.topicManagerMetadataFetcherConsumerPoolSize = props.getInt(
        PUBSUB_TOPIC_MANAGER_METADATA_FETCHER_CONSUMER_POOL_SIZE,
        PUBSUB_TOPIC_MANAGER_METADATA_FETCHER_CONSUMER_POOL_SIZE_DEFAULT_VALUE);
    this.topicManagerMetadataFetcherThreadPoolSize = props
        .getInt(PUBSUB_TOPIC_MANAGER_METADATA_FETCHER_THREAD_POOL_SIZE, topicManagerMetadataFetcherConsumerPoolSize);

    this.minNumberOfUnusedKafkaTopicsToPreserve = props.getInt(MIN_NUMBER_OF_UNUSED_KAFKA_TOPICS_TO_PRESERVE, 0);
    this.minNumberOfStoreVersionsToPreserve = props.getInt(MIN_NUMBER_OF_STORE_VERSIONS_TO_PRESERVE, 2);
    if (minNumberOfStoreVersionsToPreserve < 1) {
      throw new VeniceException(
          "The minimal acceptable value for '" + MIN_NUMBER_OF_STORE_VERSIONS_TO_PRESERVE + "' is 1.");
    }
    // By default, keep 0 errored topics per store in parent controller
    this.parentControllerMaxErroredTopicNumToKeep = props.getInt(PARENT_CONTROLLER_MAX_ERRORED_TOPIC_NUM_TO_KEEP, 0);

    this.pushJobStatusStoreClusterName = props.getString(PUSH_JOB_STATUS_STORE_CLUSTER_NAME, "");

    this.parentControllerMetadataStoreClusterName = props.getString(PARENT_CONTROLLER_METADATA_STORE_CLUSTER_NAME, "");
    this.participantMessageStoreEnabled = props.getBoolean(PARTICIPANT_MESSAGE_STORE_ENABLED, true);
    this.adminHelixMessagingChannelEnabled = props.getBoolean(ADMIN_HELIX_MESSAGING_CHANNEL_ENABLED, false);
    if (!adminHelixMessagingChannelEnabled && !participantMessageStoreEnabled) {
      throw new VeniceException(
          "Cannot perform kill push job if both " + ADMIN_HELIX_MESSAGING_CHANNEL_ENABLED + " and "
              + PARTICIPANT_MESSAGE_STORE_ENABLED + " are set to false");
    }
    this.systemSchemaClusterName = props.getString(CONTROLLER_SYSTEM_SCHEMA_CLUSTER_NAME, "");
    this.earlyDeleteBackUpEnabled = props.getBoolean(CONTROLLER_EARLY_DELETE_BACKUP_ENABLED, true);
    this.isControllerClusterLeaderHAAS = props.getBoolean(CONTROLLER_CLUSTER_LEADER_HAAS, false);
    this.isVeniceClusterLeaderHAAS = props.getBoolean(VENICE_STORAGE_CLUSTER_LEADER_HAAS, false);
    this.controllerHAASSuperClusterName = props.getString(CONTROLLER_HAAS_SUPER_CLUSTER_NAME, "");
    if ((isControllerClusterLeaderHAAS || isVeniceClusterLeaderHAAS) && controllerHAASSuperClusterName.isEmpty()) {
      throw new VeniceException(
          CONTROLLER_HAAS_SUPER_CLUSTER_NAME + " is required for " + CONTROLLER_CLUSTER_LEADER_HAAS + " or "
              + VENICE_STORAGE_CLUSTER_LEADER_HAAS + " to be set to true");
    }
    this.errorPartitionAutoResetLimit = props.getInt(ERROR_PARTITION_AUTO_RESET_LIMIT, 1);
    this.errorPartitionProcessingCycleDelay =
        props.getLong(ERROR_PARTITION_PROCESSING_CYCLE_DELAY, 5 * Time.MS_PER_MINUTE);
    this.backupVersionCleanupSleepMs =
        props.getLong(CONTROLLER_BACKUP_VERSION_DELETION_SLEEP_MS, TimeUnit.MINUTES.toMillis(5));
    this.backupVersionDefaultRetentionMs =
        props.getLong(CONTROLLER_BACKUP_VERSION_DEFAULT_RETENTION_MS, TimeUnit.DAYS.toMillis(7)); // 1 week
    this.backupVersionMinCleanupDelayMs = props.getLong(CONTROLLER_BACKUP_VERSION_MIN_CLEANUP_DELAY_MS, 0);
    this.rolledBackVersionRetentionMs =
        props.getLong(CONTROLLER_ROLLED_BACK_VERSION_RETENTION_MS, TimeUnit.HOURS.toMillis(24));
    this.backupVersionRetentionBasedCleanupEnabled =
        props.getBoolean(CONTROLLER_BACKUP_VERSION_RETENTION_BASED_CLEANUP_ENABLED, true);
    this.backupVersionMetadataFetchBasedCleanupEnabled =
        props.getBoolean(CONTROLLER_BACKUP_VERSION_METADATA_FETCH_BASED_CLEANUP_ENABLED, true);
    // By default, allow both secure and insecure routes
    this.enforceSSLOnly = props.getBoolean(CONTROLLER_ENFORCE_SSL, false);
    this.terminalStateTopicCheckerDelayMs =
        props.getLong(TERMINAL_STATE_TOPIC_CHECK_DELAY_MS, TimeUnit.MINUTES.toMillis(10));
    this.disableParentTopicTruncationUponCompletion =
        props.getBoolean(CONTROLLER_DISABLE_PARENT_TOPIC_TRUNCATION_UPON_COMPLETION, false);
    this.zkSharedMetaSystemSchemaStoreAutoCreationEnabled =
        props.getBoolean(CONTROLLER_ZK_SHARED_META_SYSTEM_SCHEMA_STORE_AUTO_CREATION_ENABLED, true);
    this.pushStatusStoreHeartbeatExpirationTimeInSeconds = props.getLong(
        PUSH_STATUS_STORE_HEARTBEAT_EXPIRATION_TIME_IN_SECONDS,
        DEFAULT_PUSH_STATUS_STORE_HEARTBEAT_EXPIRATION_TIME_IN_SECONDS);
    this.isDaVinciPushStatusStoreEnabled = props.getBoolean(PUSH_STATUS_STORE_ENABLED, true);
    this.daVinciPushStatusScanEnabled =
        props.getBoolean(DAVINCI_PUSH_STATUS_SCAN_ENABLED, true) && isDaVinciPushStatusStoreEnabled;
    this.daVinciPushStatusScanIntervalInSeconds = props.getInt(DAVINCI_PUSH_STATUS_SCAN_INTERVAL_IN_SECONDS, 30);
    this.daVinciPushStatusScanThreadNumber = props.getInt(DAVINCI_PUSH_STATUS_SCAN_THREAD_NUMBER, 4);
    this.daVinciPushStatusScanNoReportRetryMaxAttempt =
        props.getInt(DAVINCI_PUSH_STATUS_SCAN_NO_REPORT_RETRY_MAX_ATTEMPTS, 6);
    this.daVinciPushStatusScanMaxOfflineInstanceCount =
        props.getInt(DAVINCI_PUSH_STATUS_SCAN_MAX_OFFLINE_INSTANCE_COUNT, 10);
    this.daVinciPushStatusScanMaxOfflineInstanceRatio =
        props.getDouble(DAVINCI_PUSH_STATUS_SCAN_MAX_OFFLINE_INSTANCE_RATIO, 0.05d);

    this.zkSharedDaVinciPushStatusSystemSchemaStoreAutoCreationEnabled =
        props.getBoolean(CONTROLLER_ZK_SHARED_DAVINCI_PUSH_STATUS_SYSTEM_SCHEMA_STORE_AUTO_CREATION_ENABLED, true);
    this.systemStoreAclSynchronizationDelayMs =
        props.getLong(CONTROLLER_SYSTEM_STORE_ACL_SYNCHRONIZATION_DELAY_MS, TimeUnit.HOURS.toMillis(1));
    this.regionName = RegionUtils.getLocalRegionName(props, parent);
    LOGGER.info("Final region name for this node: {}", this.regionName);
    this.disabledRoutes = parseControllerRoutes(props, CONTROLLER_DISABLED_ROUTES, Collections.emptyList());
    this.adminTopicRemoteConsumptionEnabled = !this.parent && this.multiRegion;
    if (adminTopicRemoteConsumptionEnabled && childDataCenterKafkaUrlMap.isEmpty()) {
      throw new VeniceException("Admin topic remote consumption is enabled but Kafka url map is empty");
    }
    this.adminTopicSourceRegion = props.getString(ADMIN_TOPIC_SOURCE_REGION, "");
    this.aggregateRealTimeSourceRegion = props.getString(AGGREGATE_REAL_TIME_SOURCE_REGION, "");
    this.isAutoMaterializeMetaSystemStoreEnabled =
        props.getBoolean(CONTROLLER_AUTO_MATERIALIZE_META_SYSTEM_STORE, false);
    this.isAutoMaterializeDaVinciPushStatusSystemStoreEnabled =
        props.getBoolean(CONTROLLER_AUTO_MATERIALIZE_DAVINCI_PUSH_STATUS_SYSTEM_STORE, false);
    this.usePushStatusStoreForIncrementalPushStatusReads =
        props.getBoolean(USE_PUSH_STATUS_STORE_FOR_INCREMENTAL_PUSH, true);
    this.metaStoreWriterCloseTimeoutInMS = props.getLong(META_STORE_WRITER_CLOSE_TIMEOUT_MS, 300000L);
    this.metaStoreWriterCloseConcurrency = props.getInt(META_STORE_WRITER_CLOSE_CONCURRENCY, -1);
    this.emergencySourceRegion = props.getString(EMERGENCY_SOURCE_REGION, "");
    this.allowClusterWipe = props.getBoolean(ALLOW_CLUSTER_WIPE, false);
    this.concurrentInitRoutinesEnabled = props.getBoolean(CONCURRENT_INIT_ROUTINES_ENABLED, false);
    this.controllerClusterHelixCloudEnabled = props.getBoolean(CONTROLLER_CLUSTER_HELIX_CLOUD_ENABLED, false);
    this.storageClusterHelixCloudEnabled = props.getBoolean(CONTROLLER_STORAGE_CLUSTER_HELIX_CLOUD_ENABLED, false);

    if (controllerClusterHelixCloudEnabled || storageClusterHelixCloudEnabled) {
      CloudProvider helixCloudProvider;
      String controllerCloudProvider = props.getString(CONTROLLER_HELIX_CLOUD_PROVIDER).toUpperCase();
      try {
        helixCloudProvider = CloudProvider.valueOf(controllerCloudProvider);
      } catch (IllegalArgumentException e) {
        throw new VeniceException(
            "Invalid Helix cloud provider: " + controllerCloudProvider + ". Must be one of: "
                + Arrays.toString(CloudProvider.values()));
      }

      String helixCloudInfoProcessorPackage = props.getString(CONTROLLER_HELIX_CLOUD_INFO_PROCESSOR_PACKAGE, "");
      String helixCloudInfoProcessorName = props.getString(CONTROLLER_HELIX_CLOUD_INFO_PROCESSOR_NAME, "");

      List<String> helixCloudInfoSources;
      if (props.getString(CONTROLLER_HELIX_CLOUD_INFO_SOURCES, "").isEmpty()) {
        helixCloudInfoSources = Collections.emptyList();
      } else {
        helixCloudInfoSources = props.getList(CONTROLLER_HELIX_CLOUD_INFO_SOURCES);
      }

      helixCloudConfig = HelixUtils.getCloudConfig(
          helixCloudProvider,
          helixCloudInfoSources,
          helixCloudInfoProcessorPackage,
          helixCloudInfoProcessorName);
    } else {
      helixCloudConfig = null;
    }

    this.controllerHelixParticipantDeregistrationTimeoutMs =
        props.getLong(CONTROLLER_HELIX_PARTICIPANT_DEREGISTRATION_TIMEOUT_MS, TimeUnit.MINUTES.toMillis(10));
    this.controllerStandbyToLeaderTransitionTimeoutMs =
        props.getLong(CONTROLLER_STANDBY_TO_LEADER_TRANSITION_TIMEOUT_MS, TimeUnit.MINUTES.toMillis(10));
    this.pushStatusLoadThreadCount = props.getInt(CONTROLLER_PUSH_STATUS_LOAD_THREAD_COUNT, 1);
    this.helixRestCustomizedHealthUrl = props.getString(CONTROLLER_HELIX_REST_CUSTOMIZED_HEALTH_URL, "");

    this.serverHelixClusterTopologyAware = props.getBoolean(CONTROLLER_HELIX_SERVER_CLUSTER_TOPOLOGY_AWARE, false);
    this.serverHelixClusterTopology = props.getString(CONTROLLER_HELIX_SERVER_CLUSTER_TOPOLOGY, (String) null);
    this.serverHelixClusterFaultZoneType =
        props.getString(CONTROLLER_HELIX_SERVER_CLUSTER_FAULT_ZONE_TYPE, (String) null);
    validateServerHelixClusterTopologyAwareConfigs(
        serverHelixClusterTopologyAware,
        serverHelixClusterTopology,
        serverHelixClusterFaultZoneType);

    this.unregisterMetricForDeletedStoreEnabled = props.getBoolean(UNREGISTER_METRIC_FOR_DELETED_STORE_ENABLED, false);
    this.identityParserClassName = props.getString(IDENTITY_PARSER_CLASS, DefaultIdentityParser.class.getName());
    this.storeGraveyardCleanupEnabled = props.getBoolean(CONTROLLER_STORE_GRAVEYARD_CLEANUP_ENABLED, false);
    this.storeGraveyardCleanupDelayMinutes = props.getInt(CONTROLLER_STORE_GRAVEYARD_CLEANUP_DELAY_MINUTES, 0);
    this.storeGraveyardCleanupSleepIntervalBetweenListFetchMinutes =
        props.getInt(CONTROLLER_STORE_GRAVEYARD_CLEANUP_SLEEP_INTERVAL_BETWEEN_LIST_FETCH_MINUTES, 15);
    this.storeRecreationAfterDeletionTimeWindowSeconds =
        props.getInt(CONTROLLER_STORE_RECREATION_AFTER_DELETION_TIME_WINDOW_SECONDS, 21600);
    this.parentSystemStoreRepairServiceEnabled =
        props.getBoolean(CONTROLLER_PARENT_SYSTEM_STORE_REPAIR_SERVICE_ENABLED, false);
    this.parentSystemStoreRepairCheckIntervalSeconds =
        props.getInt(CONTROLLER_PARENT_SYSTEM_STORE_REPAIR_CHECK_INTERVAL_SECONDS, 1800);
    this.parentSystemStoreHeartbeatCheckWaitTimeSeconds =
        props.getInt(CONTROLLER_PARENT_SYSTEM_STORE_HEARTBEAT_CHECK_WAIT_TIME_SECONDS, 600);
    this.parentSystemStoreVersionRefreshThresholdInDays =
        props.getInt(CONTROLLER_PARENT_SYSTEM_STORE_VERSION_REFRESH_THRESHOLD_IN_DAYS, 30);
    this.systemStoreRepairMaxPerRound = props.getInt(CONTROLLER_PARENT_SYSTEM_STORE_REPAIR_MAX_PER_ROUND, 50);
    this.systemStoreHealthCheckOverrideClassName =
        props.getString(CONTROLLER_PARENT_SYSTEM_STORE_HEALTH_CHECK_OVERRIDE_CLASS_NAME, "");
    this.clusterDiscoveryD2ServiceName =
        props.getString(CLUSTER_DISCOVERY_D2_SERVICE, ClientConfig.DEFAULT_CLUSTER_DISCOVERY_D2_SERVICE_NAME);
    this.parentExternalSupersetSchemaGenerationEnabled =
        props.getBoolean(CONTROLLER_PARENT_EXTERNAL_SUPERSET_SCHEMA_GENERATION_ENABLED, false);
    this.systemSchemaInitializationAtStartTimeEnabled =
        props.getBoolean(SYSTEM_SCHEMA_INITIALIZATION_AT_START_TIME_ENABLED, false);
    this.stateProtocolSchemaStartupRegistrationEnabled =
        props.getBoolean(CONTROLLER_STATE_PROTOCOL_SCHEMA_STARTUP_REGISTRATION_ENABLED, false);
    this.isKMERegistrationFromMessageHeaderEnabled =
        props.getBoolean(KME_REGISTRATION_FROM_MESSAGE_HEADER_ENABLED, false);
    this.producerTimestampFallbackEnabled = props.getBoolean(PUBSUB_PRODUCER_TIMESTAMP_FALLBACK_ENABLED, true);
    this.enableDisabledReplicaEnabled = props.getBoolean(CONTROLLER_ENABLE_DISABLED_REPLICA_ENABLED, false);

    this.unusedValueSchemaCleanupServiceEnabled =
        props.getBoolean(CONTROLLER_UNUSED_VALUE_SCHEMA_CLEANUP_ENABLED, false);
    this.unusedSchemaCleanupIntervalSeconds = props.getInt(CONTROLLER_UNUSED_SCHEMA_CLEANUP_INTERVAL_SECONDS, 36000);
    this.minSchemaCountToKeep = props.getInt(CONTROLLER_MIN_SCHEMA_COUNT_TO_KEEP, 20);
    this.useDaVinciSpecificExecutionStatusForError =
        props.getBoolean(USE_DA_VINCI_SPECIFIC_EXECUTION_STATUS_FOR_ERROR, true);
    this.pubSubClientsFactory = new PubSubClientsFactory(props);
    this.pubSubPositionTypeRegistry = PubSubPositionTypeRegistry.fromPropertiesOrDefault(props);
    this.pubSubPositionDeserializer = new PubSubPositionDeserializer(pubSubPositionTypeRegistry);
    this.sourceOfTruthAdminAdapterFactory = PubSubClientsFactory.createSourceOfTruthAdminFactory(props);
    this.danglingTopicCleanupIntervalSeconds = props.getLong(CONTROLLER_DANGLING_TOPIC_CLEAN_UP_INTERVAL_SECOND, -1);
    this.danglingTopicOccurrenceThresholdForCleanup =
        props.getInt(CONTROLLER_DANGLING_TOPIC_OCCURRENCE_THRESHOLD_FOR_CLEANUP, 3);
    this.serviceDiscoveryRegistrationRetryMS =
        props.getLong(SERVICE_DISCOVERY_REGISTRATION_RETRY_MS, 30L * Time.MS_PER_SECOND);
    this.pushJobUserErrorCheckpoints = parsePushJobUserErrorCheckpoints(props);

    this.isLogCompactionEnabled = props.getBoolean(LOG_COMPACTION_ENABLED, false);
    this.isLogCompactionSchedulingEnabled = props.getBoolean(LOG_COMPACTION_SCHEDULING_ENABLED, false);
    this.isLogCompactionPreserveBackupVersionEnabled =
        props.getBoolean(LOG_COMPACTION_PRESERVE_BACKUP_VERSION_ENABLED, false);
    this.logCompactionBackupStrategy = BackupStrategy
        .fromInt(props.getInt(LOG_COMPACTION_BACKUP_STRATEGY, BackupStrategy.KEEP_MIN_VERSIONS.getValue()));
    if (this.isLogCompactionEnabled) {
      try {
        this.repushOrchestratorClassName = props.getString(REPUSH_ORCHESTRATOR_CLASS_NAME);
        if (props.containsKey(REPUSH_CANDIDATE_FILTER_CLASS_NAMES)) {
          this.repushCandidateFilterClassNames = new HashSet<>(props.getList(REPUSH_CANDIDATE_FILTER_CLASS_NAMES));
        } else {
          this.repushCandidateFilterClassNames = Collections.emptySet();
        }
        if (props.containsKey(REPUSH_CANDIDATE_TRIGGER_CLASS_NAMES)) {
          this.repushCandidateTriggerClassNames = new HashSet<>(props.getList(REPUSH_CANDIDATE_TRIGGER_CLASS_NAMES));
        } else {
          this.repushCandidateTriggerClassNames = Collections.emptySet();
        }
      } catch (Exception e) {
        throw new VeniceException(
            "Log compaction enabled but missing controller.repush.orchestrator.class.name config value. Unable to set up log compaction service",
            e);
      }
    }
    this.repushOrchestratorConfigs = props.clipAndFilterNamespace(CONTROLLER_REPUSH_PREFIX);
    this.logCompactionThreadCount = props.getInt(LOG_COMPACTION_THREAD_COUNT, 1);
    this.logCompactionIntervalMS = props.getLong(LOG_COMPACTION_INTERVAL_MS, TimeUnit.HOURS.toMillis(1));
    this.logCompactionVersionStalenessThresholdMS = props.getLong(
        LOG_COMPACTION_VERSION_STALENESS_THRESHOLD_MS,
        props.getLong(LOG_COMPACTION_THRESHOLD_MS, TimeUnit.HOURS.toMillis(24)));
    this.logCompactionBatchVersionStalenessThresholdMS =
        props.getLong(LOG_COMPACTION_BATCH_VERSION_STALENESS_THRESHOLD_MS, -1);
    this.logCompactionDuplicateKeyThreshold = props.getLong(LOG_COMPACTION_DUPLICATE_KEY_THRESHOLD, 0);

    this.isDeadStoreEndpointEnabled = props.getBoolean(ConfigKeys.CONTROLLER_DEAD_STORE_ENDPOINT_ENABLED, false);
    this.deadStoreStatsClassName = props.getString(ConfigKeys.CONTROLLER_DEAD_STORE_STATS_CLASS_NAME, "");
    this.isPreFetchDeadStoreStatsEnabled =
        props.getBoolean(ConfigKeys.CONTROLLER_DEAD_STORE_STATS_PRE_FETCH_ENABLED, false);
    this.deadStoreStatsPreFetchIntervalInMs =
        props.getLong(ConfigKeys.CONTROLLER_DEAD_STORE_STATS_PRE_FETCH_INTERVAL_MS, 24 * 60 * 60 * 1000);
    this.deadStoreStatsConfigs = props.clipAndFilterNamespace(ConfigKeys.CONTROLLER_DEAD_STORE_STATS_PREFIX);

    this.isRealTimeTopicVersioningEnabled = props.getBoolean(
        ConfigKeys.CONTROLLER_ENABLE_REAL_TIME_TOPIC_VERSIONING,
        DEFAULT_CONTROLLER_ENABLE_REAL_TIME_TOPIC_VERSIONING);
    this.isHybridStorePartitionCountUpdateEnabled =
        props.getBoolean(ConfigKeys.CONTROLLER_ENABLE_HYBRID_STORE_PARTITION_COUNT_UPDATE, false);

    this.isProtocolVersionAutoDetectionServiceEnabled =
        props.getBoolean(CONTROLLER_PROTOCOL_VERSION_AUTO_DETECTION_SERVICE_ENABLED, true);
    this.protocolVersionAutoDetectionSleepMS =
        props.getLong(CONTROLLER_PROTOCOL_VERSION_AUTO_DETECTION_SLEEP_MS, TimeUnit.MINUTES.toMillis(10));

    this.isDarkCluster = props.getBoolean(IS_DARK_CLUSTER, false);

    int helixRebalancePreferenceEvenness = props.getInt(CONTROLLER_HELIX_REBALANCE_PREFERENCE_EVENNESS, 10);
    int helixRebalancePreferenceLessMovement = props.getInt(CONTROLLER_HELIX_REBALANCE_PREFERENCE_LESS_MOVEMENT, 1);
    int helixRebalancePreferenceForceBaselineConverge =
        props.getInt(CONTROLLER_HELIX_REBALANCE_PREFERENCE_FORCE_BASELINE_CONVERGE, 0);
    validateHelixRebalancePreferences(
        helixRebalancePreferenceEvenness,
        helixRebalancePreferenceLessMovement,
        helixRebalancePreferenceForceBaselineConverge);

    helixGlobalRebalancePreference = new HashMap<>();
    helixGlobalRebalancePreference
        .put(ClusterConfig.GlobalRebalancePreferenceKey.EVENNESS, helixRebalancePreferenceEvenness);
    helixGlobalRebalancePreference
        .put(ClusterConfig.GlobalRebalancePreferenceKey.LESS_MOVEMENT, helixRebalancePreferenceLessMovement);
    helixGlobalRebalancePreference.put(
        ClusterConfig.GlobalRebalancePreferenceKey.FORCE_BASELINE_CONVERGE,
        helixRebalancePreferenceForceBaselineConverge);

    int helixInstanceCapacity = props.getInt(CONTROLLER_HELIX_INSTANCE_CAPACITY, 10000);
    int helixResourceCapacityWeight = props.getInt(CONTROLLER_HELIX_RESOURCE_CAPACITY_WEIGHT, 100);
    validateHelixCapacities(helixInstanceCapacity, helixResourceCapacityWeight);

    helixCapacityConfig = new HelixCapacityConfig(
        Collections.singletonList(CONTROLLER_DEFAULT_HELIX_RESOURCE_CAPACITY_KEY),
        Collections.singletonMap(CONTROLLER_DEFAULT_HELIX_RESOURCE_CAPACITY_KEY, helixInstanceCapacity),
        Collections.singletonMap(CONTROLLER_DEFAULT_HELIX_RESOURCE_CAPACITY_KEY, helixResourceCapacityWeight));

    this.deferredVersionSwapSleepMs =
        props.getLong(CONTROLLER_DEFERRED_VERSION_SWAP_SLEEP_MS, TimeUnit.MINUTES.toMillis(1));
    this.deferredVersionSwapServiceEnabled = props.getBoolean(CONTROLLER_DEFERRED_VERSION_SWAP_SERVICE_ENABLED, false);
    this.skipDeferredVersionSwapForDVCEnabled = props.getBoolean(SKIP_DEFERRED_VERSION_SWAP_FOR_DVC_ENABLED, true);
    this.logContext = new LogContext.Builder().setRegionName(regionName)
        .setInstanceName(Utils.getHelixNodeIdentifier(adminHostname, adminPort))
        .setComponentName(VeniceComponent.CONTROLLER.name())
        .build();
    this.deferredVersionSwapBufferTime = props.getDouble(DEFERRED_VERSION_SWAP_BUFFER_TIME, 1.1);
    this.deferredVersionSwapRegionRollforwardOrder =
        props.getString(DEFERRED_VERSION_SWAP_REGION_ROLL_FORWARD_ORDER, "");
    this.deferredVersionSwapThreadPoolSize = props.getInt(DEFERRED_VERSION_SWAP_THREAD_POOL_SIZE, 1);
    this.isDeferredVersionSwapForEmptyPushEnabled =
        props.getBoolean(DEFERRED_VERSION_SWAP_FOR_EMPTY_PUSH_ENABLED, false);

    this.isMultiTaskSchedulerServiceEnabled = props.getBoolean(ConfigKeys.MULTITASK_SCHEDULER_SERVICE_ENABLED, false);
    this.storeMigrationThreadPoolSize = props.getInt(ConfigKeys.STORE_MIGRATION_THREAD_POOL_SIZE, 1);
    this.storeMigrationMaxRetryAttempts = props.getInt(ConfigKeys.STORE_MIGRATION_MAX_RETRY_ATTEMPTS, 3);
    this.storeMigrationTaskIntervalInSeconds =
        props.getInt(ConfigKeys.STORE_MIGRATION_TASK_SCHEDULING_INTERVAL_SECONDS, 60);

    this.storeChangeNotifierThreadPoolSize = props.getInt(ConfigKeys.STORE_CHANGE_NOTIFIER_THREAD_POOL_SIZE, 1);
    if (props.getString(ConfigKeys.STORE_MIGRATION_FABRIC_LIST, "").isEmpty()) {
      this.storeMigrationFabricList = Collections.emptyList();
    } else {
      this.storeMigrationFabricList = props.getList(ConfigKeys.STORE_MIGRATION_FABRIC_LIST);
    }
    this.backupVersionReplicaReductionEnabled =
        props.getBoolean(CONTROLLER_BACKUP_VERSION_REPLICA_REDUCTION_ENABLED, false);
    this.useMultiRegionRealTimeTopicSwitcher =
        props.getBoolean(ConfigKeys.CONTROLLER_USE_MULTI_REGION_REAL_TIME_TOPIC_SWITCHER_ENABLED, false);
    this.versionSwapBroadcastTimeoutSeconds = props
        .getInt(CONTROLLER_VERSION_SWAP_BROADCAST_TIMEOUT_SECONDS, DEFAULT_VERSION_SWAP_BROADCAST_TIMEOUT_IN_SECONDS);
    if (versionSwapBroadcastTimeoutSeconds <= 0) {
      throw new ConfigurationException(CONTROLLER_VERSION_SWAP_BROADCAST_TIMEOUT_SECONDS + " must be greater than 0.");
    }
    this.isAdminOperationSystemStoreEnabled =
        props.getBoolean(ConfigKeys.CONTROLLER_ADMIN_OPERATION_SYSTEM_STORE_ENABLED, false);

    this.degradedModeAutoRecoveryEnabled = props.getBoolean(ConfigKeys.DEGRADED_MODE_AUTO_RECOVERY_ENABLED, false);
    this.degradedModeRecoveryThreadPoolSize = props.getInt(ConfigKeys.DEGRADED_MODE_RECOVERY_THREAD_POOL_SIZE, 5);

    this.userStoreVersionRetentionCount =
        props.getInt(USER_STORE_VERSION_RETENTION_COUNT, DEFAULT_USER_STORE_VERSION_RETENTION_COUNT);
    this.systemStoreVersionRetentionCount =
        props.getInt(SYSTEM_STORE_VERSION_RETENTION_COUNT, DEFAULT_SYSTEM_STORE_VERSION_RETENTION_COUNT);

    // Alternative PubSub backend configs
    boolean enableAll = props.getBoolean(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_ALL, false);
    EnumMap<AlternativePubSubBackendTopic, Boolean> flags = new EnumMap<>(AlternativePubSubBackendTopic.class);
    for (AlternativePubSubBackendTopic topic: AlternativePubSubBackendTopic.values()) {
      flags.put(topic, props.getBoolean(topic.configKey, enableAll));
    }
    this.alternativePubSubBackendEnabled = flags;
    this.alternativeBackendExclusionList =
        parseStoreNameSet(props.getString(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_EXCLUSION_LIST, ""));
    this.alternativeBackendInclusionList =
        parseStoreNameSet(props.getString(CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_INCLUSION_LIST, ""));

    this.logClusterConfig();
  }

  /**
   * Parses a comma-separated store-name list into an immutable set, trimming whitespace around each entry and
   * dropping empty values so leading/trailing whitespace or stray commas do not cause silent match failures.
   */
  private static Set<String> parseStoreNameSet(String csv) {
    if (csv == null || csv.isEmpty()) {
      return Collections.emptySet();
    }
    Set<String> result = new HashSet<>();
    for (String entry: csv.split(",")) {
      String trimmed = entry.trim();
      if (!trimmed.isEmpty()) {
        result.add(trimmed);
      }
    }
    return result.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(result);
  }

  private void logClusterConfig() {

    // Header
    LOGGER.info("VeniceControllerClusterConfig[{}]:", clusterName);

    // Repush
    LOGGER.info("\trepushOrchestratorClassName: {}", repushOrchestratorClassName);
    LOGGER.info("\trepushCandidateFilterClassNames: {}", repushCandidateFilterClassNames);
    LOGGER.info("\trepushCandidateTriggerClassNames: {}", repushCandidateTriggerClassNames);

    // Log compaction
    LOGGER.info("\tisLogCompactionEnabled: {}", isLogCompactionEnabled);
    LOGGER.info("\tisLogCompactionSchedulingEnabled: {}", isLogCompactionSchedulingEnabled);
    LOGGER.info("\tisLogCompactionPreserveBackupVersionEnabled: {}", isLogCompactionPreserveBackupVersionEnabled);
    LOGGER.info("\tlogCompactionBackupStrategy: {}", logCompactionBackupStrategy);
    LOGGER.info("\tlogCompactionThreadCount: {}", logCompactionThreadCount);
    LOGGER.info("\tlogCompactionIntervalMS: {}", logCompactionIntervalMS);
    LOGGER.info("\tlogCompactionVersionStalenessThresholdMS: {}", logCompactionVersionStalenessThresholdMS);
    LOGGER.info("\tlogCompactionBatchVersionStalenessThresholdMS: {}", logCompactionBatchVersionStalenessThresholdMS);
    LOGGER.info("\tlogCompactionDuplicateKeyThreshold: {}", logCompactionDuplicateKeyThreshold);
  }

  /**
   * Whether to use the alternative pubsub backend for this store/topic combination. Resolves the
   * {@link AlternativePubSubBackendTopic} for the store + topic role, then applies the per-store overrides via
   * {@link #shouldUseAlternativePubSubBackend(String, AlternativePubSubBackendTopic)}.
   * Excluding a user store does not affect its system stores; each must be excluded independently.
   *
   * <p>For user store VTs, {@code isHybridStore} selects between {@link AlternativePubSubBackendTopic#BATCH_USER_STORE_VT}
   * and {@link AlternativePubSubBackendTopic#HYBRID_USER_STORE_VT}. It is ignored for RT topics and system stores.
   * Callers must derive {@code isHybridStore} from the store (e.g. {@code store.isHybrid()}), not from a freshly
   * constructed version whose hybrid config is not yet populated, otherwise a hybrid store's VT is misrouted to the
   * batch backend.
   */
  public boolean shouldUseAlternativePubSubBackend(String storeName, boolean isRealTime, boolean isHybridStore) {
    return shouldUseAlternativePubSubBackend(
        storeName,
        resolveAlternativePubSubBackendTopic(storeName, isRealTime, isHybridStore));
  }

  /**
   * Whether to use the alternative pubsub backend for an explicitly resolved {@link AlternativePubSubBackendTopic}.
   * Precedence: exclusion list (deny) &gt; inclusion list (force on) &gt; per-topic-type flag.
   */
  public boolean shouldUseAlternativePubSubBackend(String storeName, AlternativePubSubBackendTopic topicType) {
    if (alternativeBackendExclusionList.contains(storeName)) {
      return false;
    }
    if (alternativeBackendInclusionList.contains(storeName)) {
      return true;
    }
    return alternativePubSubBackendEnabled.get(topicType);
  }

  /**
   * Maps a store name + topic role to its {@link AlternativePubSubBackendTopic}. System stores are distinguished by
   * name first (each system store type has its own topic type); {@code isHybridStore} only affects user store VTs.
   * The switch is exhaustive over {@link VeniceSystemStoreType} so a newly added system store type fails fast here
   * instead of silently falling through to the user-store routing.
   */
  AlternativePubSubBackendTopic resolveAlternativePubSubBackendTopic(
      String storeName,
      boolean isRealTime,
      boolean isHybridStore) {
    // BATCH_JOB_HEARTBEAT_STORE is a non-per-user shared system store whose full name is its prefix, for which
    // VeniceSystemStoreType.getSystemStoreType() returns null; detect it explicitly here.
    VeniceSystemStoreType systemStoreType =
        VeniceSystemStoreType.BATCH_JOB_HEARTBEAT_STORE.getPrefix().equals(storeName)
            ? VeniceSystemStoreType.BATCH_JOB_HEARTBEAT_STORE
            : VeniceSystemStoreType.getSystemStoreType(storeName);
    if (systemStoreType != null) {
      switch (systemStoreType) {
        case META_STORE:
          return isRealTime ? AlternativePubSubBackendTopic.META_STORE_RT : AlternativePubSubBackendTopic.META_STORE_VT;
        case DAVINCI_PUSH_STATUS_STORE:
          return isRealTime
              ? AlternativePubSubBackendTopic.PUSH_STATUS_STORE_RT
              : AlternativePubSubBackendTopic.PUSH_STATUS_STORE_VT;
        case BATCH_JOB_HEARTBEAT_STORE:
          return isRealTime
              ? AlternativePubSubBackendTopic.BATCH_JOB_HEARTBEAT_STORE_RT
              : AlternativePubSubBackendTopic.BATCH_JOB_HEARTBEAT_STORE_VT;
        default:
          throw new IllegalStateException(
              "Unhandled system store type for alternative pubsub backend routing: " + systemStoreType);
      }
    }
    if (isRealTime) {
      return AlternativePubSubBackendTopic.HYBRID_USER_STORE_RT;
    }
    return isHybridStore
        ? AlternativePubSubBackendTopic.HYBRID_USER_STORE_VT
        : AlternativePubSubBackendTopic.BATCH_USER_STORE_VT;
  }

  public VeniceProperties getProps() {
    return props;
  }

  public String getClusterName() {
    return clusterName;
  }

  public final String getZkAddress() {
    return zkAddress;
  }

  private boolean doesControllerNeedsSslConfig() {
    final boolean controllerSslEnabled = props.getBoolean(CONTROLLER_SSL_ENABLED, DEFAULT_CONTROLLER_SSL_ENABLED);
    final boolean kafkaNeedsSsl = PubSubUtil.isPubSubSslProtocol(pubSubSecurityProtocol);

    return controllerSslEnabled || kafkaNeedsSsl;
  }

  public boolean isErrorLeaderReplicaFailOverEnabled() {
    return errorLeaderReplicaFailOverEnabled;
  }

  public int getDefaultReadQuotaPerRouter() {
    return defaultReadQuotaPerRouter;
  }

  public int getDefaultMaxRecordSizeBytes() {
    return defaultMaxRecordSizeBytes;
  }

  public String getControllerName() {
    return controllerName;
  }

  public PersistenceType getPersistenceType() {
    return persistenceType;
  }

  public ReadStrategy getReadStrategy() {
    return readStrategy;
  }

  public OfflinePushStrategy getOfflinePushStrategy() {
    return offlinePushStrategy;
  }

  public RoutingStrategy getRoutingStrategy() {
    return routingStrategy;
  }

  public int getReplicationFactor() {
    return replicationFactor;
  }

  public int getMinNumberOfPartitions() {
    return minNumberOfPartitions;
  }

  public int getMinNumberOfPartitionsForHybrid() {
    return minNumberOfPartitionsForHybrid;
  }

  public int getKafkaReplicationFactor() {
    return kafkaReplicationFactor;
  }

  public int getKafkaReplicationFactorRTTopics() {
    return kafkaReplicationFactorRTTopics;
  }

  public long getPartitionSize() {
    return partitionSize;
  }

  public boolean isDisableParentRequestTopicForStreamPushes() {
    return disableParentRequestTopicForStreamPushes;
  }

  public boolean isEnableStreamPushSourceGridFabricOverride() {
    return enableStreamPushSourceGridFabricOverride;
  }

  public int getMaxNumberOfPartitions() {
    return maxNumberOfPartitions;
  }

  public boolean isPartitionCountRoundUpEnabled() {
    return partitionCountRoundUpEnabled;
  }

  public int getPartitionCountRoundUpSize() {
    return partitionCountRoundUpSize;
  }

  public long getOffLineJobWaitTimeInMilliseconds() {
    return offLineJobWaitTimeInMilliseconds;
  }

  public long getPushRetryCooldownMs() {
    return pushRetryCooldownMs;
  }

  public long getPushJobSlaMs() {
    return pushJobSlaMs;
  }

  public long getDelayToRebalanceMS() {
    return delayToRebalanceMS;
  }

  /**
   * @return kafka Bootstrap Urls. If there is more than one url, they are separated by commas.
   */
  public String getKafkaBootstrapServers() {
    return kafkaBootstrapServers;
  }

  public Map<String, String> getClusterToD2Map() {
    return clusterToD2Map;
  }

  public Map<String, String> getClusterToServerD2Map() {
    return clusterToServerD2Map;
  }

  public boolean isSslToKafka() {
    return sslToKafka;
  }

  public String getSslKafkaBootstrapServers() {
    return sslKafkaBootStrapServers;
  }

  public int getHelixSendMessageTimeoutMs() {
    return helixSendMessageTimeoutMilliseconds;
  }

  public String getPubSubSecurityProtocol() {
    return pubSubSecurityProtocol;
  }

  public Optional<SSLConfig> getSslConfig() {
    return sslConfig;
  }

  public String getSslFactoryClassName() {
    return sslFactoryClassName;
  }

  public int getRefreshAttemptsForZkReconnect() {
    return refreshAttemptsForZkReconnect;
  }

  public long getRefreshIntervalForZkReconnectInMs() {
    return refreshIntervalForZkReconnectInMs;
  }

  public boolean isPerVersionZnodeEnabled() {
    return perVersionZnodeEnabled;
  }

  public boolean isEnableOfflinePushSSLAllowlist() {
    return enableOfflinePushSSLAllowlist;
  }

  public List<String> getPushSSLAllowlist() {
    return pushSSLAllowlist;
  }

  public boolean isEnableNearlinePushSSLAllowlist() {
    return enableNearlinePushSSLAllowlist;
  }

  public String getHelixRebalanceAlg() {
    return helixRebalanceAlg;
  }

  public int getAdminTopicReplicationFactor() {
    return adminTopicReplicationFactor;
  }

  public Optional<Integer> getMinInSyncReplicas() {
    return minInSyncReplicas;
  }

  public Optional<Integer> getMinInSyncReplicasRealTimeTopics() {
    return minInSyncReplicasRealTimeTopics;
  }

  public Optional<Integer> getMinInSyncReplicasAdminTopics() {
    return minInSyncReplicasAdminTopics;
  }

  public Optional<Boolean> getUncleanLeaderElectionEnableRealTimeTopics() {
    return uncleanLeaderElectionEnableRealTimeTopics;
  }

  public boolean isKafkaLogCompactionForHybridStoresEnabled() {
    return kafkaLogCompactionForHybridStores;
  }

  public boolean isActiveActiveReplicationEnabledAsDefaultForHybrid() {
    return activeActiveReplicationEnabledAsDefaultForHybrid;
  }

  public boolean isEncryptionCluster() {
    return isEncryptionCluster;
  }

  public boolean isControllerSchemaValidationEnabled() {
    return controllerSchemaValidationEnabled;
  }

  public long getLeakedPushStatusCleanUpServiceSleepIntervalInMs() {
    return leakedPushStatusCleanUpServiceSleepIntervalInMs;
  }

  public long getLeakedResourceAllowedLingerTimeInMs() {
    return leakedResourceAllowedLingerTimeInMs;
  }

  public String getNativeReplicationSourceFabricAsDefaultForBatchOnly() {
    return nativeReplicationSourceFabricAsDefaultForBatchOnly;
  }

  public String getNativeReplicationSourceFabricAsDefaultForHybrid() {
    return nativeReplicationSourceFabricAsDefaultForHybrid;
  }

  public VeniceProperties getJettyConfigOverrides() {
    return jettyConfigOverrides;
  }

  public int getReplicationMetadataVersion() {
    return replicationMetadataVersion;
  }

  public Set<String> getChildDatacenters() {
    return childDatacenters;
  }

  public boolean enabledIncrementalPushForHybridActiveActiveUserStores() {
    return enabledIncrementalPushForHybridActiveActiveUserStores;
  }

  public boolean enabledSeparateRealTimeTopicForStoreWithIncrementalPush() {
    return enabledSeparateRealTimeTopicForStoreWithIncrementalPush;
  }

  public boolean isEnablePartialUpdateForHybridActiveActiveUserStores() {
    return enablePartialUpdateForHybridActiveActiveUserStores;
  }

  public boolean isEnablePartialUpdateForHybridNonActiveActiveUserStores() {
    return enablePartialUpdateForHybridNonActiveActiveUserStores;
  }

  public int getAdminPort() {
    return adminPort;
  }

  public String getAdminHostname() {
    return adminHostname;
  }

  public int getAdminSecurePort() {
    return adminSecurePort;
  }

  public int getAdminGrpcPort() {
    return adminGrpcPort;
  }

  public int getAdminSecureGrpcPort() {
    return adminSecureGrpcPort;
  }

  public boolean adminCheckReadMethodForKafka() {
    return adminCheckReadMethodForKafka;
  }

  public int getControllerClusterReplica() {
    return controllerClusterReplica;
  }

  public String getControllerClusterName() {
    return controllerClusterName;
  }

  public String getControllerResourceInstanceGroupTag() {
    return controllerResourceInstanceGroupTag;
  }

  public List<String> getControllerInstanceTagList() {
    return controllerInstanceTagList;
  }

  public String getControllerClusterZkAddress() {
    return controllerClusterZkAddress;
  }

  public boolean isMultiRegion() {
    return multiRegion;
  }

  public boolean isParent() {
    return parent;
  }

  public ParentControllerRegionState getParentControllerRegionState() {
    return parentControllerRegionState;
  }

  public long getDeprecatedJobTopicRetentionMs() {
    return deprecatedJobTopicRetentionMs;
  }

  public long getDeprecatedRealTimeTopicRetentionMs() {
    return deprecatedRealTimeTopicRetentionMs;
  }

  public long getFatalDataValidationFailureRetentionMs() {
    return fatalDataValidationFailureRetentionMs;
  }

  public long getDeprecatedJobTopicMaxRetentionMs() {
    return deprecatedJobTopicMaxRetentionMs;
  }

  public long getTopicCleanupSleepIntervalBetweenTopicListFetchMs() {
    return topicCleanupSleepIntervalBetweenTopicListFetchMs;
  }

  public long getDisabledReplicaEnablerServiceIntervalMs() {
    return disabledReplicaEnablerServiceIntervalMs;
  }

  public int getDaVinciPushStatusScanMaxOfflineInstanceCount() {
    return daVinciPushStatusScanMaxOfflineInstanceCount;
  }

  public boolean isBackupVersionReplicaReductionEnabled() {
    return backupVersionReplicaReductionEnabled;
  }

  public double getDaVinciPushStatusScanMaxOfflineInstanceRatio() {
    return daVinciPushStatusScanMaxOfflineInstanceRatio;
  }

  public int getTopicCleanupDelayFactor() {
    return topicCleanupDelayFactor;
  }

  public int getTopicCleanupMaxOrphanRTTopicsPerCycle() {
    return topicCleanupMaxOrphanRTTopicsPerCycle;
  }

  public boolean isOrphanTopicMarkerEnabled() {
    return orphanTopicMarkerEnabled;
  }

  public boolean isParentOrphanTopicMarkerEnabled() {
    return parentOrphanTopicMarkerEnabled;
  }

  public long getOrphanTopicMarkerIntervalMs() {
    return orphanTopicMarkerIntervalMs;
  }

  /**
   * Map where keys are logical, human-readable names for child clusters (suitable for printing in logs or other output)
   * values are a list of cluster URLs that can be used to reach that cluster with the controller client.  List provides
   * redundancy in case of hardware or other failure.  Clients of this list should be sure they use another url if the
   * first one fails.
   */
  public Map<String, String> getChildDataCenterControllerUrlMap() {
    return childDataCenterControllerUrlMap;
  }

  public String getD2ServiceName() {
    return d2ServiceName;
  }

  public String getClusterDiscoveryD2ServiceName() {
    return clusterDiscoveryD2ServiceName;
  }

  public boolean isUnusedValueSchemaCleanupServiceEnabled() {
    return unusedValueSchemaCleanupServiceEnabled;
  }

  public int getUnusedSchemaCleanupIntervalSeconds() {
    return unusedSchemaCleanupIntervalSeconds;
  }

  public int getMinSchemaCountToKeep() {
    return minSchemaCountToKeep;
  }

  public boolean useDaVinciSpecificExecutionStatusForError() {
    return useDaVinciSpecificExecutionStatusForError;
  }

  public Map<String, String> getChildDataCenterControllerD2Map() {
    return childDataCenterControllerD2Map;
  }

  public Map<String, String> getChildDataCenterKafkaUrlMap() {
    return childDataCenterKafkaUrlMap;
  }

  public List<String> getActiveActiveRealTimeSourceKafkaURLs() {
    return activeActiveRealTimeSourceKafkaURLs;
  }

  public String getNativeReplicationSourceFabric() {
    return nativeReplicationSourceFabric;
  }

  public Set<String> getParentFabrics() {
    return parentFabrics;
  }

  public int getParentControllerWaitingTimeForConsumptionMs() {
    return parentControllerWaitingTimeForConsumptionMs;
  }

  public String getBatchJobHeartbeatStoreCluster() {
    return batchJobHeartbeatStoreCluster;
  }

  public boolean getBatchJobHeartbeatEnabled() {
    return batchJobHeartbeatEnabled;
  }

  public Duration getBatchJobHeartbeatTimeout() {
    return batchJobHeartbeatTimeout;
  }

  public Duration getBatchJobHeartbeatInitialBufferTime() {
    return batchJobHeartbeatInitialBufferTime;
  }

  public boolean isEnableDisabledReplicaEnabled() {
    return enableDisabledReplicaEnabled;
  }

  public long getAdminConsumptionCycleTimeoutMs() {
    return adminConsumptionCycleTimeoutMs;
  }

  public int getAdminConsumptionMaxWorkerThreadPoolSize() {
    return adminConsumptionMaxWorkerThreadPoolSize;
  }

  static Map<String, String> parseClusterMap(VeniceProperties clusterPros, Set<String> datacenterAllowlist) {
    return parseClusterMap(clusterPros, datacenterAllowlist, false);
  }

  public double getStorageEngineOverheadRatio() {
    return storageEngineOverheadRatio;
  }

  public int getTopicManagerMetadataFetcherConsumerPoolSize() {
    return topicManagerMetadataFetcherConsumerPoolSize;
  }

  public int getTopicManagerMetadataFetcherThreadPoolSize() {
    return topicManagerMetadataFetcherThreadPoolSize;
  }

  public int getMinNumberOfUnusedKafkaTopicsToPreserve() {
    return minNumberOfUnusedKafkaTopicsToPreserve;
  }

  public int getMinNumberOfStoreVersionsToPreserve() {
    return minNumberOfStoreVersionsToPreserve;
  }

  public int getParentControllerMaxErroredTopicNumToKeep() {
    return parentControllerMaxErroredTopicNumToKeep;
  }

  public String getPushJobStatusStoreClusterName() {
    return pushJobStatusStoreClusterName;
  }

  public String getParentControllerMetadataStoreClusterName() {
    return parentControllerMetadataStoreClusterName;
  }

  public boolean isParticipantMessageStoreEnabled() {
    return participantMessageStoreEnabled;
  }

  public boolean isDaVinciPushStatusEnabled() {
    return true;
  }

  public String getSystemSchemaClusterName() {
    return systemSchemaClusterName;
  }

  public boolean isAdminHelixMessagingChannelEnabled() {
    return adminHelixMessagingChannelEnabled;
  }

  public boolean isControllerClusterLeaderHAAS() {
    return isControllerClusterLeaderHAAS;
  }

  public boolean isVeniceClusterLeaderHAAS() {
    return isVeniceClusterLeaderHAAS;
  }

  public String getControllerHAASSuperClusterName() {
    return controllerHAASSuperClusterName;
  }

  public boolean isEarlyDeleteBackUpEnabled() {
    return earlyDeleteBackUpEnabled;
  }

  public int getErrorPartitionAutoResetLimit() {
    return errorPartitionAutoResetLimit;
  }

  public long getErrorPartitionProcessingCycleDelay() {
    return errorPartitionProcessingCycleDelay;
  }

  public long getBackupVersionDefaultRetentionMs() {
    return backupVersionDefaultRetentionMs;
  }

  public long getBackupVersionCleanupSleepMs() {
    return backupVersionCleanupSleepMs;
  }

  public long getBackupVersionMinCleanupDelayMs() {
    return backupVersionMinCleanupDelayMs;
  }

  public long getRolledBackVersionRetentionMs() {
    return rolledBackVersionRetentionMs;
  }

  public boolean isBackupVersionRetentionBasedCleanupEnabled() {
    return backupVersionRetentionBasedCleanupEnabled;
  }

  public boolean isBackupVersionMetadataFetchBasedCleanupEnabled() {
    return backupVersionMetadataFetchBasedCleanupEnabled;
  }

  public boolean isControllerEnforceSSLOnly() {
    return enforceSSLOnly;
  }

  public boolean isGrpcServerEnabled() {
    return grpcServerEnabled;
  }

  public int getGrpcServerThreadCount() {
    return grpcServerThreadCount;
  }

  public long getDeferredVersionSwapSleepMs() {
    return deferredVersionSwapSleepMs;
  }

  public boolean isDeferredVersionSwapServiceEnabled() {
    return deferredVersionSwapServiceEnabled;
  }

  public double getDeferredVersionSwapBufferTime() {
    return deferredVersionSwapBufferTime;
  }

  public String getDeferredVersionSwapRegionRollforwardOrder() {
    return deferredVersionSwapRegionRollforwardOrder;
  }

  public int getDeferredVersionSwapThreadPoolSize() {
    return deferredVersionSwapThreadPoolSize;
  }

  public boolean isDeferredVersionSwapForEmptyPushEnabled() {
    return isDeferredVersionSwapForEmptyPushEnabled;
  }

  public boolean isSkipDeferredVersionSwapForDVCEnabled() {
    return skipDeferredVersionSwapForDVCEnabled;
  }

  public long getTerminalStateTopicCheckerDelayMs() {
    return terminalStateTopicCheckerDelayMs;
  }

  public boolean disableParentTopicTruncationUponCompletion() {
    return disableParentTopicTruncationUponCompletion;
  }

  public boolean isZkSharedMetaSystemSchemaStoreAutoCreationEnabled() {
    return zkSharedMetaSystemSchemaStoreAutoCreationEnabled;
  }

  public long getPushStatusStoreHeartbeatExpirationTimeInSeconds() {
    return pushStatusStoreHeartbeatExpirationTimeInSeconds;
  }

  public boolean isDaVinciPushStatusStoreEnabled() {
    return isDaVinciPushStatusStoreEnabled;
  }

  public int getDaVinciPushStatusScanIntervalInSeconds() {
    return daVinciPushStatusScanIntervalInSeconds;
  }

  public boolean isDaVinciPushStatusScanEnabled() {
    return daVinciPushStatusScanEnabled;
  }

  public int getDaVinciPushStatusScanThreadNumber() {
    return daVinciPushStatusScanThreadNumber;
  }

  public int getDaVinciPushStatusScanNoReportRetryMaxAttempt() {
    return daVinciPushStatusScanNoReportRetryMaxAttempt;
  }

  public boolean isZkSharedDaVinciPushStatusSystemSchemaStoreAutoCreationEnabled() {
    return zkSharedDaVinciPushStatusSystemSchemaStoreAutoCreationEnabled;
  }

  public long getSystemStoreAclSynchronizationDelayMs() {
    return systemStoreAclSynchronizationDelayMs;
  }

  public String getRegionName() {
    return regionName;
  }

  public List<ControllerRoute> getDisabledRoutes() {
    return disabledRoutes;
  }

  static List<ControllerRoute> parseControllerRoutes(
      VeniceProperties clusterProps,
      String property,
      List<String> defaultValue) {
    return clusterProps.getList(property, defaultValue)
        .stream()
        .map(ControllerRoute::valueOfPath)
        .filter(prop -> prop != ControllerRoute.UNKNOWN_ROUTE)
        .collect(Collectors.toList());
  }

  public boolean isAdminTopicRemoteConsumptionEnabled() {
    return adminTopicRemoteConsumptionEnabled;
  }

  public String getAdminTopicSourceRegion() {
    return adminTopicSourceRegion;
  }

  public String getAggregateRealTimeSourceRegion() {
    return aggregateRealTimeSourceRegion;
  }

  public boolean isAutoMaterializeMetaSystemStoreEnabled() {
    return isAutoMaterializeMetaSystemStoreEnabled;
  }

  public boolean isAutoMaterializeDaVinciPushStatusSystemStoreEnabled() {
    return isAutoMaterializeDaVinciPushStatusSystemStoreEnabled;
  }

  public String getEmergencySourceRegion() {
    return emergencySourceRegion;
  }

  public String getChildControllerUrl(String fabric) {
    return getProps().getString(CHILD_CLUSTER_URL_PREFIX + fabric, "");
  }

  public String getChildControllerD2ServiceName() {
    return getProps().getString(CHILD_CLUSTER_D2_SERVICE_NAME, "");
  }

  public String getChildControllerD2ZkHost(String fabric) {
    return getProps().getString(CHILD_CLUSTER_D2_PREFIX + fabric, "");
  }

  public boolean isClusterWipeAllowed() {
    return allowClusterWipe;
  }

  public boolean isConcurrentInitRoutinesEnabled() {
    return concurrentInitRoutinesEnabled;
  }

  public boolean isControllerClusterHelixCloudEnabled() {
    return controllerClusterHelixCloudEnabled;
  }

  public boolean isStorageClusterHelixCloudEnabled() {
    return storageClusterHelixCloudEnabled;
  }

  public CloudConfig getHelixCloudConfig() {
    return helixCloudConfig;
  }

  public long getControllerHelixParticipantDeregistrationTimeoutMs() {
    return controllerHelixParticipantDeregistrationTimeoutMs;
  }

  public long getControllerStandbyToLeaderTransitionTimeoutMs() {
    return controllerStandbyToLeaderTransitionTimeoutMs;
  }

  public int getPushStatusLoadThreadCount() {
    return pushStatusLoadThreadCount;
  }

  public String getHelixRestCustomizedHealthUrl() {
    return helixRestCustomizedHealthUrl;
  }

  public boolean isServerHelixClusterTopologyAware() {
    return serverHelixClusterTopologyAware;
  }

  public String getServerHelixClusterTopology() {
    return serverHelixClusterTopology;
  }

  public String getServerHelixClusterFaultZoneType() {
    return serverHelixClusterFaultZoneType;
  }

  private void validateServerHelixClusterTopologyAwareConfigs(
      boolean serverHelixClusterTopologyAware,
      String serverHelixClusterTopology,
      String serverHelixClusterFaultZoneType) {
    if (!serverHelixClusterTopologyAware) {
      return;
    }

    if (StringUtils.isEmpty(serverHelixClusterTopology)) {
      throw new VeniceException(
          "Server cluster is configured for topology-aware placement, but no topology is provided");
    }

    if (StringUtils.isEmpty(serverHelixClusterFaultZoneType)) {
      throw new VeniceException(
          "Server cluster is configured for topology-aware placement, but no fault zone type is provided");
    }
  }

  public boolean usePushStatusStoreForIncrementalPush() {
    return usePushStatusStoreForIncrementalPushStatusReads;
  }

  public long getMetaStoreWriterCloseTimeoutInMS() {
    return metaStoreWriterCloseTimeoutInMS;
  }

  public int getMetaStoreWriterCloseConcurrency() {
    return metaStoreWriterCloseConcurrency;
  }

  public boolean isUnregisterMetricForDeletedStoreEnabled() {
    return unregisterMetricForDeletedStoreEnabled;
  }

  public String getIdentityParserClassName() {
    return identityParserClassName;
  }

  public boolean isStoreGraveyardCleanupEnabled() {
    return storeGraveyardCleanupEnabled;
  }

  public int getStoreGraveyardCleanupDelayMinutes() {
    return storeGraveyardCleanupDelayMinutes;
  }

  public int getStoreGraveyardCleanupSleepIntervalBetweenListFetchMinutes() {
    return storeGraveyardCleanupSleepIntervalBetweenListFetchMinutes;
  }

  public int getStoreRecreationAfterDeletionTimeWindowSeconds() {
    return storeRecreationAfterDeletionTimeWindowSeconds;
  }

  public boolean isParentSystemStoreRepairServiceEnabled() {
    return parentSystemStoreRepairServiceEnabled;
  }

  public int getParentSystemStoreRepairCheckIntervalSeconds() {
    return parentSystemStoreRepairCheckIntervalSeconds;
  }

  public int getParentSystemStoreHeartbeatCheckWaitTimeSeconds() {
    return parentSystemStoreHeartbeatCheckWaitTimeSeconds;
  }

  public int getParentSystemStoreVersionRefreshThresholdInDays() {
    return parentSystemStoreVersionRefreshThresholdInDays;
  }

  public int getSystemStoreRepairMaxPerRound() {
    return systemStoreRepairMaxPerRound;
  }

  public String getSystemStoreHealthCheckOverrideClassName() {
    return systemStoreHealthCheckOverrideClassName;
  }

  public boolean isParentExternalSupersetSchemaGenerationEnabled() {
    return parentExternalSupersetSchemaGenerationEnabled;
  }

  public boolean isSystemSchemaInitializationAtStartTimeEnabled() {
    return systemSchemaInitializationAtStartTimeEnabled;
  }

  public boolean isStateProtocolSchemaStartupRegistrationEnabled() {
    return stateProtocolSchemaStartupRegistrationEnabled;
  }

  public boolean isKMERegistrationFromMessageHeaderEnabled() {
    return isKMERegistrationFromMessageHeaderEnabled;
  }

  public boolean isProducerTimestampFallbackEnabled() {
    return producerTimestampFallbackEnabled;
  }

  public PubSubClientsFactory getPubSubClientsFactory() {
    return pubSubClientsFactory;
  }

  public PubSubPositionTypeRegistry getPubSubPositionTypeRegistry() {
    return pubSubPositionTypeRegistry;
  }

  public PubSubPositionDeserializer getPubSubPositionDeserializer() {
    return pubSubPositionDeserializer;
  }

  public PubSubAdminAdapterFactory getSourceOfTruthAdminAdapterFactory() {
    return sourceOfTruthAdminAdapterFactory;
  }

  public long getServiceDiscoveryRegistrationRetryMS() {
    return serviceDiscoveryRegistrationRetryMS;
  }

  public boolean isMultiTaskSchedulerServiceEnabled() {
    return isMultiTaskSchedulerServiceEnabled;
  }

  public int getStoreMigrationThreadPoolSize() {
    return storeMigrationThreadPoolSize;
  }

  public int getStoreMigrationMaxRetryAttempts() {
    return storeMigrationMaxRetryAttempts;
  }

  public int getStoreChangeNotifierThreadPoolSize() {
    return storeChangeNotifierThreadPoolSize;
  }

  public int getStoreMigrationTaskIntervalInSeconds() {
    return storeMigrationTaskIntervalInSeconds;
  }

  public List<String> getStoreMigrationFabricList() {
    return storeMigrationFabricList;
  }

  /**
   * The config should follow the format below:
   * CHILD_CLUSTER_URL_PREFIX.fabricName1=controllerUrls_in_fabric1
   * CHILD_CLUSTER_URL_PREFIX.fabricName2=controllerUrls_in_fabric2
   *
   * This helper function will parse the config with above format and return a Map from data center to
   * its controller urls.
   *
   * @param clusterPros list of child controller uris.
   * @param datacenterAllowlist data centers that are taken into account.
   * @param D2Routing whether it uses D2 to route or not.
   */
  static Map<String, String> parseClusterMap(
      VeniceProperties clusterPros,
      Set<String> datacenterAllowlist,
      Boolean D2Routing) {
    String propsPrefix = D2Routing ? CHILD_CLUSTER_D2_PREFIX : CHILD_CLUSTER_URL_PREFIX;
    return parseChildDataCenterToValue(propsPrefix, clusterPros, datacenterAllowlist, (m, k, v, errMsg) -> {
      m.computeIfAbsent(k, key -> {
        String[] uriList = v.split(LIST_SEPARATOR);

        if (D2Routing && uriList.length != 1) {
          throw new VeniceException(errMsg + ": can only have 1 zookeeper url");
        }

        if (!D2Routing) {
          if (uriList.length == 0) {
            throw new VeniceException(errMsg + ": urls can not be empty");
          }

          if (Arrays.stream(uriList).anyMatch(uri -> (!uri.startsWith("http://") && !uri.startsWith("https://")))) {
            throw new VeniceException(errMsg + ": urls must begin with http:// or https://");
          }
        }

        return v;
      });
    });
  }

  /**
   * The config should follow the format below:
   * $CHILD_DATA_CENTER_KAFKA_URL_PREFIX.fabricName1=kafkaBootstrapServerUrls_in_fabric1
   * $CHILD_DATA_CENTER_KAFKA_URL_PREFIX.fabricName2=kafkaBootstrapServerUrls_in_fabric2
   *
   * This helper function will parse the config with above format and return a Map from data center to
   * its Kafka bootstrap server urls.
   */
  private static Map<String, String> parseChildDataCenterKafkaUrl(
      VeniceProperties clusterPros,
      Set<String> datacenterAllowlist) {
    return parseChildDataCenterToValue(
        CHILD_DATA_CENTER_KAFKA_URL_PREFIX,
        clusterPros,
        datacenterAllowlist,
        (m, k, v, e) -> m.putIfAbsent(k, v));
  }

  private static Map<String, String> parseChildDataCenterToValue(
      String configPrefix,
      VeniceProperties clusterPros,
      Set<String> datacenterAllowlist,
      PutToMap mappingFunction) {
    Properties childDataCenterKafkaUriProps = clusterPros.clipAndFilterNamespace(configPrefix).toProperties();

    if (datacenterAllowlist == null || datacenterAllowlist.isEmpty()) {
      throw new VeniceException("child controller list must have a allowlist");
    }

    Map<String, String> outputMap = new HashMap<>();

    for (Map.Entry<Object, Object> uriEntry: childDataCenterKafkaUriProps.entrySet()) {
      String datacenter = (String) uriEntry.getKey();
      String value = (String) uriEntry.getValue();

      String errMsg = "Invalid configuration " + configPrefix + "." + datacenter;
      if (datacenter.isEmpty()) {
        throw new VeniceException(errMsg + ": data center name can't be empty for value: " + value);
      }

      if (value.isEmpty()) {
        throw new VeniceException(errMsg + ": found no value for: " + datacenter);
      }

      if (datacenterAllowlist.contains(datacenter)) {
        mappingFunction.apply(outputMap, datacenter, value, errMsg);
      }
    }

    return outputMap;
  }

  public long getDanglingTopicCleanupIntervalSeconds() {
    return danglingTopicCleanupIntervalSeconds;
  }

  public int getDanglingTopicOccurrenceThresholdForCleanup() {
    return danglingTopicOccurrenceThresholdForCleanup;
  }

  public boolean isHybridStorePartitionCountUpdateEnabled() {
    return isHybridStorePartitionCountUpdateEnabled;
  }

  public boolean getRealTimeTopicVersioningEnabled() {
    return isRealTimeTopicVersioningEnabled;
  }

  public boolean isDarkCluster() {
    return isDarkCluster;
  }

  public boolean isProtocolVersionAutoDetectionServiceEnabled() {
    return isProtocolVersionAutoDetectionServiceEnabled;
  }

  public long getProtocolVersionAutoDetectionSleepMS() {
    return protocolVersionAutoDetectionSleepMS;
  }

  public boolean isRealTimeTopicVersioningEnabled() {
    return isRealTimeTopicVersioningEnabled;
  }

  public boolean isSkipHybridStoreRTTopicCompactionPolicyUpdateEnabled() {
    return isSkipHybridStoreRTTopicCompactionPolicyUpdateEnabled;
  }

  public boolean isAdminOperationSystemStoreEnabled() {
    return isAdminOperationSystemStoreEnabled;
  }

  public boolean isDegradedModeAutoRecoveryEnabled() {
    return degradedModeAutoRecoveryEnabled;
  }

  public int getDegradedModeRecoveryThreadPoolSize() {
    return degradedModeRecoveryThreadPoolSize;
  }

  /**
   * A function that would put a k/v pair into a map with some processing works.
   */
  @FunctionalInterface
  interface PutToMap {
    void apply(Map<String, String> map, String key, String value, String errorMessage);
  }

  /**
   * Parse the input to get the custom user error checkpoints for push jobs or use the default checkpoints.
   */
  static Set<PushJobCheckpoints> parsePushJobUserErrorCheckpoints(VeniceProperties props) {
    if (props.containsKey(PUSH_JOB_FAILURE_CHECKPOINTS_TO_DEFINE_USER_ERROR)) {
      String pushJobUserErrorCheckpoints = props.getString(PUSH_JOB_FAILURE_CHECKPOINTS_TO_DEFINE_USER_ERROR);
      LOGGER.info("Using configured Push job user error checkpoints: {}", pushJobUserErrorCheckpoints);
      return Utils.parseCommaSeparatedStringToSet(pushJobUserErrorCheckpoints)
          .stream()
          .map(checkpointStr -> PushJobCheckpoints.valueOf(checkpointStr))
          .collect(Collectors.toSet());
    } else {
      LOGGER.info("Using default Push job user error checkpoints: {}", DEFAULT_PUSH_JOB_USER_ERROR_CHECKPOINTS);
      return DEFAULT_PUSH_JOB_USER_ERROR_CHECKPOINTS;
    }
  }

  public Set<PushJobCheckpoints> getPushJobUserErrorCheckpoints() {
    return pushJobUserErrorCheckpoints;
  }

  public String getRepushOrchestratorClassName() {
    return repushOrchestratorClassName;
  }

  public Set<String> getRepushCandidateFilterClassNames() {
    return repushCandidateFilterClassNames;
  }

  public Set<String> getRepushCandidateTriggerClassNames() {
    return repushCandidateTriggerClassNames;
  }

  public VeniceProperties getRepushOrchestratorConfigs() {
    return repushOrchestratorConfigs;
  }

  public boolean isLogCompactionEnabled() {
    return isLogCompactionEnabled;
  }

  public boolean isLogCompactionSchedulingEnabled() {
    return isLogCompactionEnabled && isLogCompactionSchedulingEnabled;
  }

  public boolean isLogCompactionPreserveBackupVersionEnabled() {
    return isLogCompactionPreserveBackupVersionEnabled;
  }

  public BackupStrategy getLogCompactionBackupStrategy() {
    return logCompactionBackupStrategy;
  }

  public int getLogCompactionThreadCount() {
    return logCompactionThreadCount;
  }

  public long getLogCompactionIntervalMS() {
    return logCompactionIntervalMS;
  }

  public long getLogCompactionVersionStalenessThresholdMS() {
    return logCompactionVersionStalenessThresholdMS;
  }

  /**
   * @return staleness threshold for batch-only stores; negative means log compaction is disabled for them
   */
  public long getLogCompactionBatchVersionStalenessThresholdMS() {
    return logCompactionBatchVersionStalenessThresholdMS;
  }

  public long getLogCompactionDuplicateKeyThreshold() {
    return logCompactionDuplicateKeyThreshold;
  }

  public boolean isDeadStoreEndpointEnabled() {
    return isDeadStoreEndpointEnabled;
  }

  public String getDeadStoreStatsClassName() {
    return deadStoreStatsClassName;
  }

  public boolean isPreFetchDeadStoreStatsEnabled() {
    return isPreFetchDeadStoreStatsEnabled;
  }

  public long getDeadStoreStatsPreFetchRefreshIntervalInMs() {
    return deadStoreStatsPreFetchIntervalInMs;
  }

  public VeniceProperties getDeadStoreStatsConfigs() {
    return deadStoreStatsConfigs;
  }

  public Map<ClusterConfig.GlobalRebalancePreferenceKey, Integer> getHelixGlobalRebalancePreference() {
    return helixGlobalRebalancePreference;
  }

  public HelixCapacityConfig getHelixCapacityConfig() {
    return helixCapacityConfig;
  }

  public boolean isUseMultiRegionRealTimeTopicSwitcherEnabled() {
    return useMultiRegionRealTimeTopicSwitcher;
  }

  public int getVersionSwapBroadcastTimeoutSeconds() {
    return versionSwapBroadcastTimeoutSeconds;
  }

  public Set<String> getActiveActiveRealTimeSourceFabrics() {
    return activeActiveRealTimeSourceFabrics;
  }

  private void validateHelixRebalancePreferences(
      int helixRebalancePreferenceEvenness,
      int helixRebalancePreferenceLessMovement,
      int helixRebalancePreferenceForceBaselineConverge) {
    validateHelixRebalancePreferenceRange(
        helixRebalancePreferenceEvenness,
        CONTROLLER_HELIX_REBALANCE_PREFERENCE_EVENNESS);
    validateHelixRebalancePreferenceRange(
        helixRebalancePreferenceLessMovement,
        CONTROLLER_HELIX_REBALANCE_PREFERENCE_LESS_MOVEMENT);
    validateHelixRebalancePreferenceRange(
        helixRebalancePreferenceForceBaselineConverge,
        CONTROLLER_HELIX_REBALANCE_PREFERENCE_FORCE_BASELINE_CONVERGE);
  }

  private void validateHelixRebalancePreferenceRange(int value, String rebalancePreferenceName) {
    int MIN_HELIX_REBALANCE_PREFERENCE = 0;
    int MAX_HELIX_REBALANCE_PREFERENCE = 1000;
    if (value < MIN_HELIX_REBALANCE_PREFERENCE || value > MAX_HELIX_REBALANCE_PREFERENCE) {
      throw new ConfigurationException(
          rebalancePreferenceName + " must be in the range between " + MIN_HELIX_REBALANCE_PREFERENCE + " and "
              + MAX_HELIX_REBALANCE_PREFERENCE);
    }
  }

  private void validateHelixCapacities(int helixInstanceCapacity, int helixResourceCapacityWeight) {
    if (helixInstanceCapacity <= 0 || helixResourceCapacityWeight <= 0) {
      throw new ConfigurationException(
          CONTROLLER_HELIX_INSTANCE_CAPACITY + " and " + CONTROLLER_HELIX_RESOURCE_CAPACITY_WEIGHT
              + " must both be greater than 0");
    }

    if (helixInstanceCapacity < helixResourceCapacityWeight) {
      throw new ConfigurationException(
          CONTROLLER_HELIX_INSTANCE_CAPACITY + " cannot be <  " + CONTROLLER_HELIX_RESOURCE_CAPACITY_WEIGHT);
    }
  }

  public int getUserStoreVersionRetentionCount() {
    return userStoreVersionRetentionCount;
  }

  public int getSystemStoreVersionRetentionCount() {
    return systemStoreVersionRetentionCount;
  }

  public LogContext getLogContext() {
    return logContext;
  }

}
