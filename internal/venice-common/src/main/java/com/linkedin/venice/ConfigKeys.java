package com.linkedin.venice;

import com.linkedin.venice.pubsub.PubSubConstants;
import com.linkedin.venice.pubsub.adapter.kafka.consumer.ApacheKafkaConsumerConfig;
import com.linkedin.venice.pubsub.adapter.kafka.producer.ApacheKafkaProducerConfig;
import com.linkedin.venice.server.VersionRole;


public class ConfigKeys {
  private ConfigKeys() {
  }

  // cluster specific properties
  public static final String CLUSTER_NAME = "cluster.name";
  public static final String ZOOKEEPER_ADDRESS = "zookeeper.address";

  /**
   * Optional cluster-wide Fast Client compute/batch-get retry ranges in milliseconds. Empty advertises no policy.
   */
  public static final String SERVER_FAST_CLIENT_MULTI_KEY_LONG_TAIL_RETRY_THRESHOLDS_MS =
      "server.fast.client.multi.key.long.tail.retry.thresholds.ms";

  public static final String ADMIN_PORT = "admin.port";
  public static final String ADMIN_HOSTNAME = "admin.hostname";

  public static final String ADMIN_SECURE_PORT = "admin.secure.port";

  /**
   * Whether controller should check "Read" method against Kafka wildcard ACL while users request
   * for a topic to write.
   *
   * By default, the config value should be true, but setting it to false would allow us to release
   * new version of controller when the "Read" method check is not working as expected.
   */
  public static final String ADMIN_CHECK_READ_METHOD_FOR_KAFKA = "admin.check.read.method.for.kafka";

  // store specific properties
  public static final String PERSISTENCE_TYPE = "persistence.type";

  /**
   * Prefix for all Pub/Sub client-specific configurations.
   *
   * <p>This prefix ensures that all Pub/Sub-related configurations are directed to the
   * appropriate Pub/Sub client adapters. Each adapter extracts and processes the relevant
   * properties based on its designated prefix.</p>
   *
   * <p>Configurations should follow this structure:</p>
   * <pre>{@code
   * PUBSUB_CLIENT_CONFIG_PREFIX + "<ClientSpecificPrefix>" + "actual.config.name"
   * }</pre>
   *
   * <p>For instance, Kafka configurations would follow this pattern:</p>
   * <pre>{@code
   * "pubsub.kafka.bootstrap.servers"
   * "pubsub.kafka.linger.ms"
   * }</pre>
   *
   * <p>Similarly, configurations for other Pub/Sub clients include:</p>
   * <ul>
   *   <li>Pulsar: {@code "pubsub.pulsar.service.url"}</li>
   *   <li>WarpStream: {@code "pubsub.warpstream.bucket.url"}</li>
   * </ul>
   */
  public static final String PUBSUB_CLIENT_CONFIG_PREFIX = PubSubConstants.PUBSUB_CLIENT_CONFIG_PREFIX;

  /**
   * @deprecated Use {@link #PUBSUB_ADMIN_ADAPTER_FACTORY_CLASS} instead.
   * This legacy config key uses the older "pub.sub" naming convention.
   */
  @Deprecated
  public static final String PUB_SUB_ADMIN_ADAPTER_FACTORY_CLASS = "pub.sub.admin.adapter.factory.class";

  /**
   * Configuration key for specifying the fully qualified class name of the PubSub admin adapter factory.
   * This factory is responsible for creating instances of the PubSub admin adapter for the selected system.
   */
  public static final String PUBSUB_ADMIN_ADAPTER_FACTORY_CLASS =
      PUBSUB_CLIENT_CONFIG_PREFIX + "admin.adapter.factory.class";

  /**
   * @deprecated Use {@link #PUBSUB_PRODUCER_ADAPTER_FACTORY_CLASS} instead.
   * This legacy config key uses the older "pub.sub" naming convention.
   */
  @Deprecated
  public static final String PUB_SUB_PRODUCER_ADAPTER_FACTORY_CLASS = "pub.sub.producer.adapter.factory.class";

  /**
   * Configuration key for specifying the fully qualified class name of the PubSub producer adapter factory.
   * This factory is responsible for creating instances of the PubSub producer adapter.
   */
  public static final String PUBSUB_PRODUCER_ADAPTER_FACTORY_CLASS =
      PUBSUB_CLIENT_CONFIG_PREFIX + "producer.adapter.factory.class";

  /**
   * @deprecated Use {@link #PUBSUB_CONSUMER_ADAPTER_FACTORY_CLASS} instead.
   * This legacy config key uses the older "pub.sub" naming convention.
   */
  @Deprecated
  public static final String PUB_SUB_CONSUMER_ADAPTER_FACTORY_CLASS = "pub.sub.consumer.adapter.factory.class";

  /**
   * Configuration key for specifying the fully qualified class name of the PubSub consumer adapter factory.
   * This factory is responsible for creating instances of the PubSub consumer adapter.
   */
  public static final String PUBSUB_CONSUMER_ADAPTER_FACTORY_CLASS =
      PUBSUB_CLIENT_CONFIG_PREFIX + "consumer.adapter.factory.class";

  /**
   * @deprecated Use {@link #PUBSUB_SOURCE_OF_TRUTH_ADMIN_ADAPTER_FACTORY_CLASS} instead.
   * This legacy config key uses the older "pub.sub" naming convention.
   */
  @Deprecated
  public static final String PUB_SUB_SOURCE_OF_TRUTH_ADMIN_ADAPTER_FACTORY_CLASS =
      "pub.sub.of.source.of.truth.admin.adapter.factory.class";

  /**
   * Configuration key for specifying the fully qualified class name of the source-of-truth PubSub admin adapter factory.
   * <p>
   * This adapter acts as the authoritative source to avoid discrepancies across multiple PubSub systems,
   * particularly during operations like topic reconciliation and metadata resolution.
   */
  public static final String PUBSUB_SOURCE_OF_TRUTH_ADMIN_ADAPTER_FACTORY_CLASS =
      PUBSUB_CLIENT_CONFIG_PREFIX + "source.of.truth.admin.adapter.factory.class";

  /**
   * Configuration key for specifying the address of the PubSub broker (e.g., Kafka, Pulsar).
   * <p>
   * This address is used by Venice components to connect to the underlying PubSub infrastructure
   * for producing and consuming messages. The format and semantics of the address depend on the
   * specific PubSub system being used.
   * <p>
   * Example values:
   * <ul>
   *   <li><code>localhost:9092</code> for Kafka</li>
   *   <li><code>pulsar://broker1:6650</code> for Pulsar</li>
   * </ul>
   *
   * <p><b>Note:</b> The broker address is expected to uniquely identify a PubSub cluster. If a PubSub client
   * implementation requires additional information or a different interpretation of the broker address,
   * it should provide and pass down a mapping from this configured address to the expected implementation-specific
   * broker URL, address format, or connection details.
   */
  public static final String PUBSUB_BROKER_ADDRESS = PubSubConstants.PUBSUB_BROKER_ADDRESS;

  /**
   * Configuration key for the mapping between PubSub position type IDs and their corresponding
   * fully qualified class names.
   * <p>
   * This mapping is used for serializing and deserializing {@code PubSubPosition} implementations.
   * Each type ID should uniquely identify a position class, enabling the PubSub client to resolve
   * the correct class when handling position data.
   * <p>
   * The expected value is a comma-separated list of mappings in the format:
   * <pre>
   *   typeId1:fully.qualified.ClassName1,typeId2:fully.qualified.ClassName2,...
   * </pre>
   * <p>
   * Example:
   * <pre>
   *   pubsub.type.id.to.position.class.name.map=1:com.linkedin.venice.pubsub.adapter.kafka.common.ApacheKafkaOffsetPosition,2:com.linkedin.venice.pubsub.adapter.pulsar.PulsarPosition
   * </pre>
   */
  public static final String PUBSUB_TYPE_ID_TO_POSITION_CLASS_NAME_MAP =
      PubSubConstants.PUBSUB_CLIENT_CONFIG_PREFIX + "type.id.to.position.class.name.map";

  public static final String KAFKA_CONFIG_PREFIX = ApacheKafkaProducerConfig.KAFKA_CONFIG_PREFIX;
  public static final String KAFKA_BOOTSTRAP_SERVERS = ApacheKafkaProducerConfig.KAFKA_BOOTSTRAP_SERVERS;
  public static final String SSL_KAFKA_BOOTSTRAP_SERVERS = ApacheKafkaProducerConfig.SSL_KAFKA_BOOTSTRAP_SERVERS;
  public static final String KAFKA_LINGER_MS = ApacheKafkaProducerConfig.KAFKA_LINGER_MS;
  public static final String KAFKA_PRODUCER_REQUEST_TIMEOUT_MS =
      ApacheKafkaProducerConfig.KAFKA_PRODUCER_REQUEST_TIMEOUT_MS;
  public static final String KAFKA_PRODUCER_RETRIES_CONFIG = ApacheKafkaProducerConfig.KAFKA_PRODUCER_RETRIES_CONFIG;
  public static final String KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS =
      ApacheKafkaProducerConfig.KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS;

  public static final String KAFKA_CLIENT_ID_CONFIG = ApacheKafkaConsumerConfig.KAFKA_CLIENT_ID_CONFIG;
  public static final String KAFKA_GROUP_ID_CONFIG = ApacheKafkaConsumerConfig.KAFKA_GROUP_ID_CONFIG;
  public static final String KAFKA_FETCH_MIN_BYTES_CONFIG = ApacheKafkaConsumerConfig.KAFKA_FETCH_MIN_BYTES_CONFIG;
  public static final String KAFKA_FETCH_MAX_BYTES_CONFIG = ApacheKafkaConsumerConfig.KAFKA_FETCH_MAX_BYTES_CONFIG;
  public static final String KAFKA_MAX_POLL_RECORDS_CONFIG = ApacheKafkaConsumerConfig.KAFKA_MAX_POLL_RECORDS_CONFIG;
  public static final String KAFKA_FETCH_MAX_WAIT_MS_CONFIG = ApacheKafkaConsumerConfig.KAFKA_FETCH_MAX_WAIT_MS_CONFIG;
  public static final String KAFKA_MAX_PARTITION_FETCH_BYTES_CONFIG =
      ApacheKafkaConsumerConfig.KAFKA_MAX_PARTITION_FETCH_BYTES_CONFIG;

  public static final String KAFKA_ADMIN_GET_TOPIC_CONFIG_MAX_RETRY_TIME_SEC =
      "kafka.admin.get.topic.config.max.retry.sec";

  /**
   * The time window used by the consumption throttler. Throttler will sum the requests during the time window and
   * compare with the quota accumulated in the time window to see whether the usage exceeds quota or not.
   */
  public static final String KAFKA_FETCH_QUOTA_TIME_WINDOW_MS = "kafka.fetch.quota.time.window.ms";

  public static final String KAFKA_FETCH_QUOTA_BYTES_PER_SECOND = "kafka.fetch.quota.bytes.per.second";
  /**
   * How many records that one server could consume from Kafka at most in one second.
   * If the consume rate reached this quota, the consumption thread will be blocked until there is the available quota.
   */
  public static final String KAFKA_FETCH_QUOTA_RECORDS_PER_SECOND = "kafka.fetch.quota.records.per.second";

  /**
   * How many records that one server could consume from Kafka at most in one second from the specified regions.
   * If the consume rate reached this quota, the consumption thread will be blocked until there is the available quota.
   * The value for this config is read from cluster configs in Zk.
   */
  public static final String SERVER_KAFKA_FETCH_QUOTA_RECORDS_PER_SECOND =
      "server.kafka.fetch.quota.records.per.second";

  /**
   * Whether to speed up DaVinci current version bootstrapping or not.
   */
  public static final String DA_VINCI_CURRENT_VERSION_BOOTSTRAPPING_SPEEDUP_ENABLED =
      "da.vinci.current.version.bootstrapping.speedup.enabled";

  /**
   * When {@link #DA_VINCI_CURRENT_VERSION_BOOTSTRAPPING_SPEEDUP_ENABLED} is true, the following throttler
   * will be applied when any current version is bootstrapping.
   */
  public static final String DA_VINCI_CURRENT_VERSION_BOOTSTRAPPING_QUOTA_RECORDS_PER_SECOND =
      "da.vinci.current.version.bootstrapping.quota.records.per.second";

  /**
   * When {@link #DA_VINCI_CURRENT_VERSION_BOOTSTRAPPING_SPEEDUP_ENABLED} is true, the following throttler
   * will be applied when any current version is bootstrapping.
   */
  public static final String DA_VINCI_CURRENT_VERSION_BOOTSTRAPPING_QUOTA_BYTES_PER_SECOND =
      "da.vinci.current.version.bootstrapping.quota.bytes.per.second";

  // Unordered throttlers aren't compatible with Shared Kafka Consumer and have no effect when Shared Consumer is used.
  public static final String KAFKA_FETCH_QUOTA_UNORDERED_BYTES_PER_SECOND =
      "kafka.fetch.quota.unordered.bytes.per.second";
  public static final String KAFKA_FETCH_QUOTA_UNORDERED_RECORDS_PER_SECOND =
      "kafka.fetch.quota.unordered.records.per.second";

  /**
   * @deprecated This legacy config key was used to specify the security protocol for PubSub clients.
   * As part of an ongoing effort to namespace all PubSub client configs, this key is being replaced
   * with a "pubsub."-prefixed version to reduce ambiguity with unrelated configurations.
   * Use {@link #PUBSUB_SECURITY_PROTOCOL} instead.
   */
  @Deprecated
  public static final String PUBSUB_SECURITY_PROTOCOL_LEGACY = "security.protocol";

  /**
   * New config key for specifying the PubSub client security protocol.
   * This is part of a broader effort to namespace all PubSub configs under the "pubsub." prefix.
   */
  public static final String PUBSUB_SECURITY_PROTOCOL = PUBSUB_CLIENT_CONFIG_PREFIX + PUBSUB_SECURITY_PROTOCOL_LEGACY;

  /**
   * @deprecated This legacy config key was used to specify the Kafka security protocol using a "kafka." prefix.
   * As part of the ongoing effort to unify and namespace all PubSub client configurations under the "pubsub." prefix,
   * this key is being phased out in favor of {@link #PUBSUB_SECURITY_PROTOCOL}.
   *
   * Use {@code pubsub.security.protocol} instead to avoid ambiguity and ensure consistency across client configs.
   */
  @Deprecated
  public static final String KAFKA_SECURITY_PROTOCOL_LEGACY = KAFKA_CONFIG_PREFIX + PUBSUB_SECURITY_PROTOCOL_LEGACY;

  /**
   * Number of PubSub consumer clients to be used per topic manager for fetching metadata.
   */
  public static final String PUBSUB_TOPIC_MANAGER_METADATA_FETCHER_CONSUMER_POOL_SIZE =
      "pubsub.topic.manager.metadata.fetcher.consumer.pool.size";

  /**
   * The size of the per topic manager thread pool for fetching metadata asynchronously.
   */
  public static final String PUBSUB_TOPIC_MANAGER_METADATA_FETCHER_THREAD_POOL_SIZE =
      "pubsub.topic.manager.metadata.fetcher.thread.pool.size";

  /**
   * During a state transition, it is unsafe to proceed without waiting for all inflight messages to be processed.
   * This controls how long to wait for inflight messages after unsubscribing from a topic during a state transition.
   */
  public static final String SERVER_MAX_WAIT_AFTER_UNSUBSCRIBE_MS = "server.max.wait.after.unsubscribe.ms";

  // Cluster specific configs for controller
  public static final String CONTROLLER_NAME = "controller.name";

  /**
   * Whether to turn on Kafka's log compaction for the store-version topics of hybrid (and real-time only) stores.
   *
   * Will take effect at topic creation time, and when the hybrid config for the store is turned on.
   */
  public static final String KAFKA_LOG_COMPACTION_FOR_HYBRID_STORES = "kafka.log.compaction.for.hybrid.stores";

  /**
   * The minimum number of in sync replicas to set for store version topics.
   *
   * Will use the Kafka cluster's default if not set.
   */
  public static final String KAFKA_MIN_IN_SYNC_REPLICAS = "kafka.min.in.sync.replicas";

  /**
   * The minimum number of in sync replicas to set for real-time buffer topics.
   *
   * Will use the Kafka cluster's default if not set.
   */
  public static final String KAFKA_MIN_IN_SYNC_REPLICAS_RT_TOPICS = "kafka.min.in.sync.replicas.rt.topics";

  /**
   * The minimum number of in sync replicas to set for admin topics.
   *
   * Will use the Kafka cluster's default if not set.
   */
  public static final String KAFKA_MIN_IN_SYNC_REPLICAS_ADMIN_TOPICS = "kafka.min.in.sync.replicas.admin.topics";

  /**
   * Whether to enable unclean leader election for real-time buffer topics.
   * When set to false, only in-sync replicas can be elected as leader,
   * preventing data loss at the cost of reduced availability.
   *
   * Will use the Kafka cluster's default if not set.
   */
  public static final String KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE_RT_TOPICS =
      "kafka.unclean.leader.election.enable.rt.topics";

  /**
   * The replication factor to set for store-version topics.
   */
  public static final String KAFKA_REPLICATION_FACTOR = "kafka.replication.factor";

  /**
   * The replication factor to set for real-time buffer topics.
   */
  public static final String KAFKA_REPLICATION_FACTOR_RT_TOPICS = "kafka.replication.factor.rt.topics";

  /**
   * Cluster-level config to enable active-active replication for new hybrid stores.
   */
  public static final String ENABLE_ACTIVE_ACTIVE_REPLICATION_AS_DEFAULT_FOR_HYBRID_STORE =
      "enable.active.active.replication.as.default.for.hybrid.store";

  /**
   * Cluster-level config to indicate whether this is an encryption cluster.
   */
  public static final String CLUSTER_ENCRYPTION_ENABLED = "cluster.encryption.enabled";

  /**
   * Store-level config to enable blob transfers (feature flag)
   */
  public static final String ENABLE_BLOB_TRANSFER = "enable.blob.transfer";

  /**
   * Sets the default for whether to do schema validation or not for all stores
   */
  public static final String CONTROLLER_SCHEMA_VALIDATION_ENABLED = "controller.schema.validation.enabled";

  /**
   * When true, the controller persists newly added store versions as individual ZK znodes at
   * {@code /<cluster>/Stores/<name>/versions/<n>} rather than appending them inside the store znode JSON. Existing
   * embedded versions age out through normal version lifecycle removals, so the active version set gradually shifts to
   * per-version znodes. The read path understands both layouts, so this flag must only flip after
   * every reader in the deployment (router, server, da-vinci, fast-client) is running a build that contains the
   * split-aware read path.
   */
  public static final String CONTROLLER_PER_VERSION_ZNODE_ENABLED = "controller.per.version.znode.enabled";

  /**
   * Fallback to remain compatible with the old config spelling.
   *
   * Ignored if {@value KAFKA_REPLICATION_FACTOR} is present.
   */
  public static final String DEFAULT_READ_STRATEGY = "default.read.strategy";
  public static final String DEFAULT_OFFLINE_PUSH_STRATEGY = "default.offline.push.strategy";
  /**
   * Minimum interval between admitted user-store version-creation attempts in the leader parent controller. A value of
   * 0 disables the process-local cooldown.
   */
  public static final String CONTROLLER_PUSH_RETRY_COOLDOWN_MS = "controller.push.retry.cooldown.ms";

  /**
   * Positive duration threshold in milliseconds for the push_job.count duration bucket, defaulting to 24 hours.
   * This classifies push-job metrics only; it does not change push timeouts or cancellation behavior.
   */
  public static final String CONTROLLER_PUSH_JOB_SLA_MS = "controller.push.job.sla.ms";

  public static final String DEFAULT_ROUTING_STRATEGY = "default.routing.strategy";
  public static final String DEFAULT_REPLICA_FACTOR = "default.replica.factor";
  public static final String DEFAULT_NUMBER_OF_PARTITION = "default.partition.count";
  public static final String DEFAULT_NUMBER_OF_PARTITION_FOR_HYBRID = "default.partition.count.for.hybrid";
  public static final String DEFAULT_MAX_NUMBER_OF_PARTITIONS = "default.partition.max.count";
  public static final String DEFAULT_PARTITION_SIZE = "default.partition.size";
  /**
   * Whether to round up the version-level partition count calculated by storage quota. Default is false.
   */
  public static final String ENABLE_PARTITION_COUNT_ROUND_UP = "enable.partition.count.round.up";
  /**
   * If {@value ENABLE_PARTITION_COUNT_ROUND_UP} is enabled, this config defines the round up size. Default is 1.
   */
  public static final String PARTITION_COUNT_ROUND_UP_SIZE = "partition.count.round.up.size";
  public static final String OFFLINE_JOB_START_TIMEOUT_MS = "offline.job.start.timeout.ms";
  public static final String DELAY_TO_REBALANCE_MS = "delay.to.rebalance.ms";
  public static final String CLUSTER_TO_D2 = "cluster.to.d2";
  public static final String CLUSTER_TO_SERVER_D2 = "cluster.to.server.d2";
  public static final String HELIX_SEND_MESSAGE_TIMEOUT_MS = "helix.send.message.timeout.ms";
  public static final String REFRESH_ATTEMPTS_FOR_ZK_RECONNECT = "refresh.attempts.for.zk.reconnect";
  public static final String REFRESH_INTERVAL_FOR_ZK_RECONNECT_MS = "refresh.interval.for.zk.reconnect.ms";
  public static final String KAFKA_READ_CYCLE_DELAY_MS = "kafka.read.cycle.delay.ms";
  public static final String KAFKA_EMPTY_POLL_SLEEP_MS = "kafka.empty.poll.sleep.ms";
  public static final String KAFKA_FETCH_MIN_SIZE_PER_SEC = "kafka.fetch.min.size.per.sec";
  public static final String KAFKA_FETCH_MAX_SIZE_PER_SEC = "kafka.fetch.max.size.per.sec";
  public static final String KAFKA_FETCH_MAX_WAIT_TIME_MS = "kafka.fetch.max.wait.time.ms";
  public static final String KAFKA_FETCH_PARTITION_MAX_SIZE_PER_SEC = "kafka.fetch.partition.max.size.per.sec";

  // Controller specific configs
  public static final String CONTROLLER_CLUSTER_ZK_ADDRESSS = "controller.cluster.zk.address";
  // Name of the Helix cluster for controllers
  public static final String CONTROLLER_CLUSTER = "controller.cluster.name";
  // What instance group tag to assign to a cluster resource
  public static final String CONTROLLER_RESOURCE_INSTANCE_GROUP_TAG = "controller.resource.instance.group.tag";
  // What tags to assign to a controller instance
  public static final String CONTROLLER_INSTANCE_TAG_LIST = "controller.instance.tag.list";

  /**
   * Whether to enable gRPC server in controller or not.
   */
  public static final String CONTROLLER_GRPC_SERVER_ENABLED = "controller.grpc.server.enabled";

  /**
   * A port for the controller to listen on for incoming requests. On this port, the controller will
   * server non-ssl requests.
   */
  public static final String CONTROLLER_ADMIN_GRPC_PORT = "controller.admin.grpc.port";
  /**
   * A port for the controller to listen on for incoming requests. On this port, the controller will
   * only serve ssl requests.
   */
  public static final String CONTROLLER_ADMIN_SECURE_GRPC_PORT = "controller.admin.secure.grpc.port";

  /**
   * Number of threads to use for the gRPC server in controller.
   */
  public static final String CONTROLLER_GRPC_SERVER_THREAD_COUNT = "controller.grpc.server.thread.count";

  /** List of forbidden admin paths */
  public static final String CONTROLLER_DISABLED_ROUTES = "controller.cluster.disabled.routes";

  /**
   * The retention policy for deprecated topics, which includes topics for both failed jobs and retired store versions.
   */
  public static final String DEPRECATED_TOPIC_RETENTION_MS = "deprecated.topic.retention.ms";

  /**
   * Retention marker for deprecated real-time topics, including separate incremental-push and user system store
   * topics. Defaults to one day. Must be positive and strictly less than
   * {@link com.linkedin.venice.pubsub.PubSubConstants#DEFAULT_TOPIC_RETENTION_POLICY_MS} (5 days), the minimum active
   * RT retention. The value is reserved for deletion and must not be used by active RT topics.
   * Cleanup recognizes this exact value in addition to the legacy deprecated-topic threshold; it does not wait
   * for this retention period to elapse. All controllers must agree on this value.
   */
  public static final String DEPRECATED_REAL_TIME_TOPIC_RETENTION_MS = "deprecated.real.time.topic.retention.ms";

  /**
   * Time interval to retry registering service discovery announcers that failed to register. By default, this is set to 30000L ms.
   */
  public static final String SERVICE_DISCOVERY_REGISTRATION_RETRY_MS = "service.discovery.registration.retry.ms";

  public static final String FATAL_DATA_VALIDATION_FAILURE_TOPIC_RETENTION_MS =
      "fatal.data.validation.failure.topic.retention.ms";

  /**
   * Class name of the implementation of interface {@link com.linkedin.venice.controller.repush.RepushOrchestrator} in {@link com.linkedin.venice.controller.logcompaction.CompactionManager}
   */
  public static final String REPUSH_ORCHESTRATOR_CLASS_NAME = "controller.repush.orchestrator.class.name";

  /**
   * Class names of the implementation of interface
   * {@link com.linkedin.venice.controller.logcompaction.RepushCandidateFilter} used by
   * {@link com.linkedin.venice.controller.logcompaction.CompactionManager}.
   *
   * <p>Filters are chained with AND logic: <b>all</b> filters must pass for a store to remain a candidate.
   * They enforce exclusion criteria such as cluster config, store eligibility, and migration status.</p>
   */
  public static final String REPUSH_CANDIDATE_FILTER_CLASS_NAMES = "controller.repush.candidate.filter.class.names";

  /**
   * Class names of the implementation of interface
   * {@link com.linkedin.venice.controller.logcompaction.RepushCandidateTrigger} used by
   * {@link com.linkedin.venice.controller.logcompaction.CompactionManager}.
   *
   * <p>Triggers are chained with OR logic: at least <b>one</b> trigger must pass for a store to be scheduled.
   * They represent conditions that independently justify compaction (e.g., version staleness,
   * high duplicate key ratio). A store is scheduled when all filters pass AND any trigger passes.</p>
   */
  public static final String REPUSH_CANDIDATE_TRIGGER_CLASS_NAMES = "controller.repush.candidate.trigger.class.names";

  /**
   * Prefix of configs to configure RepushOrchestrator
   */
  public static final String CONTROLLER_REPUSH_PREFIX = "controller.repush.";

  /**
   * Whether log compaction is enabled for stores in this Venice controller
   */
  public static final String LOG_COMPACTION_ENABLED = "log.compaction.enabled";

  /**
   * Whether log compaction scheduling is enabled for stores in this Venice controller
   */
  public static final String LOG_COMPACTION_SCHEDULING_ENABLED = "log.compaction.scheduling.enabled";
  /**
   * Number of threads to use for log compaction
   */
  public static final String LOG_COMPACTION_THREAD_COUNT = "log.compaction.thread.count";

  /**
   * Time between each scheduled log compaction
   */
  public static final String LOG_COMPACTION_INTERVAL_MS = "log.compaction.interval.ms";

  /**
   * Time since last log compaction before a store is considered for log compaction
   */
  public static final String LOG_COMPACTION_THRESHOLD_MS = "log.compaction.threshold.ms";

  /**
   * Version staleness threshold to decide when a store should be nominated for compaction
   */
  public static final String LOG_COMPACTION_VERSION_STALENESS_THRESHOLD_MS =
      "log.compaction.version.staleness.threshold.ms";

  /**
   * Version staleness threshold to decide when a batch-only (non-hybrid) store should be nominated for compaction.
   * A negative value (default {@code -1}) disables log compaction for batch-only stores.
   */
  public static final String LOG_COMPACTION_BATCH_VERSION_STALENESS_THRESHOLD_MS =
      "log.compaction.batch.version.staleness.threshold.ms";

  /**
   * Duplicate key threshold to decide when a store should be nominated for compaction
   */
  public static final String LOG_COMPACTION_DUPLICATE_KEY_THRESHOLD = "log.compaction.duplicate.key.threshold";

  /**
   * When on, the controller moves a store to the {@link #LOG_COMPACTION_BACKUP_STRATEGY} strategy before a scheduled
   * log-compaction repush, so the store's existing backup is not deleted at repush start and survives a failed repush.
   */
  public static final String LOG_COMPACTION_PRESERVE_BACKUP_VERSION_ENABLED =
      "log.compaction.preserve.backup.version.enabled";

  /**
   * The {@link com.linkedin.venice.meta.BackupStrategy} (as its integer id, see
   * {@link com.linkedin.venice.meta.BackupStrategy#getValue()}) applied to a store before a scheduled log-compaction
   * repush when {@link #LOG_COMPACTION_PRESERVE_BACKUP_VERSION_ENABLED} is on. Configurable so the preservation policy
   * can change without a code change. Defaults to {@link com.linkedin.venice.meta.BackupStrategy#KEEP_MIN_VERSIONS}.
   */
  public static final String LOG_COMPACTION_BACKUP_STRATEGY = "log.compaction.backup.strategy";

  /**
   * This config is to indicate the max retention policy we have setup for deprecated jobs currently and in the past.
   * And this is used to decide whether the topic is deprecated or not during topic cleanup.
   *
   * The reason to have this config instead of using {@link #DEPRECATED_TOPIC_RETENTION_MS} since the retention
   * policy for deprecated jobs could change from time to time, and we need to use a max threshold to cover all the
   * historical deprecated job topics.
   */
  public static final String DEPRECATED_TOPIC_MAX_RETENTION_MS = "deprecated.topic.max.retention.ms";

  /**
   * Sleep interval between each topic list fetch from Kafka ZK in TopicCleanup service.
   * We don't want to hit Kafka Zookeeper too frequently.
   */
  public static final String TOPIC_CLEANUP_SLEEP_INTERVAL_BETWEEN_TOPIC_LIST_FETCH_MS =
      "topic.cleanup.sleep.interval.between.topic.list.fetch.ms";
  public static final String TOPIC_CLEANUP_DELAY_FACTOR = "topic.cleanup.delay.factor";

  /** Maximum orphan RT topics checked per cycle. Must be positive. */
  public static final String TOPIC_CLEANUP_MAX_ORPHAN_RT_TOPICS_PER_CYCLE =
      "topic.cleanup.max.orphan.rt.topics.per.cycle";

  /**
   * Whether child controllers mark orphan RT topics in their region with deprecated retention so that
   * TopicCleanupService can delete them later. Disabling it stops new marks; topics already marked stay eligible for
   * deletion.
   */
  public static final String CONTROLLER_ORPHAN_TOPIC_MARKER_ENABLED = "controller.orphan.topic.marker.enabled";

  /** Interval between orphan RT topic marking scans. */
  public static final String CONTROLLER_ORPHAN_TOPIC_MARKER_INTERVAL_MS = "controller.orphan.topic.marker.interval.ms";

  /**
   * The following config is to control the default retention time in milliseconds if it is not specified in store level.
   */
  public static final String CONTROLLER_BACKUP_VERSION_DEFAULT_RETENTION_MS =
      "controller.backup.version.default.retention.ms";

  public static final String CONTROLLER_BACKUP_VERSION_DELETION_SLEEP_MS =
      "controller.backup.version.deletion.sleep.ms";

  /**
   * The minimum delay in milliseconds before any backup version may be deleted after a new
   * current version is promoted. Gives routers and servers time to switch versions before
   * the old backup is removed. Defaults to 1 hour.
   */
  public static final String CONTROLLER_BACKUP_VERSION_MIN_CLEANUP_DELAY_MS =
      "controller.backup.version.min.cleanup.delay.ms";

  /**
   * Retention time in milliseconds for rolled-back versions before they are eligible for deletion.
   * Defaults to 24 hours. This is distinct from {@link #CONTROLLER_BACKUP_VERSION_MIN_CLEANUP_DELAY_MS}
   * (which gates ALL backup version deletions to allow routers to switch versions) and
   * {@link #CONTROLLER_BACKUP_VERSION_DEFAULT_RETENTION_MS} (which controls normal backup retention).
   * Rolled-back versions need a separate, shorter retention because they represent intentional
   * operational actions that operators may want to reverse within a reasonable window.
   */
  public static final String CONTROLLER_ROLLED_BACK_VERSION_RETENTION_MS =
      "controller.rolled.back.version.retention.ms";

  /**
   * The following config is to control whether to enable backup version cleanup based on retention policy or not at cluster level.
   */
  public static final String CONTROLLER_BACKUP_VERSION_RETENTION_BASED_CLEANUP_ENABLED =
      "controller.backup.version.retention.based.cleanup.enabled";

  /**
   * The following config is to control whether to enable backup version cleanup based on router and server current version
   * being served.
   */
  public static final String CONTROLLER_BACKUP_VERSION_METADATA_FETCH_BASED_CLEANUP_ENABLED =
      "controller.backup.version.metadata.fetch.cleanup.enabled";

  /**
   * Whether to automatically create zk shared metadata system store in Controller or not
   */
  public static final String CONTROLLER_ZK_SHARED_META_SYSTEM_SCHEMA_STORE_AUTO_CREATION_ENABLED =
      "controller.zk.shared.metadata.system.schema.store.auto.creation.enabled";

  /**
   * Whether controller should enforce SSL.
   */
  public static final String CONTROLLER_ENFORCE_SSL = "controller.enforce.ssl";

  /**
   * This config specifies if Venice is deployed in a multi-region mode
   */
  public static final String MULTI_REGION = "multi.region";

  /**
   * This config defines the source region name of the admin topic
   */
  public static final String ADMIN_TOPIC_SOURCE_REGION = "admin.topic.source.region";

  /**
   * This following config defines whether admin consumption should be enabled or not, and this config will only control
   * the behavior in Child Controller. This is used for store migration.
   */
  public static final String CHILD_CONTROLLER_ADMIN_TOPIC_CONSUMPTION_ENABLED =
      "child.controller.admin.topic.consumption.enabled";

  /**
   * Whether to enable admin operation system store or not.
   * If yes, controller will register admin operation system store and process admin operations in rollback cases.
   */
  public static final String CONTROLLER_ADMIN_OPERATION_SYSTEM_STORE_ENABLED =
      "controller.admin.operation.system.store.enabled";

  /**
   * This config defines the source region of aggregate hybrid store real-time data when native replication is enabled
   */
  public static final String AGGREGATE_REAL_TIME_SOURCE_REGION = "aggregate.real.time.source.region";

  /**
   * Whether degraded mode is enabled for a cluster, allowing batch pushes to succeed
   * even when some DCs are marked as degraded. Default is false.
   * The value for this config is read from cluster configs in Zk.
   */
  public static final String DEGRADED_MODE_ENABLED = "degraded.mode.enabled";

  /**
   * Whether auto-recovery is enabled when a degraded DC is unmarked.
   * When true, the controller will automatically trigger data recovery for stores
   * with PARTIALLY_ONLINE versions after a DC is unmarked as degraded.
   */
  public static final String DEGRADED_MODE_AUTO_RECOVERY_ENABLED = "degraded.mode.auto.recovery.enabled";

  /**
   * Thread pool size for the degraded mode recovery service.
   * Controls how many store recoveries can run concurrently. Default is 5, which
   * supports typical clusters with tens of stores. Increase for clusters with hundreds
   * of stores to reduce total recovery wall-clock time.
   */
  public static final String DEGRADED_MODE_RECOVERY_THREAD_POOL_SIZE = "degraded.mode.recovery.thread.pool.size";

  /**
   * Whether stores are allowed to be migrated from/to a specific cluster.
   * The value for this config is read from cluster configs in Zk.
   */
  public static final String ALLOW_STORE_MIGRATION = "allow.store.migration";

  /**
   * Whether a cluster in a data center could be wiped. Default is false.
   */
  public static final String ALLOW_CLUSTER_WIPE = "allow.cluster.wipe";

  /**
   * Whether the controller cluster is in a cloud environment. Default is false.
   */
  public static final String CONTROLLER_CLUSTER_HELIX_CLOUD_ENABLED = "controller.cluster.helix.cloud.enabled";

  /**
   * Whether the controller storage cluster is in a cloud environment. Default is false.
   */
  public static final String CONTROLLER_STORAGE_CLUSTER_HELIX_CLOUD_ENABLED =
      "controller.storage.cluster.helix.cloud.enabled";

  /**
   * What cloud environment the controller is in. Maps to {@link org.apache.helix.cloud.constants.CloudProvider}. Default is empty string.
   */
  public static final String CONTROLLER_HELIX_CLOUD_PROVIDER = "controller.helix.cloud.provider";

  /**
   * Sources for retrieving the cloud information. Default is empty list.
   */
  public static final String CONTROLLER_HELIX_CLOUD_INFO_SOURCES = "controller.helix.cloud.info.sources";

  /**
   * Package name of the class that processes the fetching and parsing of cloud information. Default is empty string.
   */
  public static final String CONTROLLER_HELIX_CLOUD_INFO_PROCESSOR_PACKAGE =
      "controller.helix.cloud.info.processor.package";

  /**
   * Name of the class that processes the fetching and parsing of cloud information. Default is empty string.
   */
  public static final String CONTROLLER_HELIX_CLOUD_INFO_PROCESSOR_NAME = "controller.helix.cloud.info.processor.name";

  /**
   * Controller Helix participant deregistration timeout in milliseconds.
   */
  public static final String CONTROLLER_HELIX_PARTICIPANT_DEREGISTRATION_TIMEOUT_MS =
      "controller.helix.participant.deregistration.timeout.ms";

  /**
   * Timeout for a controller's STANDBY to LEADER state transition in milliseconds.
   */
  public static final String CONTROLLER_STANDBY_TO_LEADER_TRANSITION_TIMEOUT_MS =
      "controller.standby.to.leader.transition.timeout.ms";

  /**
   * Number of threads a controller uses to read offline push statuses from ZK and subscribe to their partition status
   * changes when it becomes the leader of a cluster and loads all pushes. With 1, the default, pushes are loaded one at
   * a time. Clusters with thousands of push statuses spend most of the leader initialization in these ZK calls, and
   * the cluster has no ready leader until it finishes.
   */
  public static final String CONTROLLER_PUSH_STATUS_LOAD_THREAD_COUNT = "controller.push.status.load.thread.count";

  /**
   * Base URL for customized health checks triggered by Helix. Default is empty string.
   */
  public static final String CONTROLLER_HELIX_REST_CUSTOMIZED_HEALTH_URL =
      "controller.helix.rest.customized.health.url";

  /**
   * Config that controls whether server cluster in Helix is TOPOLOGY aware or not.
   */
  public static final String CONTROLLER_HELIX_SERVER_CLUSTER_TOPOLOGY_AWARE =
      "controller.helix.server.cluster.topology.aware";

  /**
   * The TOPOLOGY string to use for the server cluster in Helix.
   */
  public static final String CONTROLLER_HELIX_SERVER_CLUSTER_TOPOLOGY = "controller.helix.server.cluster.topology";

  /**
   * The FAULT_ZONE_TYPE string to use for the server cluster in Helix.
   */
  public static final String CONTROLLER_HELIX_SERVER_CLUSTER_FAULT_ZONE_TYPE =
      "controller.helix.server.cluster.fault.zone.type";

  /**
   * Whether to enable graveyard cleanup for batch-only store at cluster level. Default is false.
   */
  public static final String CONTROLLER_STORE_GRAVEYARD_CLEANUP_ENABLED = "controller.store.graveyard.cleanup.enabled";

  /**
   * When store graveyard cleanup is enabled, delete the graveyard znode if it has not been changed for a specific time.
   * Default is 0 min.
   */
  public static final String CONTROLLER_STORE_GRAVEYARD_CLEANUP_DELAY_MINUTES =
      "controller.store.graveyard.cleanup.delay.minutes";

  /**
   * Sleep interval between each graveyard list fetch from ZK in StoreGraveyardCleanup service. Default is 15 min.
   * */
  public static final String CONTROLLER_STORE_GRAVEYARD_CLEANUP_SLEEP_INTERVAL_BETWEEN_LIST_FETCH_MINUTES =
      "controller.store.graveyard.cleanup.sleep.interval.between.list.fetch.minutes";

  /**
   * Minimum time window in seconds that must pass after a store is deleted before it can be recreated.
   * This prevents accidental recreation of recently deleted stores. Default is 21600 seconds (6 hours).
   */
  public static final String CONTROLLER_STORE_RECREATION_AFTER_DELETION_TIME_WINDOW_SECONDS =
      "controller.store.recreation.after.deletion.time.window.seconds";

  /**
   * Whether the superset schema generation in Parent Controller should be done via passed callback or not.
   */
  public static final String CONTROLLER_PARENT_EXTERNAL_SUPERSET_SCHEMA_GENERATION_ENABLED =
      "controller.parent.external.superset.schema.generation.enabled";

  /**
   * Whether to check system store health in parent controller. Default is false.
   */
  public static final String CONTROLLER_PARENT_SYSTEM_STORE_REPAIR_SERVICE_ENABLED =
      "controller.parent.system.store.repair.service.enabled";

  /**
   * Frequency to run system store health check in parent controller. Default is 30 minute (1800s).
   */
  public static final String CONTROLLER_PARENT_SYSTEM_STORE_REPAIR_CHECK_INTERVAL_SECONDS =
      "controller.parent.system.store.repair.check.interval.seconds";

  /**
   * The wait time before validating system store heartbeat during system store health check in parent controller.
   * Default is 10 min.
   */
  public static final String CONTROLLER_PARENT_SYSTEM_STORE_HEARTBEAT_CHECK_WAIT_TIME_SECONDS =
      "controller.parent.system.store.heartbeat.check.wait.time.seconds";

  public static final String CONTROLLER_PARENT_SYSTEM_STORE_VERSION_REFRESH_THRESHOLD_IN_DAYS =
      "controller.parent.system.store.version.refresh.threshold.in.days";

  /**
   * Maximum number of system stores to repair in a single round per cluster. When there are more unhealthy stores
   * than this limit, the excess stores will be deferred to the next round. A negative value (e.g. -1) means
   * unlimited. A value of 0 disables repair entirely: health checking still runs and the bad-store metrics are
   * still updated, but no store is repaired. Default is 50.
   */
  public static final String CONTROLLER_PARENT_SYSTEM_STORE_REPAIR_MAX_PER_ROUND =
      "controller.parent.system.store.repair.max.per.round";

  /**
   * Fully qualified class name of an optional {@code SystemStoreHealthChecker} override. When set, this checker runs
   * to check system store health. Default value is empty, will fall back to {@code HeartbeatBasedSystemStoreHealthChecker}.
   */
  public static final String CONTROLLER_PARENT_SYSTEM_STORE_HEALTH_CHECK_OVERRIDE_CLASS_NAME =
      "controller.parent.system.store.health.check.override.class.name";

  /**
   * Whether to initialize system schemas when controller starts. Default is true.
   */
  public static final String SYSTEM_SCHEMA_INITIALIZATION_AT_START_TIME_ENABLED =
      "system.schema.initialization.at.start.time.enabled";

  /**
   * Whether to register PARTITION_STATE and STORE_VERSION_STATE schemas via
   * ControllerClientBackedSystemSchemaInitializer at controller startup.
   * Requires {@link #SYSTEM_SCHEMA_INITIALIZATION_AT_START_TIME_ENABLED} to also be true.
   * Default: false.
   */
  public static final String CONTROLLER_STATE_PROTOCOL_SCHEMA_STARTUP_REGISTRATION_ENABLED =
      "controller.state.protocol.schema.startup.registration.enabled";

  public static final String KME_REGISTRATION_FROM_MESSAGE_HEADER_ENABLED =
      "kme.registration.from.message.header.enabled";

  /**
   * Configuration flag to enable using the KME-based schema reader for schema evolution.
   * <p>
   * When set to {@code true}, and if all other prerequisites are satisfied
   * (e.g., a valid client is available to fetch schemas from the router or controller),
   * Venice will leverage the KME schema reader to handle schema evolution.
   */
  public static final String KME_SCHEMA_READER_FOR_SCHEMA_EVOLUTION_ENABLED =
      "kme.schema.reader.for.schema.evolution.enabled";

  /**
   * The following config is to control whether to turn on disabled replica enabler service.
   */
  public static final String CONTROLLER_ENABLE_DISABLED_REPLICA_ENABLED = "controller.enable.disabled.replica.enabled";

  public static final String CONTROLLER_DISABLED_REPLICA_ENABLER_INTERVAL_MS =
      "controller.disabled.replica.enabler.interval.ms";

  // Server specific configs
  public static final String LISTENER_PORT = "listener.port";
  public static final String GRPC_READ_SERVER_PORT = "grpc.read.server.port";
  public static final String ENABLE_GRPC_READ_SERVER = "grpc.read.server.enabled";
  public static final String GRPC_SERVER_WORKER_THREAD_COUNT = "grpc.server.worker.thread.count";

  public static final String LISTENER_HOSTNAME = "listener.hostname";

  public static final String DATA_BASE_PATH = "data.base.path";
  public static final String AUTOCREATE_DATA_PATH = "autocreate.data.path";
  public static final String ENABLE_SERVER_ALLOW_LIST = "enable.server.allowlist";
  public static final String MAX_ONLINE_OFFLINE_STATE_TRANSITION_THREAD_NUMBER = "max.state.transition.thread.number";
  public static final String MAX_LEADER_FOLLOWER_STATE_TRANSITION_THREAD_NUMBER =
      "max.leader.follower.state.transition.thread.number";
  public static final String MAX_FUTURE_VERSION_LEADER_FOLLOWER_STATE_TRANSITION_THREAD_NUMBER =
      "max.future.version.leader.follower.state.transition.thread.number";
  public static final String LEADER_FOLLOWER_STATE_TRANSITION_THREAD_POOL_STRATEGY =
      "leader.follower.state.transition.thread.pool.strategy";
  public static final String STORE_WRITER_NUMBER = "store.writer.number";
  public static final String WRITE_PATH_THREAD_PRIORITY = "write.path.thread.priority";
  public static final String SORTED_INPUT_DRAINER_SIZE = "sorted.input.drainer.size";
  public static final String UNSORTED_INPUT_DRAINER_SIZE = "unsorted.input.drainer.size";

  /**
   * How long a drainer may hold a single queue node before it is reported as stalled. Only time spent holding a
   * node counts; a drainer waiting for work is idle, not stalled. Healthy drainers finish a node in
   * milliseconds, so this sits several orders of magnitude above normal.
   *
   * Defaults to 300000 ms. Set to zero or a negative value to disable the background monitor, per-record
   * stall tracking and blocked-time metrics. This is read at construction time; changes require a restart.
   */
  public static final String SERVER_BLOCKED_DRAINER_THRESHOLD_MS = "server.blocked.drainer.threshold.ms";
  public static final String STORE_WRITER_BUFFER_AFTER_LEADER_LOGIC_ENABLED =
      "store.writer.buffer.after.leader.logic.enabled";

  public static final String SERVER_INGESTION_TASK_MAX_IDLE_COUNT = "server.ingestion.task.max.idle.count";
  public static final String STORE_WRITER_BUFFER_MEMORY_CAPACITY = "store.writer.buffer.memory.capacity";
  public static final String STORE_WRITER_BUFFER_NOTIFY_DELTA = "store.writer.buffer.notify.delta";
  public static final String SERVER_REST_SERVICE_STORAGE_THREAD_NUM = "server.rest.service.storage.thread.num";
  public static final String SERVER_NETTY_IDLE_TIME_SECONDS = "server.netty.idle.time.seconds";
  public static final String SERVER_MAX_REQUEST_SIZE = "server.max.request.size";
  public static final String SERVER_SOURCE_TOPIC_OFFSET_CHECK_INTERVAL_MS =
      "server.source.topic.offset.check.interval.ms";
  /**
   * Controls whether replica lag computation should use offsets/positions obtained
   * from consumer metrics.
   *
   * Default: false, since we are moving away from metrics-based lag computation.
   * Set this to true only as a fallback in cases where PubSub broker metadata
   * queries cause performance issues or excessive load.
   */
  public static final String SERVER_USE_METRICS_BASED_POSITION_IN_LAG_COMPUTATION =
      "server.use.metrics.based.position.in.lag.computation";

  /**
   * Controls whether to use upstreamPubSubPosition (with offset fallback) or upstreamOffset
   * when deserializing positions from leader metadata during ingestion.
   *
   * Default: true (use upstreamPubSubPosition with fallback to upstreamOffset).
   * When true, the server will attempt to deserialize the position from upstreamPubSubPosition
   * and fall back to upstreamOffset if deserialization fails or the position is invalid.
   * When false, the server will directly use upstreamOffset without attempting position deserialization.
   *
   * This provides a safety mechanism to revert to offset-only behavior if position deserialization
   * causes issues in production.
   */
  public static final String SERVER_USE_UPSTREAM_PUBSUB_POSITIONS = "server.use.upstream.pubsub.positions";

  /**
   * Feature flag to control whether OffsetRecord should use PubSubPosition deserialization with offset fallback
   * when reading checkpointed positions from PartitionState.
   * When true (default), the server will attempt to deserialize PubSubPosition from wire format bytes
   * and fall back to offset-based position if deserialization fails or the buffer is empty.
   * When false, the server will directly use numeric offsets without attempting position deserialization.
   *
   * This provides a safety mechanism to revert to offset-only behavior if position deserialization
   * causes issues in production when reading checkpointed state.
   */
  public static final String SERVER_USE_CHECKPOINTED_PUBSUB_POSITIONS = "server.use.checkpointed.pubsub.positions";

  /**
   * Controls whether to use the Declaration of Leadership (DoL) mechanism for leader handover
   * of system stores (meta stores, push status stores, etc.).
   *
   * <p>When enabled, the new leader replica will:
   * 1. Produce a Declaration of Leadership message to the local version topic (VT)
   * 2. Wait until it consumes this message back from VT (loopback confirmation)
   * 3. Only then switch to consuming from the leader source topic (remote VT during batch push,
   *    or RT topic for hybrid stores post-EOP)
   *
   * <p>This provides a deterministic guarantee that the leader has successfully written to
   * and consumed from the local VT before transitioning to the leader source topic, eliminating
   * the need for time-based waits.
   *
   * <p>System stores typically benefit more from fast handover due to their critical role in
   * cluster operations. Having a separate config allows independent rollout strategy.
   *
   * Default: true (DoL mechanism enabled for system stores)
   */
  public static final String SERVER_LEADER_HANDOVER_USE_DOL_MECHANISM_FOR_SYSTEM_STORES =
      "server.leader.handover.use.dol.mechanism.for.system.stores";

  /**
   * Controls whether to use the Declaration of Leadership (DoL) mechanism for leader handover
   * of user stores (regular application data stores).
   *
   * <p>When enabled, the new leader replica will:
   * 1. Produce a Declaration of Leadership message to the local version topic (VT)
   * 2. Wait until it consumes this message back from VT (loopback confirmation)
   * 3. Only then switch to consuming from the leader source topic (remote VT during batch push,
   *    or RT topic for hybrid stores post-EOP)
   *
   * <p>This provides a deterministic guarantee that the leader has successfully written to
   * and consumed from the local VT before transitioning to the leader source topic, eliminating
   * the need for time-based waits.
   *
   * <p>Having a separate config from system stores allows independent rollout - typically you
   * would enable DoL for system stores first, validate it works correctly, then roll out to
   * user stores.
   *
   * Default: true (DoL mechanism enabled for user stores)
   */
  public static final String SERVER_LEADER_HANDOVER_USE_DOL_MECHANISM_FOR_USER_STORES =
      "server.leader.handover.use.dol.mechanism.for.user.stores";

  public static final String SERVER_NETTY_GRACEFUL_SHUTDOWN_PERIOD_SECONDS =
      "server.netty.graceful.shutdown.period.seconds";
  public static final String SERVER_NETTY_WORKER_THREADS = "server.netty.worker.threads";
  /**
   * Whether to join a Helix cluster in an UNKNOWN state
   */
  public static final String SERVER_HELIX_JOIN_AS_UNKNOWN = "server.helix.join.as.unknown";

  /**
   * This config key is a misspelling. It is now considered deprecated.
   * @deprecated Use {@link #KAFKA_OVER_SSL}
   */
  @Deprecated
  public static final String SSL_TO_KAFKA_LEGACY = ApacheKafkaProducerConfig.SSL_TO_KAFKA_LEGACY;
  public static final String KAFKA_OVER_SSL = ApacheKafkaProducerConfig.KAFKA_OVER_SSL;
  public static final String SERVER_COMPUTE_THREAD_NUM = "server.compute.thread.num";
  public static final String HYBRID_QUOTA_ENFORCEMENT_ENABLED = "server.hybrid.quota.enforcement.enabled";
  public static final String SERVER_DATABASE_MEMORY_STATS_ENABLED = "server.database.memory.stats.enabled";

  public static final String ROUTER_MAX_READ_CAPACITY = "router.max.read.capacity";
  public static final String ROUTER_QUOTA_CHECK_WINDOW = "router.quota.check.window";

  /**
   * This instructs the router to start running with self signed TLS certificates as opposed to those
   * provided via other properties. This should only be used for testing and defaults to true when running
   * RouterServer.main().
   */
  public static final String ROUTER_USE_LOCAL_SSL_SETTINGS = "router.local.ssl";

  /**
   * This instructs the router to open an ssl port. This defaults to true.
   */
  public static final String ROUTER_ENABLE_SSL = "router.enable.ssl";

  /**
   * Enable automatic removal of old unused schemas. Do not enable unless its baked enough,
   * use admin command to delete old schemas.
   */
  public static final String CONTROLLER_UNUSED_VALUE_SCHEMA_CLEANUP_ENABLED =
      "controller.unused.value.schema.cleanup.enabled";

  public static final String CONTROLLER_UNUSED_SCHEMA_CLEANUP_INTERVAL_SECONDS =
      "controller.unused.schema.cleanup.interval.seconds";

  public static final String CONTROLLER_MIN_SCHEMA_COUNT_TO_KEEP = "controller.min.schema.count.keep";

  public static final String SERVER_REMOTE_INGESTION_REPAIR_SLEEP_INTERVAL_SECONDS =
      "server.remote.ingestion.repair.sleep.interval.seconds";
  /**
   * Whether to enable epoll in rest service layer.
   * This will be a best-effort since epoll support is only available in Linux, not Mac.
   */
  public static final String SERVER_REST_SERVICE_EPOLL_ENABLED = "server.rest.service.epoll.enabled";
  /**
   * Database sync per bytes for transactional mode.
   * This parameter will impact the sync frequency of database after batch push.
   * For BDB-JE transactional mode, it won't matter since BDB-JE will persist every update in the database right away;
   * For RocksDB transactional mode, it will impact the flush frequency of memtable to SST file, and normally we would
   * like to have this config to be comparable to the memtable size;
   *
   * Negative value will disable this threshold.
   */
  public static final String SERVER_DATABASE_SYNC_BYTES_INTERNAL_FOR_TRANSACTIONAL_MODE =
      "server.database.sync.bytes.interval.for.transactional.mode";
  /**
   * Database sync per bytes for deferred-write mode.
   * This parameter will impact the sync frequency of database during batch push.
   * For BDB-JE deferred-write mode, it will impact the sync frequency, but BDB-JE will do auto-flush if the memory is full;
   * For RocksDB deferred-write mode, it will decide the file size of each SST file since every sync invocation will
   * generate a new SST file;
   *
   * Negative value will disable this threshold.
   */
  public static final String SERVER_DATABASE_SYNC_BYTES_INTERNAL_FOR_DEFERRED_WRITE_MODE =
      "server.database.sync.bytes.interval.for.deferred.write.mode";

  /**
   * When load balance happens, a replica could be moved to another storage node.
   * When dropping the existing replica through Helix state transition: 'ONLINE' -> 'OFFLINE' and 'OFFLINE' -> 'DROPPED',
   * a race condition could happen since Router in-memory partition assignment update through Zookeeper
   * is independent from database drop in storage node, so Router could possibly forward the request to the storage node,
   * which has just dropped the partition.
   *
   * To mitigate this issue, we will add a delay in state transition: 'OFFLINE' -> 'DROPPED' to drain all the incoming
   * requests to the to-drop partition, and we will enable error-retry on Router as well.
   * The delay applies to the current version and the newest ONLINE version below it (the backup version), since
   * routers may still query the backup until they observe a version swap. Time already spent OFFLINE counts toward
   * this delay; older and future versions are dropped without this delay. Backup-version draining can be disabled
   * independently via {@link #SERVER_BACKUP_VERSION_GRACEFUL_DROP_ENABLED}.
   */
  public static final String SERVER_PARTITION_GRACEFUL_DROP_DELAY_IN_SECONDS =
      "server.partition.graceful.drop.time.in.seconds";

  /**
   * Enables the graceful drop delay for the newest ONLINE version below current, regardless of when it last served.
   * Defaults to true. Set to false to avoid backup drain waits occupying state-transition threads during cleanup;
   * current-version draining is unaffected. Read at server startup, so changing this setting requires a restart.
   */
  public static final String SERVER_BACKUP_VERSION_GRACEFUL_DROP_ENABLED =
      "server.backup.version.graceful.drop.enabled";

  /**
   * When a BDB partition is dropped, the disk space is not released immediately; a checkpoint is needed to release the disk space;
   * so a cleaner thread is spawned for the entire storage service; the cleaner thread will wake up every few hours and check
   * whether it needs to do a checkpoint; if so, clean up each store sequentially.
   */
  public static final String SERVER_LEAKED_RESOURCE_CLEAN_UP_INTERVAL_IN_MINUTES =
      "server.leaked.resource.clean.up.interval.in.minutes";

  /**
   * Set to true to enable enforcement of quota by the storage node
   */
  public static final String SERVER_QUOTA_ENFORCEMENT_ENABLED = "server.quota.enforcement.enabled";

  /**
   * Set to true to enable disk quota usage based on partitions assignment reported by the storage node
   */
  public static final String SEVER_CALCULATE_QUOTA_USAGE_BASED_ON_PARTITIONS_ASSIGNMENT_ENABLED =
      "server.calculate.quota.usage.based.on.partitions.assignment.enabled";

  /**
   * Number of Read Capacity Units per second that the node can handle across all stores.
   */
  public static final String SERVER_NODE_CAPACITY_RCU = "server.node.capacity.rcu.per.second";

  /**
   * Rate limiter for store version level read quota enforcement.
   */
  public static final String SERVER_STORE_VERSION_QPS_RATE_LIMITER = "server.store.version.qps.rate.limiter";

  /**
   * Rate limiter for storage node level read quota enforcement.
   */
  public static final String SERVER_STORAGE_NODE_RATE_LIMITER = "server.storage.node.rate.limiter";

  /**
   * Server quota enforcement interval in milliseconds.
   */
  public static final String SERVER_QUOTA_ENFORCEMENT_INTERVAL_IN_MILLIS =
      "server.quota.enforcement.interval.in.millis";

  /**
   * Server quota enforcement capacity multiple.
   */
  public static final String SERVER_QUOTA_ENFORCEMENT_CAPACITY_MULTIPLE = "server.quota.enforcement.capacity.multiple";

  /**
   * This config is used to control the maximum records returned by every poll request.
   * So far, Store Ingestion is throttling per poll, so if the configured value is too big,
   * the throttling could be inaccurate and it may impact GC as well.
   *
   * We should try to avoid too many long-lasting objects in JVM to minimize GC overhead.
   */
  public static final String SERVER_KAFKA_MAX_POLL_RECORDS = "server.kafka.max.poll.records";

  /**
   * This config is used to control how many times PubSub consumer would retry polling during ingestion
   * when RetriableException happens.
   */
  public static final String SERVER_PUBSUB_CONSUMER_POLL_RETRY_TIMES =
      "server." + PubSubConstants.PUBSUB_CONSUMER_POLL_RETRY_TIMES;

  /**
   * This config is used to control the backoff time between PubSub consumer poll retries.
   */
  public static final String SERVER_PUBSUB_CONSUMER_POLL_RETRY_BACKOFF_MS =
      "server." + PubSubConstants.PUBSUB_CONSUMER_POLL_RETRY_BACKOFF_MS;

  /**
   * Maximum duration (in milliseconds) to wait for the version information to become available in the store metadata
   * repository before skipping Heartbeat (HB) lag monitor setup activity during state transition.
   */
  public static final String SERVER_MAX_WAIT_FOR_VERSION_INFO_MS_CONFIG = "server.max.wait.for.version.info.ms";

  /**
   * Maximum duration (in milliseconds) to wait for version metadata to become available in the store repository
   * during Helix state transitions. Version metadata may not yet be propagated from ZK when the OFFLINE-to-STANDBY
   * transition fires. This config controls how long to retry with exponential backoff before failing the state
   * transition. Default: 300000 (5 minutes).
   */
  public static final String SERVER_STORE_VERSION_METADATA_WAIT_DURING_STATE_TRANSITION_TIME_MS =
      "server.store.version.metadata.wait.during.state.transition.time.ms";

  /**
   * This config decides the frequency of the disk health check; the disk health check service writes
   * 64KB data to a temporary file in the database directory and read from the file for each health check.
   */
  public static final String SERVER_DISK_HEALTH_CHECK_INTERVAL_IN_SECONDS =
      "server.disk.health.check.interval.in.seconds";

  /**
   * When there is an actual disk failure, health check operation would hang, so this config decides how fast the
   * servers will start reporting unhealthy after the health check stop updating status; however, in order to
   * reduce the possibility of false alerts (for example, the health check updates can be delayed by GC), we couldn't
   * set the timeout too small. Currently by default, the timeout is 30 seconds.
   */
  public static final String SERVER_DISK_HEALTH_CHECK_TIMEOUT_IN_SECONDS =
      "server.disk.health.check.timeout.in.seconds";

  /**
   * This config is used to enable/disable the disk health check service.
   */
  public static final String SERVER_DISK_HEALTH_CHECK_SERVICE_ENABLED = "server.disk.health.check.service.enabled";

  /**
   * Whether to enable fast-avro in compute request path.
   */
  public static final String SERVER_COMPUTE_FAST_AVRO_ENABLED = "server.compute.fast.avro.enabled";

  /**
   * Whether to replace an existing collection-merge (SET_UNION) array element with the incoming element on a conflict,
   * instead of only advancing its replication-metadata timestamp. When two elements are considered equal by Avro's
   * comparison (which excludes {@code order: ignore} fields), the legacy behavior keeps the stored element and drops the
   * incoming element's content in the ignored fields. Enabling this flag applies the incoming element when it wins the
   * conflict (newer timestamp, or equal timestamp with a deterministic full-content tie-break). Active/Active only.
   * Defaults to false to preserve the legacy behavior for controlled rollout.
   */
  public static final String SERVER_AA_COLLECTION_FIELD_ELEMENT_REPLACEMENT_ENABLED =
      "server.aa.collection.field.element.replacement.enabled";

  /**
   * Whether to enable parallel lookup for batch-get.
   */
  public static final String SERVER_ENABLE_PARALLEL_BATCH_GET = "server.enable.parallel.batch.get";

  /**
   * Chunk size of each task for parallel lookup of batch-get.
   */
  public static final String SERVER_PARALLEL_BATCH_GET_CHUNK_SIZE = "server.parallel.batch.get.chunk.size";

  /**
   * The request early termination threshold map:
   * The key will be store name, and the value will be the actual threshold.
   * This config is temporary, and in the long run, we will ask Venice Client to pass the actual timeout to the backend.
   */
  public static final String SERVER_STORE_TO_EARLY_TERMINATION_THRESHOLD_MS_MAP =
      "server.store.to.early.termination.threshold.ms.map";

  /**
   * The following config is used to control the maximum database lookup requests queued, when the queue is full,
   * server will propagate the back pressure to the caller.
   */
  public static final String SERVER_DATABASE_LOOKUP_QUEUE_CAPACITY = "server.database.lookup.queue.capacity";

  /**
   * Check @{@link #SERVER_DATABASE_LOOKUP_QUEUE_CAPACITY} for the explanation.
   * The following config is specifically for compute request.
   */
  public static final String SERVER_COMPUTE_QUEUE_CAPACITY = "server.compute.queue.capacity";

  /**
   * Check the available types in {@literal com.linkedin.venice.config.BlockingQueueType}
   */
  public static final String SERVER_BLOCKING_QUEUE_TYPE = "server.blocking.queue.type";

  /**
   * This config is used to control how much time Server will wait for connection warming from Routers.
   * This is trying to avoid availability issue when router connection warming happens when Server restarts.
   * In theory, this config should be equal to or bigger than {@link #ROUTER_HTTPASYNCCLIENT_CONNECTION_WARMING_NEW_INSTANCE_DELAY_JOIN_MS}.
   */
  public static final String SERVER_ROUTER_CONNECTION_WARMING_DELAY_MS = "server.router.connection.warming.delay.ms";

  /**
   * Consumer pool size per Kafka cluster.
   */
  public static final String SERVER_CONSUMER_POOL_SIZE_PER_KAFKA_CLUSTER =
      "server.consumer.pool.size.per.kafka.cluster";

  public static final String MIN_CONSUMER_IN_CONSUMER_POOL_PER_KAFKA_CLUSTER =
      "min.consumer.in.consumer.pool.per.kafka.cluster";

  /**
   * Whether to enable partition wise balanced shared consumer assignment.
   */
  public static final String SERVER_SHARED_CONSUMER_ASSIGNMENT_STRATEGY = "server.shared.consumer.assignment.strategy";

  /**
   * Whether to enable leaked resource cleanup in storage node.
   * Right now, it only covers leaked storage partitions on disk.
   */
  public static final String SERVER_LEAKED_RESOURCE_CLEANUP_ENABLED = "server.leaked.resource.cleanup.enabled";

  /**
   * Unsubscribe from kakfa topic once a batch-store push finishes
   */
  public static final String SERVER_UNSUB_AFTER_BATCHPUSH = "server.unsub.after.batch.push";

  /**
   * Use a seprate drainer queue for sorted ingestion and un-sorted ingestion.
   */
  public static final String SERVER_DEDICATED_DRAINER_FOR_SORTED_INPUT_ENABLED =
      "server.dedicated.drainer.queue.for.sorted.input.enabled";

  /**
   * A boolean config to specify if we are using Da Vinci client for ingestion. This config will be parsed by
   * isDaVinciConfig variable in VeniceServerConfig. By default, it is false (use Venice Server)
   */
  public static final String INGESTION_USE_DA_VINCI_CLIENT = "ingestion.use.da.vinci.client";

  /**
   * Number of retries allowed for stopConsumptionAndWait() API in StoreIngestionService.
   */
  public static final String SERVER_STOP_CONSUMPTION_TIMEOUT_IN_SECONDS = "server.stop.consumption.timeout.in.seconds";

  public static final String SERVER_DB_READ_ONLY_FOR_BATCH_ONLY_STORE_ENABLED =
      "server.db.read.only.for.batch.only.store.enabled";
  public static final String SERVER_RESET_ERROR_REPLICA_ENABLED = "server.reset.error.replica.enabled";

  /**
   * Config for enable/disable adaptive throttler service feature
   */
  public static final String SERVER_ADAPTIVE_THROTTLER_ENABLED = "server.adaptive.throttler.enabled";

  /**
   * Config for enable/disable blob transfer adaptive throttler feature (when adaptive throttler service is enabled)
   */
  public static final String SERVER_BLOB_TRANSFER_ADAPTIVE_THROTTLER_ENABLED =
      "server.blob.transfer.adaptive.throttler.enabled";

  /**
   * Config for update percentage for blob transfer adaptive throttler
   */
  public static final String SERVER_BLOB_TRANSFER_ADAPTIVE_THROTTLER_UPDATE_PERCENTAGE =
      "server.blob.transfer.adaptive.throttler.update.percentage";

  public static final String SERVER_SKIP_CHECK_AFTER_UNSUB_ENABLED = "server.skip.check.after.unsub.enabled";
  public static final String SERVER_ADAPTIVE_THROTTLER_SIGNAL_IDLE_THRESHOLD =
      "server.adaptive.throttler.signal.idle.threshold";
  public static final String SERVER_ADAPTIVE_THROTTLER_SINGLE_GET_LATENCY_THRESHOLD =
      "server.adaptive.throttler.single.get.latency.threshold";
  public static final String SERVER_ADAPTIVE_THROTTLER_MULTI_GET_LATENCY_THRESHOLD =
      "server.adaptive.throttler.multi.get.latency.threshold";
  public static final String SERVER_ADAPTIVE_THROTTLER_READ_COMPUTE_GET_LATENCY_THRESHOLD =
      "server.adaptive.throttler.read.compute.latency.threshold";

  /**
   * Config to enable parallel resource shutdown operation to speed up overall ingestion task shutdown.
   */
  public static final String SERVER_PARALLEL_RESOURCE_SHUTDOWN_ENABLED = "server.parallel.resource.shutdown.enabled";

  /**
   * Config to control the thread pool size used for parallel ingestion task shutdown.
   * Default is 16 to avoid creating too many threads.
   */
  public static final String SERVER_PARALLEL_SHUTDOWN_THREAD_POOL_SIZE = "server.parallel.shutdown.thread.pool.size";

  /**
   * Config for adaptive throttler signal refresh interval in seconds.
   */
  public static final String SERVER_ADAPTIVE_THROTTLER_SIGNAL_REFRESH_INTERVAL_IN_SECONDS =
      "server.adaptive.throttler.signal.refresh.interval.in.seconds";

  /**
   * A list of JVM arguments for forked child process, separated by semicolon.
   */
  public static final String SERVER_FORKED_PROCESS_JVM_ARGUMENT_LIST = "server.forked.process.jvm.arg.list";

  public static final String SERVER_BATCH_REPORT_END_OF_INCREMENTAL_PUSH_STATUS_ENABLED =
      "server.batch.report.end.of.incremental.push.status.enabled";

  /**
   * This config dictates where the server should write the end of incremental push status.
   */
  public static final String SERVER_INCREMENTAL_PUSH_STATUS_WRITE_MODE = "server.incremental.push.status.write.mode";

  /**
   * whether to enable checksum verification in the ingestion path from kafka to database persistency. If enabled it will
   * keep a running checksum for all and only PUT kafka data message received in the ingestion task and periodically
   * verify it against the key/values saved in the database persistency layer.
   */
  public static final String SERVER_DATABASE_CHECKSUM_VERIFICATION_ENABLED =
      "server.database.checksum.verification.enabled";

  /**
   * Whether to drop a data partition that fails to be restored at storage engine startup, rather than aborting the
   * whole engine bootstrap. When enabled, the on-disk directory of the failed partition is deleted and the partition
   * is re-bootstrapped from scratch via Helix/ingestion on the next startup.
   *
   * The drop is intentionally narrow: only failures that look like partition-local on-disk damage trigger it.
   * For the RocksDB engine that means {@code Status.Code.Corruption}, or {@code Status.Code.IOError} whose status
   * carries a "No such file or directory" message. Environmental failures - disk full, permission denied, lock
   * contention from a concurrent open, generic IO errors - are NOT dropped; they re-throw and abort engine bootstrap
   * so an operator can investigate. Failures while restoring the metadata partition always propagate, regardless
   * of this flag.
   *
   * Default false to preserve fail-fast behavior.
   */
  public static final String SERVER_RESTORE_DROP_BAD_PARTITION_ENABLED = "server.restore.drop.bad.partition.enabled";

  /**
   * Any server config that start with "server.local.consumer.config.prefix" will be used as a customized consumer config
   * for local consumer.
   */
  public static final String SERVER_LOCAL_CONSUMER_CONFIG_PREFIX = "server.local.consumer.config.prefix.";

  /**
   * Any server config that start with "server.remote.consumer.config.prefix" will be used as a customized consumer config
   * for remote consumer.
   */
  public static final String SERVER_REMOTE_CONSUMER_CONFIG_PREFIX = "server.remote.consumer.config.prefix.";

  /**
   * Whether to enable to check the RocksDB storage type used to open the RocksDB storage engine and how it was built.
   * Having different storage types (BlockBasedTable and PlainTable) in read ops and write ops may lead to corruption of
   * RocksDB storage and crash of servers.
   */
  public static final String SERVER_ROCKSDB_STORAGE_CONFIG_CHECK_ENABLED =
      "server.rocksdb.storage.config.check.enabled";

  /**
   * This config is used to control how much time we should wait before cleaning up the corresponding ingestion task
   * when an non-existing topic is discovered.
   * The reason to introduce this config is that `consumer#listTopics` could only guarantee eventual consistency, so
   * `consumer#listTopics` not returning the topic doesn't mean the topic doesn't exist in Kafka.
   * If `consumer#listTopics` still doesn't return the topic after the configured delay, Venice SN will unsubscribe the topic,
   * and fail the corresponding ingestion job.
   */
  public static final String SERVER_SHARED_CONSUMER_NON_EXISTING_TOPIC_CLEANUP_DELAY_MS =
      "server.shared.cosnumer.non.existing.topic.cleanup.delay.ms";

  /**
   * This config will determine whether live update will be suppressed. When the feature is turned on, ingestion will stop
   * once a partition is ready to serve; after Da Vinci client restarts or server restarts, if local data exists, ingestion
   * will not start in Da Vinci or report ready-to-serve immediately without ingesting new data in Venice.
   */
  public static final String FREEZE_INGESTION_IF_READY_TO_SERVE_OR_LOCAL_DATA_EXISTS =
      "freeze.ingestion.if.ready.to.serve.or.local.data.exists";

  /**
   * Whether to print logs that are used for troubleshooting only.
   */
  public static final String SERVER_DEBUG_LOGGING_ENABLED = "server.debug.logging.enabled";

  /**
   * Number of value schemas for which fast avro classes are generated for read-compute stores before push completion
   * is reported.
   */
  public static final String SERVER_NUM_SCHEMA_FAST_CLASS_WARMUP = "server.num.schema.fast.class.warmup";

  /**
   * Timeout duration of schema generation for fast class warmup period
   */
  public static final String SERVER_SCHEMA_FAST_CLASS_WARMUP_TIMEOUT = "server.schema.fast.class.warmup.timeout";

  /**
   * The following 3 configs define controller url, d2 service name and d2 zk host in the region that server is located.
   * Either url or d2 configs must be specified if {@link #SYSTEM_SCHEMA_INITIALIZATION_AT_START_TIME_ENABLED} is true.
   */
  public static final String LOCAL_CONTROLLER_URL = "local.controller.url";
  public static final String LOCAL_CONTROLLER_D2_SERVICE_NAME = "local.controller.d2.service.name";
  public static final String LOCAL_D2_ZK_HOST = "local.d2.zk.host";

  // Router specific configs
  // TODO the config names are same as the names in application.src, some of them should be changed to keep consistent
  // TODO with controller and server.
  public static final String LISTENER_SSL_PORT = "listener.ssl.port";
  public static final String HEARTBEAT_TIMEOUT = "heartbeat.timeout";
  public static final String HEARTBEAT_CYCLE = "heartbeat.cycle";
  public static final String MAX_READ_CAPACITY = "max.read.capacity";
  public static final String SSL_TO_STORAGE_NODES = "sslToStorageNodes";
  /**
   * After this amount of time, DDS Router will retry once for the slow storage node request.
   *
   * Practically, we need to manually select the threshold (e.g. P95) for retrying based on latency metrics.
   */
  public static final String ROUTER_LONG_TAIL_RETRY_FOR_SINGLE_GET_THRESHOLD_MS =
      "router.long.tail.retry.for.single.get.threshold.ms";

  /**
   * After this amount of time, DDS Router will retry once for the slow storage node request.
   *
   * The configured format will be like this way:
   * "1-10:20,11-50:50,51-200:80,201-:1000"
   *
   * Let me explain the config by taking one example:
   * If the request key count for a batch-get request is '32', and it fails into this key range: [11-50], so the retry
   * threshold for this batch-get request is 50ms.
   *
   * That is a limitation here:
   * The retry threshold is actually for each scatter-gather request, but this config is not strictly with the actual key count
   * inside each scatter-gather request, which means even if there is only one key in a scatter-gather request with
   * the above example, Router will wait for 50ms to retry this scatter-gather request.
   *
   * For now, it is not big issue since for now we mostly want to use this config to skip the storage node, which
   * is experiencing long GC pause.
   * So coarse-grained config should be good enough.
   *
   */
  public static final String ROUTER_LONG_TAIL_RETRY_FOR_BATCH_GET_THRESHOLD_MS =
      "router.long.tail.retry.for.batch.get.threshold.ms";

  /**
   * Whether to enable smart long tail retry logic, and this logic is only useful for batch-get retry currently.
   * This feature is used to avoid the unnecessary retries in the following scenarios:
   * 1. Router is suffering long GC pause, no matter whether Storage Node is fast or not;
   * 2. The retried Storage Node is slow according to the original request;
   *
   * For case 1, unnecessary retries will make Router GC behavior even worse;
   * For case 2, unnecessary retries to the slow Storage Node will make the slow Storage Node even slower, and the
   * overall latency won't be improved;
   *
   * For case 1, here is how smart retry works:
   * 1. When the delay between the retry request and the original request is over {@link #ROUTER_LONG_TAIL_RETRY_FOR_BATCH_GET_THRESHOLD_MS}
   *   + {@link #ROUTER_SMART_LONG_TAIL_RETRY_ABORT_THRESHOLD_MS}, smart retry logic will treat the current Router to be
   *   in bad state (long GC pause or too busy), the retry request will be aborted;
   * 2.{@link #ROUTER_SMART_LONG_TAIL_RETRY_ABORT_THRESHOLD_MS} is the way to measure whether Router is in good state or not,
   *   and need to be tuned in prod;
   *
   * For case 2, the retry request will be aborted if the original request to the same storage node hasn't returned,
   * and the slowness measurement is inside one request when scatter-gathering.
   */
  public static final String ROUTER_SMART_LONG_TAIL_RETRY_ENABLED = "router.smart.long.tail.retry.enabled";

  /**
   * This config is used to tune the smart long-tail retry logic to avoid unnecessary retries,
   * check more details: {@link #ROUTER_SMART_LONG_TAIL_RETRY_ENABLED}
   */
  public static final String ROUTER_SMART_LONG_TAIL_RETRY_ABORT_THRESHOLD_MS =
      "router.smart.long.tail.retry.abort.threshold.ms";

  /**
   * This config is used to limit the maximum retries in route unit.
   * In large batch-get/compute cluster, when enabling long-tail retry, in the worst scenarios, Router could trigger a
   * retry storm since each route could retry independently.
   * This config is used to specify the maximum retry in route unit.
   * If the configured value is 1, it means the current request will at most one route.
   * This could mitigate the latency issue in most of the case since the chance to have multiple slow storage nodes is low,
   * also even with unlimited retries, it won't help since multiple replicas for the same partition are in a degraded state.
   */
  public static final String ROUTER_LONG_TAIL_RETRY_MAX_ROUTE_FOR_MULTI_KEYS_REQ =
      "router.long.tail.retry.max.route.for.multi.keys.req";

  /**
   * The max key count allowed in one multi-get request.
   * For now, it is configured in host level, and we could consider to configure it in store level.
   */
  public static final String ROUTER_MAX_KEY_COUNT_IN_MULTIGET_REQ = "router.max.key_count.in.multiget.req";
  public static final String ROUTER_CONNECTION_LIMIT = "router.connection.limit";
  public static final String ROUTER_CONNECTION_HANDLE_MODE = "router.connection.handle.mode";
  /**
   * The http client pool size being used in one Router;
   */
  public static final String ROUTER_HTTP_CLIENT_POOL_SIZE = "router.http.client.pool.size";

  /**
   * Config to control the Netty IO thread count for the Router Server
   */
  public static final String ROUTER_IO_WORKER_COUNT = "router.io.worker.count";
  /**
   * The max connection number per route (to one storage node);
   */
  public static final String ROUTER_MAX_OUTGOING_CONNECTION_PER_ROUTE = "router.max.outgoing.connection.per.route";
  /**
   * The max connection number in one Router to storage nodes;
   */
  public static final String ROUTER_MAX_OUTGOING_CONNECTION = "router.max.outgoing.connection";

  /**
   * This config is used to bound the pending request.
   * Without this config, the accumulated requests in Http Async Client could grow unlimitedly,
   * which would put Router in a non-recoverable state because of long GC pause introduced
   * by the increasing memory usage.
   *
   * If the incoming request exceeds this configured threshold, Router will return 503 (Service Unavailable).
   */
  public static final String ROUTER_MAX_PENDING_REQUEST = "router.max.pending.request";

  /**
   * This config is used to define the routing strategy for multi-key requests.
   * Please check {@literal VeniceMultiKeyRoutingStrategy} to find available routing strategy.
   */
  public static final String ROUTER_MULTI_KEY_ROUTING_STRATEGY = "router.multi.key.routing.strategy";

  /**
   * Helix group selection strategy when Helix assisted routing is enabled.
   * Available strategies listed here: {@literal HelixGroupSelectionStrategyEnum}.
   */
  public static final String ROUTER_HELIX_ASSISTED_ROUTING_GROUP_SELECTION_STRATEGY =
      "router.helix.assisted.routing.group.selection.strategy";

  /**
   * In-band ramp exponent {@code m} for the {@literal LATENCY_ADAPTIVE} Helix group selection strategy: shapes
   * the skew ramp between the stay-even and full-skew thresholds ({@code 1.0} is linear). Only consumed when the
   * group selection strategy is {@literal LATENCY_ADAPTIVE}.
   */
  public static final String ROUTER_HELIX_GROUP_SKEW_RAMP_EXPONENT = "router.helix.group.skew.ramp.exponent";

  /**
   * Per-key-count-bucket full-skew threshold table for the {@literal LATENCY_ADAPTIVE} Helix group selection strategy,
   * in the same grammar as {@link #ROUTER_LONG_TAIL_RETRY_FOR_BATCH_GET_THRESHOLD_MS}
   * (e.g. {@code "1-5:15,6-20:30,21-150:50,151-500:100,501-:500"}): each range's value is that bucket's full-skew
   * threshold in ms, and the stay-even threshold is derived from it via {@link #ROUTER_HELIX_GROUP_EVEN_UNTIL_FRACTION}.
   * The strategy tracks and skews latency per key-count bucket so a host that is fast for small batches but slow for
   * large ones is routed accordingly. When unset it defaults to the long-tail-retry batch-get thresholds
   * ({@link #ROUTER_LONG_TAIL_RETRY_FOR_BATCH_GET_THRESHOLD_MS}) so the two slow-host-avoidance features share one
   * source of truth rather than a separate hardcoded set. Only consumed when the group selection strategy is
   * {@literal LATENCY_ADAPTIVE}.
   */
  public static final String ROUTER_HELIX_GROUP_LATENCY_ADAPTIVE_BATCH_GET_THRESHOLD_MS =
      "router.helix.group.latency.adaptive.batch.get.threshold.ms";

  /**
   * Fraction of each bucket's full-skew threshold used as that bucket's stay-even threshold, for the
   * {@literal LATENCY_ADAPTIVE} path configured via {@link #ROUTER_HELIX_GROUP_LATENCY_ADAPTIVE_BATCH_GET_THRESHOLD_MS}.
   * Must be in {@code (0, 1)}. Only consumed when the group selection strategy is {@literal LATENCY_ADAPTIVE}.
   */
  public static final String ROUTER_HELIX_GROUP_EVEN_UNTIL_FRACTION = "router.helix.group.even.until.fraction";

  /**
   * Minimum number of latency samples a group must have in a key-count bucket before its average is acted on, for the
   * {@literal LATENCY_ADAPTIVE} path; below it the bucket is treated as not yet measured for that group and
   * routing stays even there, so a thin, noisy bucket does not skew routing. Must be {@code >= 0}. Only consumed when
   * the group selection strategy is {@literal LATENCY_ADAPTIVE}.
   */
  public static final String ROUTER_HELIX_GROUP_MIN_SAMPLE_COUNT = "router.helix.group.min.sample.count";

  public static final String ROUTER_PER_STORE_ROUTER_QUOTA_BUFFER = "router.per.store.router.quota.buffer";

  /**
   * Whether to enable customized dns cache in router or not.
   * This is mostly to address slow DNS lookup issue.
   */
  public static final String ROUTER_DNS_CACHE_ENABLED = "router.dns.cache.enabled";

  /**
   * The host matching the configured host pattern will be cached if {@link #ROUTER_DNS_CACHE_ENABLED} is true.
   */
  public static final String ROUTE_DNS_CACHE_HOST_PATTERN = "router.dns.cache.host.pattern";

  /**
   * Refresh interval of cached dns entries if {@link #ROUTER_DNS_CACHE_ENABLED} is true.
   */
  public static final String ROUTER_DNS_CACHE_REFRESH_INTERVAL_MS = "router.dns.cache.refresh.interval.ms";

  /**
   * Whether the router use netty http client or apache http async client
   */
  public static final String ROUTER_STORAGE_NODE_CLIENT_TYPE = "router.storage.node.client.type";

  /**
   * Netty graceful shutdown period considering the following factors:
   * 1. D2 de-announcement could take some time;
   * 2. Client could take some  time to receive/apply the zk update event from D2 server about router shutdown;
   * 3. Router needs some time to handle already-received client requests;
   */
  public static final String ROUTER_NETTY_GRACEFUL_SHUTDOWN_PERIOD_SECONDS =
      "router.netty.graceful.shutdown.period.seconds";

  public static final String ROUTER_CLIENT_DECOMPRESSION_ENABLED = "router.client.decompression.enabled";

  /**
   * Socket timeout config for the connection manager from router to server
   */
  public static final String ROUTER_SOCKET_TIMEOUT = "router.socket.timeout";

  /**
   * Timeout for building a new connection from router to server
   */
  public static final String ROUTER_CONNECTION_TIMEOUT = "router.connection.timeout";

  /**
   * Whether to enable the cleanup of the idle connections to storage node.
   * Recently, we are seeing latency spike because of new connection setup, and we hope the total available connections will be
   * more stable by disabling the idle connection cleanup.
   * The potential long-term solutions could be connection warm-up for HTTP/1.1 or adopting HTTP/2
   */
  public static final String ROUTER_IDLE_CONNECTION_TO_SERVER_CLEANUP_ENABLED =
      "router.idle.connection.to.server.cleanup.enabled";

  /**
   * The idle threshold for cleaning up the connections to storage node.
   */
  public static final String ROUTER_IDLE_CONNECTION_TO_SERVER_CLEANUP_THRESHOLD_MINS =
      "router.idle.connection.to.server.cleanup.threshold.mins";

  /**
   * The following config controls how long the server with full pending queue will be taken OOR.
   */
  public static final String ROUTER_FULL_PENDING_QUEUE_SERVER_OOR_MS = "router.full.pending.queue.server.oor.ms";

  /**
   * Connection warming feature for httpasynclient.
   * So far, it only works when Router starts and runs in http-client-per-route mode, and it will try to warm up {@link #ROUTER_MAX_OUTGOING_CONNECTION_PER_ROUTE}
   * connections per route.
   */
  public static final String ROUTER_HTTPASYNCCLIENT_CONNECTION_WARMING_ENABLED =
      "router.httpasyncclient.connection.warming.enabled";

  /**
   * When Router starts, for a given route, the following config controls the warming up speed to minimize the impact to storage nodes.
   */
  public static final String ROUTER_HTTPASYNCCLIENT_CONNECTION_WARMING_SLEEP_INTERVAL_MS =
      "router.httpasyncclient.connection.warming.sleep.interval.ms";

  /**
   * When the available connections in an httpasyncclient is below the low water mark, the connection warming service will try to
   * spin up a new client to replace it.
   * In theory, this config must be lower than  {@link #ROUTER_MAX_OUTGOING_CONNECTION_PER_ROUTE}.
   */
  public static final String ROUTER_HTTPASYNCCLIENT_CONNECTION_WARMING_LOW_WATER_MARK =
      "router.httpasyncclient.connection.warming.low.water.mark";

  /**
   * Connection warming executor thread num.
   */
  public static final String ROUTER_HTTPASYNCCLIENT_CONNECTION_WARMING_EXECUTOR_THREAD_NUM =
      "router.httpasyncclient.connection.warming.executor.thread.num";

  /**
   * For the new instance (Storage Node) detected by Router, the following config defines how much delay because of connection warming it could tolerate.
   * If the connection warming takes longer than it, Router will put it in to serve online traffic by creating a new client without connection warming.
   */
  public static final String ROUTER_HTTPASYNCCLIENT_CONNECTION_WARMING_NEW_INSTANCE_DELAY_JOIN_MS =
      "router.httpasyncclient.connection.warming.new.instance.delay.join.ms";

  /**
   * This config is used to control the socket timeout for connection warming requests.
   * In some cases, we would like to have different(maybe longer timeout) than the regular requests considering the deployment procedure,
   * and the connection warming requests could be very instensive.
   */
  public static final String ROUTER_HTTPAYSNCCLIENT_CONNECTION_WARMING_SOCKET_TIMEOUT_MS =
      "router.httpasyncclient.connection.warming.socket.timeout.ms";

  /**
   * Whether to enable async start in Router startup procedure.
   * The reason to introduce this feature is that in some env, the dependent services could be started out of order.
   *
   * IMPORTANT: enabling this feature won't guarantee that a successful restarted Router will be in a healthy state,
   * since async start will exit later if it detects any errors.
   */
  public static final String ROUTER_ASYNC_START_ENABLED = "router.async.start.enabled";

  /**
   * Venice uses a helix cluster to assign controllers to each named venice cluster.  This is the number of controllers
   * assigned to each venice cluster.  Should normally be 3; one leader controller and 2 standby controllers.
   * */
  public static final String CONTROLLER_CLUSTER_REPLICA = "controller.cluster.replica";

  /**
   * This is the minimum number of Kafka topics that are guaranteed to be preserved by the leaky topic clean
   * up routine. The topics with the highest version numbers will be favored by this preservative behavior.
   * All other topics (i.e.: those with smaller version numbers) which Venice does not otherwise know about
   * from its metadata will be considered leaked resources and thus be eligible for clean up.
   *
   * A value greater than zero is recommended for Storage Node to not run into UNKNOWN_TOPIC_OR_PARTITION issues
   *
   * N.B.: A known limitation of this preservation setting is that during store deletion, if a topic has been
   * leaked recently due to an aborted push, then there is an edge case where that topic may leak forever.
   * This leak does not happen if the latest store-versions are successful pushes, rather than failed ones.
   * Furthermore, if a store with the same name is ever re-created, then the clean up routine would resume
   * and clean up the older leaky topics successfully. This edge case is deemed a small enough concern for
   * now, though it could be addressed with a more significant redesign of the replication pipeline.
   */
  public static final String MIN_NUMBER_OF_UNUSED_KAFKA_TOPICS_TO_PRESERVE =
      "min.number.of.unused.kafka.topics.to.preserve";

  /**
   * This is the number of fully-functional store-versions we wish to maintain. All resources of these versions
   * will be preserved (Helix resource, Storage Node data, Kafka topic, replication streams, etc.), and a swap
   * to these versions should be possible at all times.
   *
   * This setting must be set to 1 or greater.
   */
  public static final String MIN_NUMBER_OF_STORE_VERSIONS_TO_PRESERVE = "min.number.of.store.versions.to.preserve";

  /** Whether current controller is parent or not */
  public static final String CONTROLLER_PARENT_MODE = "controller.parent.mode";

  /**
   * This config specifies the state of the region of the parent controller.
   *
   * The region can be in one of the following states:
   * ACTIVE: the parent controller in the region is serving requests.
   * PASSIVE: the parent controller in the region is rejecting requests.
   *
   * By default, this is set to ACTIVE.
   */
  public static final String CONTROLLER_PARENT_REGION_STATE = "controller.parent.region.state";

  /**
   * This config is used to control how many errored topics we are going to keep in parent cluster.
   * This is mostly used to investigate the Kafka missing message issue.
   * If the issue gets resolved, we could change this config to be '0'.
   */
  public static final String PARENT_CONTROLLER_MAX_ERRORED_TOPIC_NUM_TO_KEEP =
      "parent.controller.max.errored.topic.num.to.keep";

  /**
   * Only required when controller.parent.mode=true
   * This prefix specifies the location of every child cluster that is being fed by this parent cluster.
   * The format for key/value would be like "key=child.cluster.url.dc-0, value=url1;url2;url3"
   * the cluster name should be human-readable, ex: dc-0
   * the url should be of the form http://host:port
   * Note that every cluster name supplied must also be specified in the child.cluster.allowlist in order to be included
   * */
  public static final String CHILD_CLUSTER_URL_PREFIX = "child.cluster.url.";

  /**
   * Similar to {@link ConfigKeys#CHILD_CLUSTER_URL_PREFIX} but with D2 ZK url.
   */
  public static final String CHILD_CLUSTER_D2_PREFIX = "child.cluster.d2.zkHost.";

  /**
   * Config prefix for Kafka bootstrap url in all child fabrics; parent controllers need to know the
   * Kafka url in all fabrics for native replication.
   */
  public static final String CHILD_DATA_CENTER_KAFKA_URL_PREFIX = "child.data.center.kafka.url";

  /**
   * D2 Service name for the child controllers in local datacenter
   */
  public static final String CHILD_CLUSTER_D2_SERVICE_NAME = "child.cluster.d2.service.name";

  /**
   * D2 Service name for cluster discovery
   */
  public static final String CLUSTER_DISCOVERY_D2_SERVICE = "cluster.discovery.d2.service";

  /**
   * The default source fabric used for native replication
   */
  public static final String NATIVE_REPLICATION_SOURCE_FABRIC = "native.replication.source.fabric";

  /**
   * The default source fabric used for native replication for batch only stores.
   */
  public static final String NATIVE_REPLICATION_SOURCE_FABRIC_AS_DEFAULT_FOR_BATCH_ONLY_STORES =
      "native.replication.source.fabric.as.default.for.batch.only.stores";

  /**
   * The default source fabric used for native replication for hybrid stores.
   */
  public static final String NATIVE_REPLICATION_SOURCE_FABRIC_AS_DEFAULT_FOR_HYBRID_STORES =
      "native.replication.source.fabric.as.default.for.hybrid.stores";

  /**
   * We will use this config to determine whether we should enable incremental push for hybrid active-active user stores.
   * If this config is set to true, we will enable incremental push for hybrid active-active user stores.
   */
  public static final String ENABLE_INCREMENTAL_PUSH_FOR_HYBRID_ACTIVE_ACTIVE_USER_STORES =
      "enable.incremental.push.for.hybrid.active.active.user.stores";

  /**
   * We will use this config to determine whether we should enable separate real-time topic for incremental push enabled stores.
   * If this config is set to true, we will enable separate real-time topic for incremental push enabled stores.
   */
  public static final String ENABLE_SEPARATE_REAL_TIME_TOPIC_FOR_STORE_WITH_INCREMENTAL_PUSH =
      "enable.separate.real.time.topic.for.store.with.incremental.push";

  /**
   * We will use this config to determine whether we should enable partial update for hybrid active-active user stores.
   * If this config is set to true, we will enable partial update for hybrid active-active user stores whose latest value
   * schema meets partial update feature requirement.
   */
  public static final String ENABLE_PARTIAL_UPDATE_FOR_HYBRID_ACTIVE_ACTIVE_USER_STORES =
      "enable.partial.update.for.hybrid.active.active.user.stores";

  /**
   * We will use this config to determine whether we should enable partial update for hybrid non-active-active user stores.
   * If this config is set to true, we will enable partial update for hybrid active-active user stores whose latest value
   * schema meets partial update feature requirement.
   */
  public static final String ENABLE_PARTIAL_UPDATE_FOR_HYBRID_NON_ACTIVE_ACTIVE_USER_STORES =
      "enable.partial.update.for.hybrid.non.active.active.user.stores";

  /**
   * The highest priority source fabric selection config, specified in parent controller.
   */
  public static final String EMERGENCY_SOURCE_REGION = "emergency.source.region";

  // go/inclusivecode deprecated(alias="child.cluster.allowlist")
  @Deprecated
  public static final String CHILD_CLUSTER_WHITELIST = "child.cluster.whitelist";

  /**
   * Only required when controller.parent.mode=true
   * This is a comma-separated allowlist of cluster names used in the keys with the child.cluster.url prefix.
   *
   * Example, if we have the following child.cluster.url keys:
   *
   * child.cluster.url.cluster1=...
   * child.cluster.url.cluster2=...
   * child.cluster.url.cluster3=...
   *
   * And we want to use all three cluster, then we set
   *
   * child.cluster.allowlist=cluster1,cluster2,cluster3
   *
   * If we only want to use clusters 1 and 3 we can set
   *
   * child.cluster.allowlist=cluster1,cluster3
   *
   */
  public static final String CHILD_CLUSTER_ALLOWLIST = "child.cluster.allowlist";

  // go/inclusivecode deprecated(alias="native.replication.fabric.allowlist")
  @Deprecated
  public static final String NATIVE_REPLICATION_FABRIC_WHITELIST = "native.replication.fabric.whitelist";

  /**
   * Previously {@link #CHILD_CLUSTER_ALLOWLIST} is used to also represent the allowlist of source fabrics
   * for native replication; however, the final migration plan decides that a Kafka cluster in parent fabric
   * can also be the source fabric, so the below config is introduced to represent all potential source
   * fabrics for native replication.
   */
  public static final String NATIVE_REPLICATION_FABRIC_ALLOWLIST = "native.replication.fabric.allowlist";
  /**
   * A list of potential parent fabrics. Logically, there is only one parent fabric; during native replication
   * migration, there will be two Kafka clusters in parent fabric, so we need two fabric names to represent
   * the two different Kafka cluster url.
   *
   * TODO: deprecate this config after native replication migration is complete.
   */
  public static final String PARENT_KAFKA_CLUSTER_FABRIC_LIST = "parent.kafka.cluster.fabric.list";

  /**
   * A list of regions that are source(s) of the Active/Active real time replication. When running in a multi-region
   * mode, this list should contain region names where the Venice server should consume from when it accepts the
   * TS (TopicSwitch) message.
   * Example value of this config: "dc-0, dc-1, dc-2".
   */
  public static final String ACTIVE_ACTIVE_REAL_TIME_SOURCE_FABRIC_LIST = "active.active.real.time.source.fabric.list";

  /**
   * When the parent controller receives an admin write operation, it replicates that message to the admin kafka stream.
   * After replication the parent controller consumes the message from the stream and processes it there.  This is the
   * timeout for waiting until that consumption happens.
   * */
  public static final String PARENT_CONTROLLER_WAITING_TIME_FOR_CONSUMPTION_MS =
      "parent.controller.waiting.time.for.consumption.ms";

  /**
   * The maximum time allowed for worker threads to execute admin messages in one cycle. A cycle is the processing of
   * delegated admin messages by some number of worker thread(s) defined by {@code ADMIN_CONSUMPTION_MAX_WORKER_THREAD_POOL_SIZE}.
   * Each worker thread will try to empty the queue for a store before moving on to process admin messages for another
   * store. The cycle is completed either by finishing all delegated admin messages or timing out with this config.
   * TODO: Note that the timeout is for all stores in the cycle and not individual stores. Meaning that some stores may starve.
   */
  public static final String ADMIN_CONSUMPTION_CYCLE_TIMEOUT_MS = "admin.consumption.cycle.timeout.ms";

  /**
   * The maximum number of threads allowed in the pool for executing admin messages.
   */
  public static final String ADMIN_CONSUMPTION_MAX_WORKER_THREAD_POOL_SIZE =
      "admin.consumption.max.worker.thread.pool.size";

  /**
   * This factor is used to estimate potential push size. VPJ reducer multiplies it
   * with total record size and compares it with store storage quota
   * TODO: it will be moved to Store metadata if we allow stores have various storage engine types.
   */
  public static final String STORAGE_ENGINE_OVERHEAD_RATIO = "storage.engine.overhead.ratio";

  // go/inclusivecode deprecated(alias="enable.offline.push.ssl.allowlist")
  @Deprecated
  public static final String ENABLE_OFFLINE_PUSH_SSL_WHITELIST = "enable.offline.push.ssl.whitelist";
  /**
   * The switcher to enable/disable the allowlist of ssl offline pushes. If we disable the allowlist here, depends on
   * the config "SSL_TO_KAFKA", all pushes will be secured by SSL or none of pushes will be secured by SSL.
   */
  public static final String ENABLE_OFFLINE_PUSH_SSL_ALLOWLIST = "enable.offline.push.ssl.allowlist";

  // go/inclusivecode deprecated(alias="enable.hybrid.push.ssl.allowlist")
  @Deprecated
  public static final String ENABLE_HYBRID_PUSH_SSL_WHITELIST = "enable.hybrid.push.ssl.whitelist";
  /**
   * The switcher to enable/disable the allowlist of ssl hybrid pushes including both batch and near-line pushes for
   * that store. If we disable the allowlist here, depends on the config "SSL_TO_KAFKA", all pushes will be secured by
   * SSL or none of pushes will be secured by SSL.
   */
  public static final String ENABLE_HYBRID_PUSH_SSL_ALLOWLIST = "enable.hybrid.push.ssl.allowlist";

  // go/inclusivecode deprecated(alias="push.ssl.allowlist")
  @Deprecated
  public static final String PUSH_SSL_WHITELIST = "push.ssl.whitelist";

  /**
   * Allowlist of stores which are allowed to push data with SSL.
   */
  public static final String PUSH_SSL_ALLOWLIST = "push.ssl.allowlist";

  /**
   * Whether to block storage requests on the non-ssl port.  Will still allow metadata requests on the non-ssl port
   * and will log storage requests on the non-ssl port even if set to false;
   */
  public static final String ENFORCE_SECURE_ROUTER = "router.enforce.ssl";

  public static final String HELIX_REBALANCE_ALG = "helix.rebalance.alg";

  /**
   * The replication factor to set for admin topics.
   */
  public static final String ADMIN_TOPIC_REPLICATION_FACTOR = "admin.topic.replication.factor";

  public static final String SERVER_DISK_FULL_THRESHOLD = "disk.full.threshold";

  /**
   * The minimum ratio of future version disk size to current version disk size.
   * If the future version's disk usage drops below this ratio of the current version's disk usage,
   * an alert metric will be emitted. For example, a value of 0.5 means an alert fires when the
   * future version is less than 50% of the current version's size.
   * Default value is 0.5 (50%).
   */
  public static final String SERVER_VERSION_SWAP_DISK_SIZE_DROP_ALERT_THRESHOLD =
      "server.version.swap.disk.size.drop.alert.threshold";

  /**
   * If a request is slower than this, it will be reported as tardy in the router metrics
   */
  public static final String ROUTER_SINGLEGET_TARDY_LATENCY_MS = "router.singleget.tardy.latency.ms";
  public static final String ROUTER_MULTIGET_TARDY_LATENCY_MS = "router.multiget.tardy.latency.ms";
  public static final String ROUTER_COMPUTE_TARDY_LATENCY_MS = "router.compute.tardy.latency.ms";

  /**
   * Threshold in milliseconds for logging slow scatter requests.
   * When a scatter request exceeds this threshold, detailed information will be logged
   * to help debug high P99 latency issues.
   */
  public static final String ROUTER_SLOW_SCATTER_REQUEST_THRESHOLD_MS = "router.slow.scatter.request.threshold.ms";

  public static final String ROUTER_ENABLE_READ_THROTTLING = "router.enable.read.throttling";

  /**
   * This config is for {@literal LeakedCompletableFutureCleanupService}.
   * Polling interval.
   */
  public static final String ROUTER_LEAKED_FUTURE_CLEANUP_POLL_INTERVAL_MS =
      "router.leaked.future.cleanup.poll.interval.ms";
  /**
   * This config is for {@literal LeakedCompletableFutureCleanupService}.
   * If the CompletableFuture stays in current service beyonds the configured threshold,
   * {@literal LeakedCompletableFutureCleanupService} will complete it exceptionally.
   */
  public static final String ROUTER_LEAKED_FUTURE_CLEANUP_THRESHOLD_MS = "router.leaked.future.cleanup.threshold.ms";

  /**
   * The name of the cluster that the internal store for storing push job details records belongs to.
   */
  public static final String PUSH_JOB_STATUS_STORE_CLUSTER_NAME = "controller.push.job.status.store.cluster.name";

  /**
   * The name of the cluster that the internal store for storing controller parent metadata belongs to.
   */
  public static final String PARENT_CONTROLLER_METADATA_STORE_CLUSTER_NAME =
      "parent.controller.metadata.store.cluster.name";

  /**
   * The most-significant-bits of the producer GUID used by {@code VenicePushJob} encoded as a {@code long}.
   */
  public static final String PUSH_JOB_GUID_MOST_SIGNIFICANT_BITS = "push.job.guid.most.significant.bits";

  /**
   * The least-significant-bits of the producer GUID used by {@code VenicePushJob} encoded as a {@code long}.
   */
  public static final String PUSH_JOB_GUID_LEAST_SIGNIFICANT_BITS = "push.job.guid.least.significant.bits";

  /**
   * Flag to indicate whether to perform add version and start of ingestion via the admin protocol.
   */
  public static final String CONTROLLER_ADD_VERSION_VIA_ADMIN_PROTOCOL = "controller.add.version.via.admin.protocol";

  public static final String CONTROLLER_EARLY_DELETE_BACKUP_ENABLED = "controller.early.delete.backup.enabled";

  /**
   * Flag to enable the participant message store setup and write operations to the store.
   */
  public static final String PARTICIPANT_MESSAGE_STORE_ENABLED = "participant.message.store.enabled";

  /**
   * The name of the cluster that should host the special stores used to serve system schemas.
   */
  public static final String CONTROLLER_SYSTEM_SCHEMA_CLUSTER_NAME = "controller.system.schema.cluster.name";

  /**
   * The name of the cluster that should host the special stores used to serve system schemas.
   * This config is same as {@link #CONTROLLER_SYSTEM_SCHEMA_CLUSTER_NAME}, since this config will be used
   * in various Venice Components, so we remove the `controller` prefix to avoid confusion.
   * TODO: deprecate {@link #CONTROLLER_SYSTEM_SCHEMA_CLUSTER_NAME}
   */
  public static final String SYSTEM_SCHEMA_CLUSTER_NAME = "system.schema.cluster.name";

  /**
   * Flag to enable the controller to send kill push job helix messages to the storage node upon consuming kill push job
   * admin messages.
   */
  @Deprecated
  public static final String ADMIN_HELIX_MESSAGING_CHANNEL_ENABLED = "admin.helix.messaging.channel.enabled";

  /**
   * Minimum delay between each cycle where the storage node polls the participant message store to see if any of its
   * ongoing push job has been killed.
   */
  public static final String PARTICIPANT_MESSAGE_CONSUMPTION_DELAY_MS = "participant.message.consumption.delay.ms";

  public static final String ROUTER_STATEFUL_HEALTHCHECK_ENABLED = "router.stateful.healthcheck.enabled";

  /**
   * Enable latency-based routing for host selection.
   * When enabled, uses average response latency as the criterion with a 1.5x spectrum
   * threshold among the healthy host list. Ref AVG_LATENCY_SPECTRUM_FOR_HOST_SELECTION
   *
   * When disabled (default), uses pending request count to decide on the host selection
   * among the healthy host list.
   *
   * Note: Healthy host list is based on VeniceHostHealth#isHostHealthy.
   */
  public static final String ROUTER_LATENCY_BASED_ROUTING_ENABLED = "router.latency.based.routing.enabled";

  /**
  * Maximum number of pending router request per storage node after which router concludes that host to be unhealthy
  * and stops sending further request to it..
  */
  public static final String ROUTER_UNHEALTHY_PENDING_CONNECTION_THRESHOLD_PER_ROUTE =
      "router.unhealthy.pending.connection.threshold.per.host";

  /**
   * This is the threshold for pending request queue depth per storage node after which router resumes sending requests once a storage node
   * which was previously marked unhealthy due to high ROUTER_UNHEALTHY_PENDING_CONNECTION_THRESHOLD_PER_ROUTE
   */
  public static final String ROUTER_PENDING_CONNECTION_RESUME_THRESHOLD_PER_ROUTE =
      "router.pending.connection.resume.threshold.per.host";

  /**
   * Enables HttpAsyncClient allocation per storage node.
   */
  public static final String ROUTER_PER_NODE_CLIENT_ENABLED = "router.per.node.client.enabled";

  public static final String ROUTER_PER_NODE_CLIENT_THREAD_COUNT = "router.per.node.client.thread.count";

  /**
   * Whether to support http/2 inbound request.
   * When this feature is enabled, the Router will support both http/1.1 and http/2.
   */
  public static final String ROUTER_HTTP2_INBOUND_ENABLED = "router.http2.inbound.enabled";

  /**
   * Indicates the maximum number of concurrent streams that the sender will allow.  This limit is
   * directional: it applies to the number of streams that the sender permits the receiver to create.
   */
  public static final String ROUTER_HTTP2_MAX_CONCURRENT_STREAMS = "router.http2.max.concurrent.streams";

  /**
   * Indicates the size of the largest frame payload that the sender is willing to receive, in octets.
   */
  public static final String ROUTER_HTTP2_MAX_FRAME_SIZE = "router.http2.max.frame.size";

  /**
   * Indicates the sender's initial window size (in octets) for stream-level flow control.
   */
  public static final String ROUTER_HTTP2_INITIAL_WINDOW_SIZE = "router.http2.initial.window.size";

  /**
   * Allows the sender to inform the remote endpoint of the maximum size of the header compression
   * table used to decode header blocks, in octets.
   */
  public static final String ROUTER_HTTP2_HEADER_TABLE_SIZE = "router.http2.header.table.size";

  /**
   * This advisory setting informs a peer of the maximum size of header list that the sender is
   * prepared to accept, in octets.  The value is based on the uncompressed size of header fields,
   * including the length of the name and value in octets plus an overhead of 32 octets for each
   * header field.
   */
  public static final String ROUTER_HTTP2_MAX_HEADER_LIST_SIZE = "router.http2.max.header.list.size";

  /**
   * Whether to enable openssl in the Router http client when talking to server.
   */
  public static final String ROUTER_HTTP_CLIENT_OPENSSL_ENABLED = "router.http.client.openssl.enabled";

  /**
   * In Leader/Follower state transition model, in order to avoid split brain problem (multiple leaders) as much as possible,
   * the newly promoted leader should keep checking whether there is any new messages from the old leader in the version
   * topic, and wait for some time (5 minutes by default) after the last message consumed before switching to leader role
   * and potential starts producing to the version topic. Basically, the wait time could help us avoid the scenario that
   * more than one replica is producing to the version topic.
   */
  public static final String SERVER_PROMOTION_TO_LEADER_REPLICA_DELAY_SECONDS =
      "server.promotion.to.leader.replica.delay.seconds";

  /**
   * The system store, such as replica status related requires fast leadership fail over to avoid the stable info in
   * system store, which could affect the request routing in the read path.
   * Since we do have a way to correct the unordered data if it really happens, such as produce a full snapshot
   * periodically, but the freshness is very important.
   */
  public static final String SERVER_SYSTEM_STORE_PROMOTION_TO_LEADER_REPLICA_DELAY_SECONDS =
      "server.system.store.promotion.to.leader.replica.delay.seconds";

  /**
   * Whether to support http/2 inbound request.
   * When this feature is enabled, the server will support both http/1.1 and http/2.
   */
  public static final String SERVER_HTTP2_INBOUND_ENABLED = "server.http2.inbound.enabled";

  /**
   * Indicates the maximum number of concurrent streams that the sender will allow.  This limit is
   * directional: it applies to the number of streams that the sender permits the receiver to create.
   */
  public static final String SERVER_HTTP2_MAX_CONCURRENT_STREAMS = "server.http2.max.concurrent.streams";

  /**
   * Indicates the size of the largest frame payload that the sender is willing to receive, in octets.
   */
  public static final String SERVER_HTTP2_MAX_FRAME_SIZE = "server.http2.max.frame.size";

  /**
   * Indicates the sender's initial window size (in octets) for stream-level flow control.
   */
  public static final String SERVER_HTTP2_INITIAL_WINDOW_SIZE = "server.http2.initial.window.size";

  /**
   * Allows the sender to inform the remote endpoint of the maximum size of the header compression
   * table used to decode header blocks, in octets.
   */
  public static final String SERVER_HTTP2_HEADER_TABLE_SIZE = "server.http2.header.table.size";

  /**
   * This advisory setting informs a peer of the maximum size of header list that the sender is
   * prepared to accept, in octets.  The value is based on the uncompressed size of header fields,
   * including the length of the name and value in octets plus an overhead of 32 octets for each
   * header field.
   */
  public static final String SERVER_HTTP2_MAX_HEADER_LIST_SIZE = "server.http2.max.header.list.size";

  /**
   * This config defines whether SSL is enabled in controller.
   */
  public static final String CONTROLLER_SSL_ENABLED = "controller.ssl.enabled";

  /**
   * Flag to indicate if the controller cluster leader will be amongst one of the local Helix as a library controllers
   * or a Helix as a service controller running remotely.
   */
  public static final String CONTROLLER_CLUSTER_LEADER_HAAS = "controller.cluster.leader.haas.enabled";

  /**
   * The super cluster name for HAAS. This config is required if HAAS is enabled for the creation of helix clusters.
   */
  public static final String CONTROLLER_HAAS_SUPER_CLUSTER_NAME = "controller.haas.super.cluster.name";

  /**
   * Router-only config that controls request-key-size metrics. It is off by default because collecting per-key sizes
   * adds work to the critical read path.
   */
  public static final String KEY_VALUE_PROFILING_ENABLED = "key.value.profiling.enabled";

  /*
   * Flag to indicate if venice clusters' leader will be amongst one of the local Helix as a library controllers
   * or a Helix as a service controller running remotely.
   */
  public static final String VENICE_STORAGE_CLUSTER_LEADER_HAAS = "venice.cluster.leader.haas.enabled";

  /**
   * A config specifies which partitioning scheme should be used by VenicePushJob.
   */
  public static final String PARTITIONER_CLASS = "partitioner.class";

  /**
   * A unique id that can represent this instance
   */
  public static final String INSTANCE_ID = "instance.id";

  /**
   * Maximum time allowed for router to download dictionary from Storage nodes.
   */
  public static final String ROUTER_DICTIONARY_RETRIEVAL_TIME_MS = "router.dictionary.retrieval.time.ms";

  /**
   * Number of threads that the Router will use to wait for dictionary to download from storage nodes and process it.
   */
  public static final String ROUTER_DICTIONARY_PROCESSING_THREADS = "router.dictionary.processing.threads";

  /**
   * A config that determines whether to use Helix customized view for hybrid store quota
   */
  public static final String HELIX_HYBRID_STORE_QUOTA_ENABLED = "helix.hybrid.store.quota.enabled";

  /**
   * A time after which a bad SSD will trigger server shutdown.
   */
  public static final String SERVER_SHUTDOWN_DISK_UNHEALTHY_TIME_MS = "server.shutdown.ssd.unhealthy.time.ms";

  /**
   * Turns on early router throttling before allocating most of the router resources.
   */
  public static final String ROUTER_EARLY_THROTTLE_ENABLED = "router.early.throttle.enabled";

  /**
   *  Disable router heart-beat job which marks hosts as unhealthy.
   */
  public static final String ROUTER_HEART_BEAT_ENABLED = "router.heart.beat.enabled";

  /**
   * HttpClient5 pool size.
   */
  public static final String ROUTER_HTTP_CLIENT5_POOL_SIZE = "router.http.client5.pool.size";

  /**
   * Total IO thread count for HttpClient5 pool.
   */
  public static final String ROUTER_HTTP_CLIENT5_TOTAL_IO_THREAD_COUNT = "router.http.client5.total.io.thread.count";

  /**
   * Whether to skip the cipher check when using Httpclient5.
   */
  public static final String ROUTER_HTTP_CLIENT5_SKIP_CIPHER_CHECK_ENABLED =
      "router.http.client5.skip.cipher.check.enabled";

  /**
   * Number of IO threads used for AHAC client.
   */
  public static final String ROUTER_HTTPASYNCCLIENT_CLIENT_POOL_THREAD_COUNT =
      "router.httpasyncclient.client.pool.io.thread.count";

  /** Maximum number of times controller will automatically reset an error partition for the current/serving version
   * to mitigate impact of transient or long running issues during re-balance or restart.
   */
  public static final String ERROR_PARTITION_AUTO_RESET_LIMIT = "error.partition.auto.reset.limit";

  /**
   * The delay between each cycle where we iterate over all applicable resources and their partition to reset error
   * partitions and collect data on the effectiveness of previous resets.
   */
  public static final String ERROR_PARTITION_PROCESSING_CYCLE_DELAY = "error.partition.processing.cycle.delay";

  /**
   * Delay between each cycle where the checker will iterate over existing topics that are yet to be truncated and poll
   * their job status until they reach terminal state to ensure version topics in parent fabric are truncated in a
   * timely manner.
   */
  public static final String TERMINAL_STATE_TOPIC_CHECK_DELAY_MS = "controller.terminal.state.topic.check.delay.ms";

  /**
   * A config for Da-Vinci clients to use system store based repositories or Zk based repositories.
   */
  public static final String CLIENT_USE_SYSTEM_STORE_REPOSITORY = "client.use.system.store.repository";

  /**
   * The refresh interval for system store repositories that rely on periodic polling.
   */
  public static final String CLIENT_SYSTEM_STORE_REPOSITORY_REFRESH_INTERVAL_SECONDS =
      "client.system.store.repository.refresh.interval.seconds";

  /**
   * A config for Da-Vinci clients to use request based metadata repository. This will enable the client to retrieve metadata
   * directly from the server zk-cache.
   */
  public static final String CLIENT_USE_REQUEST_BASED_METADATA_REPOSITORY =
      "client.use.request.based.metadata.repository";

  /**
   * Test only config used to disable parent topic truncation upon job completion. This is needed because kafka cluster
   * in test environment is shared between parent and child controllers. Truncating topic upon completion will confuse
   * child controllers in certain scenarios.
   */
  public static final String CONTROLLER_DISABLE_PARENT_TOPIC_TRUNCATION_UPON_COMPLETION =
      "controller.disable.parent.topic.truncation.upon.completion";

  /**
   * ZooKeeper address of d2 client.
   */
  public static final String D2_ZK_HOSTS_ADDRESS = "r2d2Client.zkHosts";

  /**
   * Config to control if push status store is enabled and should be initialized
   */
  public static final String PUSH_STATUS_STORE_ENABLED = "push.status.store.enabled";

  // Config to check whether the offline push will also monitor Da Vinci push status.
  public static final String DAVINCI_PUSH_STATUS_SCAN_ENABLED = "davinci.push.status.scan.enabled";

  // Config to determine the Da Vinci push status scanning interval in seconds.
  public static final String DAVINCI_PUSH_STATUS_SCAN_INTERVAL_IN_SECONDS =
      "davinci.push.status.scan.interval.in.seconds";

  // Config to determine the Da Vinci push status scanning worker thread number.
  public static final String DAVINCI_PUSH_STATUS_SCAN_THREAD_NUMBER = "davinci.push.status.scan.thread.number";

  /**
   * Max retry when not receiving any DaVinci status report.
   * This is mainly for testing purpose since in local integration test, the push job runs too fast in the backend,
   * and no DaVinci status report will mark the push job succeed right away.
   */
  public static final String DAVINCI_PUSH_STATUS_SCAN_NO_REPORT_RETRY_MAX_ATTEMPTS =
      "davinci.push.status.scan.no.report.retry.max.attempts";

  // Config to control how many DVC replica instances are allowed to be offline before failing VPJ push.
  public static final String DAVINCI_PUSH_STATUS_SCAN_MAX_OFFLINE_INSTANCE_COUNT =
      "davinci.push.status.scan.max.offline.instance.count";

  // Config to control how much percentage of DVC replica instances are allowed to be offline before failing VPJ push.
  public static final String DAVINCI_PUSH_STATUS_SCAN_MAX_OFFLINE_INSTANCE_RATIO =
      "davinci.push.status.scan.max.offline.instance.ratio";

  // this is a host-level config to decide whether bootstrap a blob transfer manager for the host
  public static final String BLOB_TRANSFER_MANAGER_ENABLED = "blob.transfer.manager.enabled";

  // this is a host-level config to decide if bootstrap from blob transfer for venice server
  // the store level config is controlled by BLOB_TRANSFER_IN_SERVER_ENABLED.
  public static final String BLOB_TRANSFER_RECEIVER_SERVER_POLICY = "blob.transfer.receiver.server.policy";

  // this is a config to decide whether the snapshot is expired and need to be recreated.
  public static final String BLOB_TRANSFER_SNAPSHOT_RETENTION_TIME_IN_MIN =
      "blob.transfer.snapshot.retention.time.in.min";
  // this is a config to decide the max allowed concurrent snapshot user per host level, it is used to limit how many
  // requests can be concurrently served for a host globally.
  public static final String BLOB_TRANSFER_MAX_CONCURRENT_SNAPSHOT_USER = "blob.transfer.max.concurrent.snapshot.user";
  // this is a config to decide the upper bound of the per-chunk size (in bytes) used when streaming a snapshot file
  // to a peer during blob transfer. The server picks min(this value, max(16KB, fileLength / 4)) as the actual chunk
  // size, so this config only caps the ceiling; it does not change the 16KB floor. Tune this down to keep large
  // chunks poolable by Netty's heap arena (see io.netty.allocator.maxOrder) at the cost of more, smaller writes.
  public static final String BLOB_TRANSFER_MAX_CHUNK_SIZE_BYTES = "blob.transfer.max.chunk.size.bytes";
  // this is a config to decide whether blob transfer channels allocate from a Netty PooledByteBufAllocator of their
  // own rather than the process-wide default, so their memory usage becomes attributable to blob transfer. The chunk
  // size is unchanged, so the same allocations stay poolable either way.
  // The two pools are additive to the default one and never release the first chunk they reserve per arena, which is
  // negligible at the 128KB chunk -Dio.netty.allocator.maxOrder=4 produces and hundreds of MB at Netty's stock 16MB
  // chunk, so do not enable this where that property is unset.
  public static final String BLOB_TRANSFER_DEDICATED_ALLOCATOR_ENABLED = "blob.transfer.dedicated.allocator.enabled";
  // this is a config to decide the max allowed concurrent blob receive replicas per host level, it is used to limit how
  // many
  // replicas can be concurrently receiving blobs for a host globally.
  public static final String BLOB_TRANSFER_MAX_CONCURRENT_BLOB_RECEIVE_REPLICAS =
      "blob.transfer.max.concurrent.blob.receive.replicas";
  // this is a config to cap how many replicas may hold a blob transfer receive channel at the same time. It bounds a
  // different quantity than BLOB_TRANSFER_MAX_CONCURRENT_BLOB_RECEIVE_REPLICAS above, which sizes the fetch executor's
  // thread pool: a fetch worker hands the transfer to a Netty event loop and returns within milliseconds, so the pool
  // is free again long before the bytes stop arriving, and in-flight channels can outnumber its threads several times
  // over. The receiver's direct memory scales with the channels that are streaming, so this is the one that bounds it.
  // A value of 0 or less leaves the count unbounded.
  public static final String BLOB_TRANSFER_MAX_CONCURRENT_IN_FLIGHT_RECEIVE_REPLICAS =
      "blob.transfer.max.concurrent.in.flight.receive.replicas";
  // this is a config to decide max file transfer timeout time in minutes in server side.
  public static final String BLOB_TRANSFER_MAX_TIMEOUT_IN_MIN = "blob.transfer.max.timeout.in.min";
  // this is a config to decide the max file receive timeout time in minutes in client side.
  public static final String BLOB_RECEIVE_MAX_TIMEOUT_IN_MIN = "blob.receive.max.timeout.in.min";
  // This is a config to set the reader idle timeout (in seconds) on the client side to handle scenarios where the
  // server shuts down before transfer completes.
  public static final String BLOB_RECEIVE_READER_IDLE_TIME_IN_SECONDS = "blob.receive.reader.idle.time.in.seconds";
  // This is a config to decide the max allowed offset lag to use pubsub, even if the blob transfer is enable.
  public static final String BLOB_TRANSFER_DISABLED_OFFSET_LAG_THRESHOLD =
      "blob.transfer.disabled.offset.lag.threshold";
  /**
   * This is a config to decide the max allowed time lag to use pubsub, even if the blob transfer is enable.
   * If the config is non-positive, this means the feature is disabled.
   */
  public static final String BLOB_TRANSFER_DISABLED_TIME_LAG_THRESHOLD_IN_MINUTES =
      "blob.transfer.disabled.time.lag.threshold.in.minutes";
  // This is a freshness in sec to measure the connectivity between the peers,
  // if the connectivity is not fresh, then retry the connection.
  public static final String BLOB_TRANSFER_PEERS_CONNECTIVITY_FRESHNESS_IN_SECONDS =
      "blob.transfer.peers.connectivity.freshness.in.seconds";
  // Number of Netty worker (event-loop) threads for the blob transfer client. Blob transfer is not latency sensitive,
  // so when unset this defaults to max(4, 20% of available processors) rather than Netty's default of 2 * available
  // processors. Any explicitly configured value of 4 or below is clamped up to 4; values above 4 are used as-is.
  public static final String BLOB_TRANSFER_CLIENT_NETTY_WORKER_THREADS = "blob.transfer.client.netty.worker.threads";
  // This is the maximum allowed read speed (in bytes per sec) for the Netty client when receiving data from the remote
  // peer.
  public static final String BLOB_TRANSFER_CLIENT_READ_LIMIT_BYTES_PER_SEC =
      "blob.transfer.client.read.limit.bytes.per.sec";
  // This is the maximum allowed write speed (in bytes per sec) for the file transfer service when sending out data to
  // the remote peer.
  public static final String BLOB_TRANSFER_SERVICE_WRITE_LIMIT_BYTES_PER_SEC =
      "blob.transfer.service.write.limit.bytes.per.sec";

  // This is the cleanup interval in mins for the blob transfer snapshot. Every interval, the snapshot will be cleaned
  // up.
  public static final String BLOB_TRANSFER_SNAPSHOT_CLEANUP_INTERVAL_IN_MINS =
      "blob.transfer.snapshot.cleanup.interval.in.mins";

  // Enable ssl for the blob transfer
  public static final String BLOB_TRANSFER_SSL_ENABLED = "blob.transfer.ssl.enabled";

  // Enable acl for the blob transfer between Da Vinci peers, or server peers
  public static final String BLOB_TRANSFER_ACL_ENABLED = "blob.transfer.acl.enabled";

  /**
   * This is the server host-level flag -- when true and the blob transfer service is enabled, the Venice
   * server accepts blob transfer requests from (Da Vinci /
   * Stateful CDC) clients. Defaults to false.
   */
  public static final String SERVER_BLOB_TRANSFER_ACCEPT_CLIENT_REQUEST_ENABLED =
      "server.blob.transfer.accept.client.request.enabled";

  // Client-side flag: when true, after peer-to-peer (client) blob discovery finds no usable peer, the
  // Stateful CDC / Da Vinci client falls back to requesting the blob from a Venice server. Defaults to false.
  public static final String DAVINCI_BLOB_TRANSFER_SERVER_FALLBACK_ENABLED =
      "davinci.blob.transfer.server.fallback.enabled";

  // Server-side hard cap, as a percentage of the host blob-transfer budget
  // (BLOB_TRANSFER_MAX_CONCURRENT_SNAPSHOT_USER), that client-origin transfers may occupy. Server-origin
  // (server-to-server) transfers are not capped and may use the full budget. Defaults to 25.
  public static final String SERVER_BLOB_TRANSFER_CLIENT_CAPACITY_PERCENT =
      "server.blob.transfer.client.capacity.percent";

  /**
   * Whether to register the per-store Tehuti blob transfer metrics ({@code <store>_current}, {@code <store>_future}
   * and {@code <store>_total}). When false, none of them is registered; the blob transfer OpenTelemetry metrics are
   * not affected. Default is true.
   */
  public static final String SERVER_BLOB_TRANSFER_TEHUTI_METRICS_ENABLED =
      "server.blob.transfer.tehuti.metrics.enabled";

  // Port used by peer-to-peer transfer service. It should be used by both server and client
  public static final String DAVINCI_P2P_BLOB_TRANSFER_SERVER_PORT = "davinci.p2p.blob.transfer.server.port";
  // Ideally this config should NOT be used but for testing purpose on a single host, we need to separate the ports.
  public static final String DAVINCI_P2P_BLOB_TRANSFER_CLIENT_PORT = "davinci.p2p.blob.transfer.client.port";

  /**
   * When true, DVC clients in non-target regions subscribe to a future version immediately at version
   * creation (paused after Start-Of-Push) and resume once targetRegionPromoted=true arrives, so VPJ
   * naturally waits for all DVCs everywhere before completing. When false (default), non-target-region
   * DVC clients use the legacy behavior: subscribe only when the version reaches VersionStatus.ONLINE.
   * Only has an effect for stores with targetSwapRegion configured.
   */
  public static final String DAVINCI_PAUSED_SIT_ENABLED = "davinci.paused.sit.enabled";

  public static final String CONTROLLER_ZK_SHARED_DAVINCI_PUSH_STATUS_SYSTEM_SCHEMA_STORE_AUTO_CREATION_ENABLED =
      "controller.zk.shared.davinci.push.status.system.schema.store.auto.creation.enabled";

  /**
   * Interval for Da Vinci clients to send heartbeats.
   */
  public static final String PUSH_STATUS_STORE_HEARTBEAT_INTERVAL_IN_SECONDS =
      "push.status.store.heartbeat.interval.seconds";

  /**
   * Config to control what's the suffix for Da Vinci instance which is reporting push status and heartbeats. By default,
   * it is process PID if not specified, but note that PID is subject to change upon instance restart.
   */
  public static final String PUSH_STATUS_INSTANCE_NAME_SUFFIX = "push.status.instance.name.suffix";

  /**
   * The expiration timeout. If an instance not sending heartbeats for over the expiration
   * time, it will be considered as stale.
   */
  public static final String PUSH_STATUS_STORE_HEARTBEAT_EXPIRATION_TIME_IN_SECONDS =
      "push.status.store.heartbeat.expiration.seconds";

  /**
   * when enabled, Da Vinci Clients returns specific status codes to indicate the type of ingestion failure
   * rather than a generic {@link com.linkedin.venice.pushmonitor.ExecutionStatus#ERROR}
   */
  public static final String USE_DA_VINCI_SPECIFIC_EXECUTION_STATUS_FOR_ERROR =
      "use.da.vinci.specific.execution.status.for.error";

  /**
   * When enabled, allows the use of the getProgressPercentage() method in TopicManager.
   * This is disabled by default as it can be expensive to compute.
   */
  public static final String POSITIONAL_PROGRESS_LOGGING_ENABLED = "positional.progress.logging.enabled";

  /**
   * If the config value is non-negative, da-vinci client will batch push statues among all partitions into one single
   * update events; DaVinciPushStatusUpdateTask will check the push status across all partitions in the same DaVinci
   * node, and decide whether to send a status update event. This config controls the interval between each check.
   */
  public static final String DAVINCI_PUSH_STATUS_CHECK_INTERVAL_IN_MS = "davinci.push.status.check.interval.in.ms";

  /**
   * Config to control the number of threads used for DNS resolution.
   * If the value is positive, DNS resolution would be done before SSL handshake between clients and a router.
   * 0 will disable the dns resolution but does not affect the SSL handshake.
   */
  public static final String ROUTER_RESOLVE_THREADS = "router.resolve.threads";

  /**
   * Config to control the queue capacity for the thread pool executor used for DNS resolution.
   */
  public static final String ROUTER_RESOLVE_QUEUE_CAPACITY = "router.resolve.queue.capacity";

  /**
   * Config to control the maximum number of concurrent DNS resolutions that can be done by the router.
   */
  public static final String ROUTER_MAX_CONCURRENT_SSL_HANDSHAKES = "router.max.concurrent.ssl.handshakes";

  /**
   * Config to control whether Router will do ip spoofing check or not.
   */
  public static final String ROUTER_CLIENT_IP_SPOOFING_CHECK_ENABLED = "router.client.ip.spoofing.check.enabled";

  /**
   * Config to control the maximum number of attempts to resolve a client host name before giving up.
   */
  public static final String ROUTER_CLIENT_RESOLUTION_RETRY_ATTEMPTS = "router.client.resolution.retry.attempts";

  /**
   * Config to control the backoff time between each resolution retry.
   */
  public static final String ROUTER_CLIENT_RESOLUTION_RETRY_BACKOFF_MS = "router.client.resolution.retry.backoff.ms";

  /**
   * Config to control the queue capacity for the thread pool executor used for ssl handshake between clients and a router.
   */
  public static final String ROUTER_CLIENT_SSL_HANDSHAKE_QUEUE_CAPACITY = "router.client.ssl.handshake.queue.capacity";

  /**
   * Lease timeout for leaving quota disabled for a router. If quota was disabled through an API, it will be reset after
   * lease expiry.
   */
  public static final String ROUTER_READ_QUOTA_THROTTLING_LEASE_TIMEOUT_MS =
      "router.read.quota.throttling.lease.timeout.ms";

  /**
   * The delay in ms between each synchronization attempt between the Venice store acls and its corresponding system
   * store acls if any synchronization is needed.
   */
  public static final String CONTROLLER_SYSTEM_STORE_ACL_SYNCHRONIZATION_DELAY_MS =
      "controller.system.store.acl.synchronization.delay.ms";

  /**
   * This config defines the sleep interval in leaked push status clean up service.
   */
  public static final String LEAKED_PUSH_STATUS_CLEAN_UP_SERVICE_SLEEP_INTERVAL_MS =
      "leaked.push.status.clean.up.service.interval.ms";

  /**
   * This config defines the allowed linger time for a leaked resource.
   */
  public static final String LEAKED_RESOURCE_ALLOWED_LINGER_TIME_MS = "leaked.resource.allowed.linger.time.ms";

  /**
   *
   */
  public static final String CONTROLLER_DISABLE_PARENT_REQUEST_TOPIC_FOR_STREAM_PUSHES =
      "controller.disable.parent.request.topic.for.stream.pushes";

  /**
   * Config to enable overriding PubSub bootstrap servers for stream push jobs based on source grid fabric.
   * When enabled, if a source grid fabric is specified in the request, the controller will use the
   * PubSub bootstrap servers for that fabric instead of the default local Kafka cluster.
   */
  public static final String CONTROLLER_ENABLE_STREAM_PUSH_SOURCE_GRID_FABRIC_OVERRIDE =
      "controller.enable.stream.push.source.grid.fabric.override";

  public static final String CONTROLLER_DEFAULT_READ_QUOTA_PER_ROUTER = "controller.default.read.quota.per.router";

  /**
   * This config will specify the region name of a controller; the region name can be customized by Venice internal.
   */
  public static final String LOCAL_REGION_NAME = "local.region.name";

  /**
   * This config controls whether to make an empty push to materialize meta system store for newly created user stores
   * if possible.
   */
  public static final String CONTROLLER_AUTO_MATERIALIZE_META_SYSTEM_STORE =
      "controller.auto.materialize.meta.system.store";

  /**
   *
   */
  public static final String CONTROLLER_AUTO_MATERIALIZE_DAVINCI_PUSH_STATUS_SYSTEM_STORE =
      "controller.auto.materialize.davinci.push.status.system.store";

  // --- Alternative PubSub backend configs (per-cluster, per-topic-type) ---
  // Each per-topic flag falls back to the umbrella CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_ALL.
  // This lets operators enable all topic types at once (all=true) and selectively disable
  // individual ones, or ramp each type independently without touching the others.

  /** Enable alternative pubsub backend for ALL topic types. Default: false */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_ALL = "controller.pubsub.alternative.backend.all";

  /** Create meta system store version topics using alternative pubsub backend. Default: false */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_META_SYSTEM_STORE_VT =
      "controller.pubsub.alternative.backend.meta.system.store.vt";

  /** Create meta system store RT topics using alternative pubsub backend. Default: false */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_META_SYSTEM_STORE_RT =
      "controller.pubsub.alternative.backend.meta.system.store.rt";

  /** Create push status system store VTs using alternative pubsub backend. Default: false */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_PUSH_STATUS_SYSTEM_STORE_VT =
      "controller.pubsub.alternative.backend.push.status.system.store.vt";

  /** Create push status system store RTs using alternative pubsub backend. Default: false */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_PUSH_STATUS_SYSTEM_STORE_RT =
      "controller.pubsub.alternative.backend.push.status.system.store.rt";

  /** Create batch-only user store version topics using alternative pubsub backend. Default: false */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_USER_STORE_VT =
      "controller.pubsub.alternative.backend.batch.user.store.vt";

  /** Create hybrid user store version topics using alternative pubsub backend. Default: false */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_HYBRID_USER_STORE_VT =
      "controller.pubsub.alternative.backend.hybrid.user.store.vt";

  /** Create hybrid user store RT topics using alternative pubsub backend. Default: false */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_HYBRID_USER_STORE_RT =
      "controller.pubsub.alternative.backend.hybrid.user.store.rt";

  /** Create batch job heartbeat system store version topics using alternative pubsub backend. Default: false */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_JOB_HEARTBEAT_STORE_VT =
      "controller.pubsub.alternative.backend.batch.job.heartbeat.store.vt";

  /** Create batch job heartbeat system store RT topics using alternative pubsub backend. Default: false */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_BATCH_JOB_HEARTBEAT_STORE_RT =
      "controller.pubsub.alternative.backend.batch.job.heartbeat.store.rt";

  /** Comma-separated store names excluded from alternative pubsub backend. Default: empty */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_EXCLUSION_LIST =
      "controller.pubsub.alternative.backend.exclusion.list";

  /**
   * Comma-separated store names always routed to the alternative pubsub backend, overriding the
   * per-topic-type flags. The exclusion list takes precedence over this inclusion list. Default: empty
   */
  public static final String CONTROLLER_PUBSUB_ALTERNATIVE_BACKEND_INCLUSION_LIST =
      "controller.pubsub.alternative.backend.inclusion.list";

  /**
   * This will indicate which ReplicationMetadataSchemaGenerator version to use to generate replication metadata schema.
   * This config should be set on a per-cluster level, meaning that each cluster can have its own RMD version ID.
   */
  public static final String REPLICATION_METADATA_VERSION = "replication.metadata.version";

  /*
   * This config will specify the offset lag threshold to be used for offset lag comparison in making partition online faster.
   */
  public static final String OFFSET_LAG_DELTA_RELAX_FACTOR_FOR_FAST_ONLINE_TRANSITION_IN_RESTART =
      "offset.lag.delta.relax.factor.for.fast.online.transition.in.restart";

  /*
   * This config will specify the time lag threshold to be used for time lag comparison in making partition
   * online faster. Default value is -1 meaning disabled.
   */
  public static final String TIME_LAG_THRESHOLD_FOR_FAST_ONLINE_TRANSITION_IN_RESTART_MINUTES =
      "time.lag.threshold.for.fast.online.transition.in.restart.minutes";

  /**
   * This config controls the behavior to enable/disable offset lag calculation and persistence during offset record
   * sync action. The intention is to gradually deprecate this behavior until all the usage is removed from Server and
   * Da Vinci clients. After they are fully deprecate, this config and the checkpoint logic will all be removed.
   */
  public static final String OFFSET_LAG_CHECKPOINT_DURING_SYNC_ENABLED = "offset.lag.checkpoint.during.sync.enabled";

  /**
   * Enable offset collection for kafka topic partition from kafka consumer metrics.
   */
  public static final String SERVER_KAFKA_CONSUMER_OFFSET_COLLECTION_ENABLED =
      "server.kafka.consumer.offset.collection.enabled";

  /**
   * This indicates if server will perform the schema presence check or not.
   * By default it is set to true.
   */
  public static final String SERVER_SCHEMA_PRESENCE_CHECK_ENABLED = "server.schema.presence.check.enabled";

  /**
   * Prefix of configs to configure Jetty server in Controller.
   */
  public static final String CONTROLLER_JETTY_CONFIG_OVERRIDE_PREFIX = "controller.jetty.";

  /**
   * The number of records
   */
  public static final String ROUTER_META_STORE_SHADOW_READ_ENABLED = "router.meta.store.shadow.read.enabled";

  /**
   * Defines the key names in venice.server.kafkaClustersMap
   */
  public static final String KAFKA_CLUSTER_MAP_KEY_NAME = "name";
  public static final String KAFKA_CLUSTER_MAP_KEY_URL = "url";
  public static final String KAFKA_CLUSTER_MAP_KEY_OTHER_URLS = "otherUrls";
  public static final String KAFKA_CLUSTER_MAP_SECURITY_PROTOCOL = "securityProtocol";

  public static final String SERVER_ENABLE_LIVE_CONFIG_BASED_KAFKA_THROTTLING =
      "server.enable.live.config.based.kafka.throttling";

  /**
   * Enable the concurrent execution of the controllers' init routines, which are executed when a controller
   * becomes a cluster leader.
   */
  public static final String CONCURRENT_INIT_ROUTINES_ENABLED = "concurrent.init.routines.enabled";

  /**
   * A config to control graceful shutdown.
   * True: servers will flush all remain data in producers buffers and drainer queues, and persist all data including offset
   *       metadata and producer states into disk
   * False: servers will not flush any data during shutdown. After restart, servers will resume ingestion from the last checkpoint.
   */
  public static final String SERVER_INGESTION_CHECKPOINT_DURING_GRACEFUL_SHUTDOWN_ENABLED =
      "server.ingestion.checkpoint.during.graceful.shutdown.enabled";

  /**
   * Maximum time in milliseconds to wait for the drainer to execute a sync offset command during graceful shutdown.
   * The sync command itself is fast; the wait is for it to reach the front of the shared drainer queue.
   */
  public static final String SERVER_SHUTDOWN_SYNC_OFFSET_TIMEOUT_MS = "server.shutdown.sync.offset.timeout.ms";

  /**
   * Maximum time in milliseconds to wait for the drainer queue to fully drain for a partition.
   * Used during graceful shutdown and also during state transitions (leader/follower resubscribe, topic switches)
   * that wait for in-flight records to be processed after unsubscription. After unsubscription, very few records
   * remain in the queue; records not drained in time will be re-consumed from the last checkpoint on restart.
   */
  public static final String SERVER_DRAIN_TIMEOUT_MS = "server.drain.timeout.ms";

  /**
   * Maximum time in milliseconds to wait for all per-partition shutdown futures to complete in
   * {@code shutdownPartitionConsumptionStates}. This is the outer timeout that caps the total time spent on
   * per-partition syncOffset + drain operations during SIT shutdown.
   */
  public static final String SERVER_SHUTDOWN_PARTITION_STATE_TIMEOUT_MS = "server.shutdown.partition.state.timeout.ms";

  /**
   * Maximum time in seconds for {@code shutdownAndWait} to wait for the StoreIngestionTask thread to complete
   * its shutdown sequence (unsubscribe, checkpoint, internalClose). This is the outermost timeout that caps
   * the total SIT shutdown time.
   */
  public static final String SERVER_SHUTDOWN_SIT_WAIT_TIME_SECONDS = "server.shutdown.sit.wait.time.seconds";

  /**
   * Whether to emit OTel metrics for ingestion stats. When enabled (and the global OTel flag is also enabled),
   * per-store ingestion OTel metrics are recorded. Enabled by default so that turning on OTel for servers
   * automatically includes ingestion stats. Can be set to {@code false} to disable ingestion OTel stats
   * independently — useful because ingestion stats are high-frequency hot-path metrics and may need to be
   * turned off separately without affecting other server/DaVinci OTel metrics.
   */
  public static final String SERVER_INGESTION_OTEL_STATS_ENABLED = "server.ingestion.otel.stats.enabled";

  /**
   * A config to control which status store to use for fetching incremental push job status from the controller. This config
   * should be removed once the migration of push status to push status system store is complete.
   * True: use push system status store
   * False: use zookeeper store
   */
  public static final String USE_PUSH_STATUS_STORE_FOR_INCREMENTAL_PUSH =
      "controller.server.incremental.push.use.push.status.store";

  /**
   * A config to control the maximum time spent on closing the meta store writer.
   */
  public static final String META_STORE_WRITER_CLOSE_TIMEOUT_MS = "meta.store.writer.close.timeout.ms";

  /**
   * A config to control the maximum number of concurrent meta store writer close operations.
   */
  public static final String META_STORE_WRITER_CLOSE_CONCURRENCY = "meta.store.writer.close.concurrency";

  /**
   * A config to control whether VeniceServer will optimize the database for the backup version to
   * free up memory resources occupied.
   * TODO: explore to apply this feature to DVC as well.
   * This feature should be very useful for RocksDB plaintable to unload the mmapped memory and it will be useful for
   * RocksDB block-based format as well to evict the unused index/filters from the shared block cache.
   */
  public static final String SERVER_OPTIMIZE_DATABASE_FOR_BACKUP_VERSION_ENABLED =
      "server.optimize.database.for.backup.version.enabled";

  /**
   * A config to control the no read threshold when the database optimization should kick in.
   */
  public static final String SERVER_OPTIMIZE_DATABASE_FOR_BACKUP_VERSION_NO_READ_THRESHOLD_SECONDS =
      "server.optimize.database.for.backup.version.no.read.threshold.seconds";

  /**
   * Schedule interval for database optimization service.
   */
  public static final String SERVER_OPTIMIZE_DATABASE_SERVICE_SCHEDULE_INTERNAL_SECONDS =
      "server.optimize.database.service.schedule.internal.seconds";

  /**
   * A config that determines whether to unregister per store metrics when a store is deleted. Default is false.
   */
  public static final String UNREGISTER_METRIC_FOR_DELETED_STORE_ENABLED =
      "unregister.metric.for.deleted.store.enabled";

  /**
   * Whether the server unregisters a store's {@code <store>_future} Tehuti metrics while the store has no future
   * version, and registers them again when it gets one. The OTel {@code store.version} gauge also skips its future
   * role while there is no future version. When false, both keep reporting placeholder values between pushes.
   * Default is false.
   */
  public static final String SERVER_UNREGISTER_METRIC_FOR_ABSENT_FUTURE_VERSION_ENABLED =
      "server.unregister.metric.for.absent.future.version.enabled";

  /**
   * Config to enable single leader replica disabling.
   */
  public static final String FORCE_LEADER_ERROR_REPLICA_FAIL_OVER_ENABLED =
      "controller.force.leader.error.replica.fail.over.enabled";
  /**
   * A config to specify the class to use to parse identities at runtime
   */
  public static final String IDENTITY_PARSER_CLASS = "identity.parser.class";

  /**
   * Specifies a list of partitioners venice supported.
   * It contains a string of concatenated partitioner class names separated by comma.
   */
  public static final String VENICE_PARTITIONERS = "venice.partitioners";

  /**
   * Config to check whether the protocol versions used at runtime are valid in Venice backend; if not, fail fast.
   * Used by Samza jobs and Da Vinci clients. Default value should be true.
   * Turn off the config in where access to routers is not feasible.
   */
  public static final String VALIDATE_VENICE_INTERNAL_SCHEMA_VERSION = "validate.venice.internal.schema.version";

  /**
   * Config to control the maximum number of fields per method in a fast-avro generated deserializer. Can be useful if
   * the JIT limit of 8 KB of bytecode is reached. An alternative is to use the -XX:-DontCompileHugeMethods JVM flag
   * but that can have other side effects, so it may not be preferred.
   */
  public static final String FAST_AVRO_FIELD_LIMIT_PER_METHOD = "fast.avro.field.limit.per.method";

  /**
   * Config to control the number of threads in the thread pool executor used for ssl handshake in servers. The purpose
   * is to limit the concurrency of ssl handshakes. The feature to use a thread pool executor for handling ssl
   * handshakes is disabled if the value of this config is <= 0. The default value is 0.
   */
  public static final String SERVER_SSL_HANDSHAKE_THREAD_POOL_SIZE = "server.ssl.handshake.thread.pool.size";

  /**
   * Config to control the queue capacity for the thread pool executor used for ssl handshake in servers.
   */
  public static final String SERVER_SSL_HANDSHAKE_QUEUE_CAPACITY = "server.ssl.handshake.queue.capacity";

  /**
   * Number of partition workers for parallel processing.
   * Each worker handles preprocessing + dispatch for assigned partitions.
   * Default: 4.
   * Set to 0 to DISABLE worker threads (execute inline on caller thread).
   */
  public static final String CLIENT_PRODUCER_WORKER_COUNT = "client.producer.worker.count";

  /**
   * Queue capacity per worker for backpressure.
   * When full, the caller thread blocks until space is available.
   * Default: 100000. Ignored if worker count is 0.
   */
  public static final String CLIENT_PRODUCER_WORKER_QUEUE_CAPACITY = "client.producer.worker.queue.capacity";

  /**
   * Number of threads for callback executor (optional).
   * Isolates user code from Kafka callback thread.
   * Default: 0 (DISABLED - callbacks run on Kafka thread).
   * Set to >0 to enable callback thread pool.
   */
  public static final String CLIENT_PRODUCER_CALLBACK_THREAD_COUNT = "client.producer.callback.thread.count";

  /**
   * Queue capacity for callback executor.
   * Default: 100000. Ignored if callback thread count is 0.
   */
  public static final String CLIENT_PRODUCER_CALLBACK_QUEUE_CAPACITY = "client.producer.callback.queue.capacity";

  /**
   * Number of partition worker threads (stripes) for the VeniceSystemProducer async STREAM dispatch path.
   * Records route to a worker by their Venice partition, so a partition blocked by leader rebalance does not
   * stall partitions on other stripes. Default: 4. Set to 0 to DISABLE async dispatch (writes execute inline
   * on the caller thread, the legacy synchronous behavior).
   */
  public static final String VENICE_SYSTEM_PRODUCER_WORKER_COUNT = "venice.system.producer.worker.count";

  /**
   * Bounded queue capacity per VeniceSystemProducer worker (stripe) for backpressure. When a worker's queue
   * is full the submitting thread blocks until space frees up; writes are never dropped. Default: 100000.
   * Ignored when the worker count is 0.
   */
  public static final String VENICE_SYSTEM_PRODUCER_WORKER_QUEUE_CAPACITY =
      "venice.system.producer.worker.queue.capacity";

  /**
   * The refresh interval for online producer to refresh value schemas and update schemas that rely on periodic polling.
   */
  public static final String CLIENT_PRODUCER_SCHEMA_REFRESH_INTERVAL_SECONDS =
      "client.producer.schema.refresh.interval.seconds";

  /**
   * The max interval for Venice writer batching feature.
   */
  public static final String WRITER_BATCHING_MAX_INTERVAL_MS = "writer.batching.max.interval.ms";

  /**
   * The max size of buffer in bytes for Venice writer batching feature.
   */
  public static final String WRITER_BATCHING_MAX_BUFFER_SIZE_IN_BYTES = "writer.batching.max.buffer.size.in.bytes";

  /**
   * Controls when {@link com.linkedin.venice.writer.VeniceWriter} attaches the
   * {@link com.linkedin.venice.pubsub.api.PubSubMessageHeaders#VENICE_TRANSPORT_PROTOCOL_HEADER vtp}
   * protocol-schema header to outbound messages. The pre-existing emission gate is
   * {@code segmentNumber == 0 && messageSequenceNumber == 0} on the outgoing producer metadata.
   * On the data path that gate matches only the first segment-start record produced on a
   * partition (segment 0, sequence 0); subsequent data SOS records use non-zero
   * {@code segmentNumber} and are unaffected. Heartbeats pin both coordinates to {@code 0}, so
   * every heartbeat matches the gate. Accepts one of the
   * {@link com.linkedin.venice.writer.VtpHeaderEmissionMode} names: {@code SOS_AND_HB} (default,
   * preserves the pre-existing behavior — emit on both first data SOS and every heartbeat),
   * {@code SOS_ONLY} (apply the same 0/0 gate but skip heartbeats — i.e., emit on the first
   * data SOS per partition and on DoL stamps, which also carry 0/0 coordinates but are not
   * heartbeats), or {@code NONE} (never emit). Use {@code SOS_ONLY} when heartbeat
   * fan-out dominates the consumer-side per-record memory footprint and consumers can bootstrap
   * the {@code KafkaMessageEnvelope} schema from the first data SOS or an out-of-band schema
   * cache.
   */
  public static final String VENICE_WRITER_VTP_HEADER_EMISSION_MODE = "venice.writer.vtp.header.emission.mode";

  /**
   * The maximum age (in milliseconds) of producer state retained by Data Ingestion Validation. Tuning this
   * can prevent OOMing in cases where there is a lot of historical churn in RT producers. The age of a given
   * producer's state is defined as:
   *
   * most_recent_timestamp_of_all_producers - most_recent_timestamp_of_given_producer
   *
   * This math is computed within a single partition, not across partitions. If enabled, the clearing of old
   * state will happen when subscribing to a partition (e.g. on server start up), and prior to syncing progress
   * to disk (e.g. when {@link #SERVER_DATABASE_SYNC_BYTES_INTERNAL_FOR_DEFERRED_WRITE_MODE} is reached).
   *
   * Old state clearing is disabled if this config is set to -1.
   */
  public static final String DIV_PRODUCER_STATE_MAX_AGE_MS = "div.producer.state.max.age.ms";

  /**
   * Venice router's principal name used for ssl. Default should contain "venice-router".
   */
  public static final String ROUTER_PRINCIPAL_NAME = "router.principal.name";

  /**
   * The time interval in milliseconds for leader replica to send heartbeat to RT topic for consumers
   * (including the leader) to keep its latest processed upstream RT offset up-to-date in case when the RT topic ends
   * with SOS, EOS or skipped records.
   */
  public static final String SERVER_INGESTION_HEARTBEAT_INTERVAL_MS = "server.ingestion.heartbeat.interval.ms";

  /**
   * When enabled, {@code PubSubMessageDeserializer} falls back to the Venice producer timestamp
   * ({@code producerMetadata.messageTimestamp} from the KafkaMessageEnvelope) when the pub-sub
   * system does not provide a reliable per-message timestamp (i.e. the broker timestamp is null
   * or zero). This protects all downstream call sites of {@code getPubSubMessageTime()} —
   * including DIV compaction checks, ingestion latency metrics, Beam watermarks, CDC event
   * timestamps, and DaVinci record transformer metadata — from receiving a zero timestamp.
   *
   * <p>This also prevents downstream changelog consumer clients that durably checkpoint
   * {@code getPubSubMessageTime()} as a seek watermark from persisting a zero timestamp and
   * replaying all data on every restart.
   *
   * <p>Default: {@code true} (enabled). Disable only for debugging or rollback purposes.
   */
  public static final String PUBSUB_PRODUCER_TIMESTAMP_FALLBACK_ENABLED = "pubsub.producer.timestamp.fallback.enabled";

  /**
   * Enable record-level timestamp tracking in heartbeat monitoring service.
   * When enabled, the monitoring service will track timestamps for all records processed during
   * ingestion, not just heartbeat control messages. This provides more granular visibility into
   * ingestion progress and lag at the expense of additional memory and CPU overhead.
   */
  public static final String SERVER_RECORD_LEVEL_TIMESTAMP_ENABLED = "server.record.level.timestamp.enabled";

  /**
   * Enable per-record OTel metrics emission for record-level delay tracking.
   * When enabled, OTel metrics are emitted for every record processed during ingestion,
   * providing real-time visibility into ingestion delays. When disabled (default), OTel metrics
   * are only emitted periodically (every 60 seconds) with aggregated max/avg values.
   * Requires SERVER_RECORD_LEVEL_TIMESTAMP_ENABLED to be true.
   */
  public static final String SERVER_PER_RECORD_OTEL_METRICS_ENABLED = "server.per.record.otel.metrics.enabled";

  /**
   * When enabled, per-record OTel metrics are emitted for batch pushes
   * Requires SERVER_RECORD_LEVEL_TIMESTAMP_ENABLED and SERVER_PER_RECORD_OTEL_METRICS_ENABLED to be true.
   */
  public static final String SERVER_PER_RECORD_BATCH_OTEL_METRICS_ENABLED =
      "server.per.record.batch.otel.metrics.enabled";

  /**
   * Sleep interval (in seconds) between heartbeat reporter cycles in {@code HeartbeatMonitoringService}.
   * The reporter thread iterates the heartbeat-timestamp map and emits aggregate lag metrics on
   * each cycle. Default: 60s in production. Tests typically override to 1s so SLO/heartbeat-delay
   * metrics show up before the test method timeout.
   */
  public static final String SERVER_HEARTBEAT_REPORTER_INTERVAL_SECONDS = "server.heartbeat.reporter.interval.seconds";

  /**
   * Selects which timestamp the leader carries in
   * {@code LeaderMetadata.upstreamMessageTimestamp} when producing a record to the version topic
   * from a consumed upstream message. Valid values: {@code BROKER} (default) or {@code PRODUCER}.
   *
   * <ul>
   *   <li>{@code BROKER}: the upstream pub-sub broker's append timestamp (falls back to the
   *       upstream producer timestamp when the broker time is not available). Matches the
   *       infra-only latency view used by the leader today.</li>
   *   <li>{@code PRODUCER}: the upstream producer's wall clock embedded in the upstream
   *       {@code KafkaMessageEnvelope.producerMetadata.messageTimestamp}. Includes upstream-client
   *       enqueue-to-produce latency, giving the application-perceived end-to-end view.</li>
   * </ul>
   */
  public static final String SERVER_NEARLINE_LATENCY_TIMESTAMP_SOURCE = "server.nearline.latency.timestamp.source";

  /**
   * Whether to enable HyperLogLog-based unique key count tracking during ingestion.
   * When enabled, each partition maintains an HLL sketch (~8KB at lgK=13) that estimates
   * the number of unique keys ever put or deleted. The count is monotonically increasing
   * and resets on new version push. The sketch is persisted atomically with the offset checkpoint.
   * Default: false (opt-in during rollout).
   */
  public static final String SERVER_UNIQUE_INGESTED_KEY_COUNT_HLL_ENABLED =
      "server.unique.ingested.key.count.hll.enabled";

  /**
   * The log-base-2 of K for the HLL sketch used in unique key count tracking.
   * Higher values use more memory but reduce error rate.
   * Valid range: 4-21. Default: 13 (~8KB memory, ~1.15% error).
   */
  public static final String SERVER_UNIQUE_INGESTED_KEY_COUNT_HLL_LOG2K = "server.unique.ingested.key.count.hll.log2k";

  /**
   * Server-side strict mode for batch-push record-count verification at EOP. When {@code true}
   * (default), a deficit detected by {@code verifyBatchPushRecordCount} fails ingestion via
   * {@link com.linkedin.venice.exceptions.VeniceException}; the informational
   * {@code batch_push_record_count_mismatch} + {@code record_count_mismatch_failure} OTel
   * metrics fire alongside the throw. When {@code false}, only the informational
   * {@code batch_push_record_count_mismatch} metric fires — no throw, ingestion continues. The
   * throw is unconditionally suppressed on DaVinci replicas regardless of this flag (DaVinci
   * failure is aggregated separately via the push status store).
   */
  public static final String SERVER_BATCH_PUSH_RECORD_COUNT_VERIFICATION_FAIL_ON_MISMATCH_ENABLED =
      "server.batch.push.record.count.verification.fail.on.mismatch.enabled";

  /**
   * Follower replicas and DavinciClient will only consider heartbeats received within
   * this time window to mark themselves as completed. This is to avoid the cases that
   * the follower replica is marked completed based on the old heartbeat messages from
   * a previous leader replica. Note that the leader replica keeps sending the leader
   * completed headers in every heartbeat messages which allows the follower replica
   * the liberty to decide based on the freshness of the heartbeat messages to avoid
   * stale data from some edge cases scenarios.
   */
  public static final String SERVER_LEADER_COMPLETE_STATE_CHECK_IN_FOLLOWER_VALID_INTERVAL_MS =
      "server.leader.complete.state.check.in.follower.valid.interval.ms";

  /**
   * Gate for the catch-up version-topic-offset RTS shortcut. When {@code true}, a hybrid follower
   * that is caught up to the local version topic via {@code reportIfCatchUpVersionTopicOffset}
   * (LeaderFollowerStoreIngestionTask) is only marked READY_TO_SERVE if the most recent leader-
   * complete heartbeat header has been observed within
   * {@link #SERVER_LEADER_COMPLETE_STATE_CHECK_IN_FOLLOWER_VALID_INTERVAL_MS}. This prevents the
   * post-blob-transfer regression where a fresh follower that catches up to an idle local VT gets
   * promoted to READY_TO_SERVE before any leader-complete signal arrives, causing the
   * Replica.State dimension on the metric Venice.Server.Ingestion.Replication.Record.Delay to tag
   * stale records as ready_to_serve. The default is {@code false} (pre-existing un-gated behavior
   * preserved); operators who hit the post-blob-transfer regression should turn it on per cluster.
   * The original Helix-rebalance edge case the relax-completion path was written for (no leader
   * exists to send leader-complete heartbeats; cluster could end up with zero online replicas)
   * remains covered by the default-off behavior.
   */
  public static final String SERVER_REQUIRE_LEADER_COMPLETE_FOR_CATCH_UP_VT_RTS =
      "server.require.leader.complete.for.catch.up.vt.rts";

  /**
   * How long a hybrid follower or DaVinci replica waits without observing a fresh leader-complete heartbeat before
   * presuming the leader dead and falling back to offset catch-up alone for the ready-to-serve check. The silence
   * window is anchored on the later of the last observed signal and the consumption start time. Default is 3 hours;
   * {@code 0} or less disables the fallback. When positive it must be larger than
   * {@link #SERVER_LEADER_COMPLETE_STATE_CHECK_IN_FOLLOWER_VALID_INTERVAL_MS}, otherwise server startup fails.
   */
  public static final String SERVER_DEAD_LEADER_READY_TO_SERVE_FALLBACK_THRESHOLD_MS =
      "server.dead.leader.ready.to.serve.fallback.threshold.ms";

  /**
   * Whether to enable stuck consumer repair in Server.
   */
  public static final String SERVER_STUCK_CONSUMER_REPAIR_ENABLED = "server.stuck.consumer.repair.enabled";

  /**
   * Server stuck consumer detection interval.
   */
  public static final String SERVER_STUCK_CONSUMER_REPAIR_INTERVAL_SECOND = "server.stuck.consumer.repair.second";

  /**
   * Server stuck consumer repair threshold.
   */
  public static final String SERVER_STUCK_CONSUMER_REPAIR_THRESHOLD_SECOND =
      "server.stuck.consumer.repair.threshold.second";

  /**
   * When to kill the ingestion task if the topic doesn't exist for the configured period of time.
   */
  public static final String SERVER_NON_EXISTING_TOPIC_INGESTION_TASK_KILL_THRESHOLD_SECOND =
      "server.non.existing.topic.ingestion.task.kill.threshold.second";
  /**
   * The config will work together with {@link #SERVER_NON_EXISTING_TOPIC_INGESTION_TASK_KILL_THRESHOLD_SECOND}
   * to decide whether a certain ingestion task should be killed or not.
   */
  public static final String SERVER_NON_EXISTING_TOPIC_CHECK_RETRY_INTERNAL_SECOND =
      "server.non.existing.topic.check.retry.interval.second";

  /**
   * Consumer Pool allocation strategy to rely on pool size to prioritize specific traffic. There will be 3 different
   * types strategy supported decided by #ConsumerPoolStrategyType.
   */
  public static final String SERVER_CONSUMER_POOL_ALLOCATION_STRATEGY = "server.consumer.pool.allocation.strategy";
  /**
   * Consumer Pool for active-active or write computer leader of current version, the traffic we need to isolate due to
   * it is more costly than normal leader processing and current version should be allocated more resources to prioritize.
   */
  public static final String SERVER_CONSUMER_POOL_SIZE_FOR_CURRENT_VERSION_AA_WC_LEADER =
      "server.consumer.pool.size.for.current.version.aa.wc.leader";

  /**
   * Consumer Pool for separate realtime leader of current version, the traffic we need to isolate due to
   * it is more costly than normal leader processing and current version should be allocated more resources to prioritize.
   */
  public static final String SERVER_CONSUMER_POOL_SIZE_FOR_CURRENT_VERSION_SEPARATE_RT_LEADER =
      "server.consumer.pool.size.for.current.version.separate.rt.leader";

  /**
   * Consumer Pool for active-active or write computer leader of future or backup version, the traffic we need to isolate
   * due to it is still more costly than normal leader processing and it has less priority than current version.
   */
  public static final String SERVER_CONSUMER_POOL_SIZE_FOR_NON_CURRENT_VERSION_AA_WC_LEADER =
      "server.consumer.pool.size.for.non.current.version.aa.wc.leader";
  /**
   * Consumer Pool for all followers, non-active-active and non-write compute leader of current version, the traffic
   * is less costly and but it is current version with high priority.
   */
  public static final String SERVER_CONSUMER_POOL_SIZE_FOR_CURRENT_VERSION_NON_AA_WC_LEADER =
      "server.consumer.pool.size.for.current.version.non.aa.wc.leader";
  /**
   * Consumer Pool for all followers, non-active-active leader and non-write compute leader of backup and future version,
   * the traffic is less costly and with low priority.
   */
  public static final String SERVER_CONSUMER_POOL_SIZE_FOR_NON_CURRENT_VERSION_NON_AA_WC_LEADER =
      "server.consumer.pool.size.for.non.current.version.non.aa.wc.leader";

  /**
   * A string of comma separated number to specify different factors multiplying basic throttling limit
   * KAFKA_FETCH_QUOTA_RECORDS_PER_SECOND, the factors will be comma separated numbers with ascending order,
   * but we should include 1.0 as basic setting. For example, a string as: "0.8, 1.0, 1.2" means the basic setting is
   * 1.0, and the max setting is 1.2 * basic throttling limit.
   */
  public static final String KAFKA_FETCH_THROTTLER_FACTORS_PER_SECOND = "kafka.fetch.throttler.factors.per.second";
  public static final String SERVER_THROTTLER_FACTORS_FOR_CURRENT_VERSION_AA_WC_LEADER =
      "server.throttler.factors.for.current.version.aa.wc.leader";
  public static final String SERVER_THROTTLER_FACTORS_FOR_CURRENT_VERSION_SEPARATE_RT_LEADER =
      "server.throttler.factors.for.current.version.separate.rt.leader";
  public static final String SERVER_THROTTLER_FACTORS_FOR_NON_CURRENT_VERSION_AA_WC_LEADER =
      "server.throttler.factors.for.non.current.version.aa.wc.leader";
  public static final String SERVER_THROTTLER_FACTORS_FOR_CURRENT_VERSION_NON_AA_WC_LEADER =
      "server.throttler.factors.for.current.version.non.aa.wc.leader";
  public static final String SERVER_THROTTLER_FACTORS_FOR_NON_CURRENT_VERSION_NON_AA_WC_LEADER =
      "server.throttler.factors.for.non.current.version.non.aa.wc.leader";

  /**
   * Whether to enable record-level metrics when bootstrapping current version.
   * This feature will be mainly used by DaVinci to speed up bootstrapping.
   */
  public static final String SERVER_RECORD_LEVEL_METRICS_WHEN_BOOTSTRAPPING_CURRENT_VERSION_ENABLED =
      "server.record.level.metrics.when.bootstrapping.current.version.enabled";

  /**
   * Time interval for checking dangling topics between 2 different types of pub sub backends.
   */
  public static final String CONTROLLER_DANGLING_TOPIC_CLEAN_UP_INTERVAL_SECOND =
      "controller.dangling.topic.clean.up.interval.second";

  /**
   * To avoid potential risk of race condition, if a topic is identified as dangling topic in number of times beyond
   * this defined threshold, then this topic could be deleted.
   */
  public static final String CONTROLLER_DANGLING_TOPIC_OCCURRENCE_THRESHOLD_FOR_CLEANUP =
      "controller.dangling.topic.occurrence.threshold.for.cleanup";

  /**
   * Configure in controllers to provide a custom list of checkpoints to define user errors and to
   * override the default checkpoint list {@link PushJobCheckpoints#DEFAULT_PUSH_JOB_USER_ERROR_CHECKPOINTS}.
   * This is useful to emit the push job failure metrics due to user errors or not due
   * to user errors based on the custom checkpoint list.
   *
   * Check {@link PushJobCheckpoints} for the list of supported checkpoints: Config should contain one or more
   * of the checkpoints strings separated by comma. In case of invalid config, the default list of checkpoints
   * will be used.
   */
  public static final String PUSH_JOB_FAILURE_CHECKPOINTS_TO_DEFINE_USER_ERROR =
      "push.job.failure.checkpoints.to.define.user.error";

  /**
   * Config for the default value which is filled in when the store-level config
   * {@link com.linkedin.venice.writer.VeniceWriter#maxRecordSizeBytes} is left unset. Used as a controller config for
   * batch push jobs. Used as a server config for nearline jobs / partial updates.
   */
  public static final String DEFAULT_MAX_RECORD_SIZE_BYTES = "default.max.record.size.bytes";

  /**
   * Percentage of total single get requests that are allowed for retry in decimal. e.g. 0.1 would mean up to 10% of the
   * total single get requests are allowed for long tail retry. This is to prevent retry storm and cascading failures.
   */
  public static final String ROUTER_SINGLE_KEY_LONG_TAIL_RETRY_BUDGET_PERCENT_DECIMAL =
      "router.single.key.long.tail.retry.budget.percent.decimal";

  /**
   * Percentage of total multi get requests that are allowed for retry in decimal. e.g. 0.1 would mean up to 10% of the
   * total multi get requests are allowed for long tail retry. This is to prevent retry storm and cascading failures.
   */
  public static final String ROUTER_MULTI_KEY_LONG_TAIL_RETRY_BUDGET_PERCENT_DECIMAL =
      "router.multi.key.long.tail.retry.budget.percent.decimal";

  /**
   * Enforcement window for router long tail retry budget token bucket. This applies to both single get and multi get
   * retry managers.
   */
  public static final String ROUTER_LONG_TAIL_RETRY_BUDGET_ENFORCEMENT_WINDOW_MS =
      "router.long.tail.retry.budget.enforcement.window.ms";

  /**
   * The core pool size for the thread pool executor which contains threads responsible for measuring and updating all
   * retry managers in router periodically to provide retry budget based on a percentage of the original requests.
   */
  public static final String ROUTER_RETRY_MANAGER_CORE_POOL_SIZE = "router.retry.manager.core.pool.size";

  /**
   * Whether to enable concurrent routing within one multi-key request in Router.
   */
  public static final String ROUTER_ROUTING_COMPUTATION_MODE = "router.routing.computation.mode";
  public static final String ROUTER_PARALLEL_ROUTING_THREAD_POOL_SIZE = "router.parallel.routing.thread.pool.size";
  /**
   * Chunk size (number of partitions) for parallel routing within one multi-key request in Router.
   */
  public static final String ROUTER_PARALLEL_ROUTING_CHUNK_SIZE = "router.parallel.routing.chunk.size";
  /**
   * Thread pool size for response aggregation in Router. Response aggregation happens after scatter-gather
   * completes and all sub-responses are collected. Previously this work ran on the Netty EventLoop
   * (stageExecutor(ctx) in ScatterGatherRequestHandlerImpl); it now uses a dedicated thread pool to reduce
   * contention and isolate aggregation load from I/O processing and other JVM components.
   */
  public static final String ROUTER_RESPONSE_AGGREGATION_THREAD_POOL_SIZE =
      "router.response.aggregation.thread.pool.size";
  /**
   * Task queue capacity for response aggregation thread pool. Higher values allow more pending aggregation
   * tasks but consume more memory. Lower values provide back-pressure during extreme load.
   */
  public static final String ROUTER_RESPONSE_AGGREGATION_QUEUE_CAPACITY = "router.response.aggregation.queue.capacity";

  /**
   * Server configs to enable the topic partition re-subscription during ingestion to let bottom ingestion service aware
   * of store version's ingestion context changed (workload type {#@link PartitionReplicaIngestionContext.WorkloadType} or
   * {@link VersionRole} version role changed).
   */
  public static final String SERVER_RESUBSCRIPTION_TRIGGERED_BY_VERSION_INGESTION_CONTEXT_CHANGE_ENABLED =
      "server.resubscription.triggered.by.version.ingestion.context.change.enabled";

  /**
   * Server configs to configure the check interval of the topic partition re-subscription during ingestion.
   */
  public static final String SERVER_RESUBSCRIPTION_CHECK_INTERVAL_IN_SECONDS =
      "server.resubscription.check.interval.in.seconds";

  /**
   * The following finer quota enforcement will be used when {@literal ConsumerPoolStrategyType.CURRENT_VERSION_PRIORITIZATION}
   * is enabled.
   */
  public static final String SERVER_CURRENT_VERSION_AA_WC_LEADER_QUOTA_RECORDS_PER_SECOND =
      "server.current.version.aa.wc.leader.quota.records.per.second";
  public static final String SERVER_CURRENT_VERSION_SEPARATE_RT_LEADER_QUOTA_RECORDS_PER_SECOND =
      "server.current.version.separate.rt.leader.quota.records.per.second";
  public static final String SERVER_CURRENT_VERSION_NON_AA_WC_LEADER_QUOTA_RECORDS_PER_SECOND =
      "server.current.version.non.aa.wc.leader.quota.records.per.second";
  public static final String SERVER_NON_CURRENT_VERSION_AA_WC_LEADER_QUOTA_RECORDS_PER_SECOND =
      "server.non.current.version.aa.wc.leader.quota.records.per.second";
  public static final String SERVER_NON_CURRENT_VERSION_NON_AA_WC_LEADER_QUOTA_RECORDS_PER_SECOND =
      "server.non.current.version.non.aa.wc.leader.quota.records.per.second";

  public static final String SERVER_CHANNEL_OPTION_WRITE_BUFFER_WATERMARK_HIGH_BYTES =
      "server.channel.option.write.buffer.watermark.high.bytes";

  public static final String SERVER_AA_WC_WORKLOAD_PARALLEL_PROCESSING_ENABLED =
      "server.aa.wc.workload.parallel.processing.enabled";

  public static final String SERVER_AA_WC_WORKLOAD_PARALLEL_PROCESSING_THREAD_POOL_SIZE =
      "server.aa.wc.workload.parallel.processing.thread.pool.size";
  public static final String SERVER_GLOBAL_RT_DIV_ENABLED = "server.global.rt.div.enabled";

  /**
   * This config is used to control the RocksDB lookup concurrency when handling AA/WC workload with parallel processing enabled.
   * Check {@link #SERVER_AA_WC_WORKLOAD_PARALLEL_PROCESSING_ENABLED} for more details.
   */
  public static final String SERVER_AA_WC_INGESTION_STORAGE_LOOKUP_THREAD_POOL_SIZE =
      "server.aa.wc.ingestion.storage.lookup.thread.pool.size";

  /**
   * Enable cross-TP (topic-partition) parallel processing in the ConsumptionTask.
   * When enabled, records from different topic-partitions in a single poll batch will be processed
   * in parallel instead of sequentially. This can improve throughput when one slow TP would
   * otherwise block all others in the same poll batch.
   *
   * Default: false (sequential processing, current behavior)
   */
  public static final String SERVER_CROSS_TP_PARALLEL_PROCESSING_ENABLED =
      "server.cross.tp.parallel.processing.enabled";

  /**
   * Thread pool size for cross-TP parallel processing.
   * This controls the maximum number of topic-partitions that can be processed concurrently
   * within a single poll batch.
   *
   * Default: 4
   */
  public static final String SERVER_CROSS_TP_PARALLEL_PROCESSING_THREAD_POOL_SIZE =
      "server.cross.tp.parallel.processing.thread.pool.size";

  /**
   * When enabled, cross-TP parallel processing will only be applied to the
   * {@code ConsumerPoolType.CURRENT_VERSION_AA_WC_LEADER_POOL} consumer pool.
   * This is useful for limiting parallel processing to the most critical pool type
   * while keeping other pools using sequential processing.
   *
   * Default: false (when cross-TP parallel processing is enabled, it applies to all pools)
   */
  public static final String SERVER_CROSS_TP_PARALLEL_PROCESSING_CURRENT_VERSION_AA_WC_LEADER_ONLY =
      "server.cross.tp.parallel.processing.current.version.aa.wc.leader.only";

  /**
   * Please find more details here: {@link com.linkedin.venice.reliability.LoadController}.
   */
  public static final String SERVER_LOAD_CONTROLLER_ENABLED = "server.load.controller.enabled";
  public static final String SERVER_LOAD_CONTROLLER_WINDOW_SIZE_IN_SECONDS =
      "server.load.controller.window.size.in.seconds";
  public static final String SERVER_LOAD_CONTROLLER_ACCEPT_MULTIPLIER = "server.load.controller.accept.multiplier";
  public static final String SERVER_LOAD_CONTROLLER_MAX_REJECTION_RATIO = "server.load.controller.max.rejection.ratio";
  public static final String SERVER_LOAD_CONTROLLER_REJECTION_RATIO_UPDATE_INTERNAL_IN_SECONDS =
      "server.load.controller.rejection.ratio.update.internal.in.seconds";
  public static final String SERVER_LOAD_CONTROLLER_SINGLE_GET_LATENCY_ACCEPT_THRESHOLD_IN_MS =
      "server.load.controller.single.get.latency.accept.threshold.in.ms";
  public static final String SERVER_LOAD_CONTROLLER_MULTI_GET_LATENCY_ACCEPT_THRESHOLD_IN_MS =
      "server.load.controller.multi.get.latency.accept.threshold.in.ms";
  public static final String SERVER_LOAD_CONTROLLER_COMPUTE_LATENCY_ACCEPT_THRESHOLD_IN_MS =
      "server.load.controller.compute.latency.accept.threshold.in.ms";

  public static final String SERVER_INACTIVE_TOPIC_PARTITION_CHECKER_ENABLED =
      "server.inactive.topic.partition.checker.enabled";

  public static final String SERVER_INACTIVE_TOPIC_PARTITION_CHECKER_INTERNAL_IN_SECONDS =
      "server.inactive.topic.partition.checker.internal.in.seconds";

  public static final String SERVER_INACTIVE_TOPIC_PARTITION_CHECKER_THRESHOLD_IN_SECONDS =
      "server.inactive.topic.partition.checker.threshold.in.seconds";

  /**
   * Config to enable/disable lag based replica auto-resubscribe feature.
   * Default is false as we will plan to roll out step-by-step.
   */
  public static final String SERVER_LAG_BASED_REPLICA_AUTO_RESUBSCRIBE_ENABLED =
      "server.lag.based.replica.auto.resubscribe.enabled";
  /**
   * Config to control the time lag threshold in seconds to trigger this auto-resubscribe feature.
   * Default is 600s = 10 min.
   */
  public static final String SERVER_LAG_BASED_REPLICA_AUTO_RESUBSCRIBE_THRESHOLD_IN_SECONDS =
      "server.lag.based.replica.auto.resubscribe.threshold.in.seconds";
  /**
   * Config to control the interval a replica is re-subscribed after previous attempt. This config intends to give replica
   * sometime to auto-remediate the lag after re-subscription.
   * Default is 300s = 5 min.
   */
  public static final String SERVER_LAG_BASED_REPLICA_AUTO_RESUBSCRIBE_INTERVAL_IN_SECONDS =
      "server.lag.based.replica.auto.resubscribe.interval.in.seconds";
  /**
   * Config to control the maximum number of replicas can be resubscribed in one single store ingestion task check.
   * This is to make sure in case resubscribe feature does not work as expected or encounter slowness during the process,
   * the SIT thread will keep functioning and serve other requests.
   * Default is 3.
   */
  public static final String SERVER_LAG_BASED_REPLICA_AUTO_RESUBSCRIBE_MAX_REPLICA_COUNT =
      "server.lag.based.replica.auto.resubscribe.max.replica.count";

  /**
   * Config to enable/disable blocking the OFFLINE-&gt;STANDBY transition for future-version replicas whose push
   * is still in progress (i.e. not yet PUSHED/ONLINE), until the replica's local version topic consumption lag
   * drops to or below {@link #SERVER_FUTURE_VERSION_STANDBY_LAG_THRESHOLD}. This prevents Helix from electing a
   * brand-new/lagging replica as leader immediately after it reaches STANDBY. Default is false.
   */
  public static final String SERVER_FUTURE_VERSION_STANDBY_LAG_CHECK_ENABLED =
      "server.future.version.standby.lag.check.enabled";

  /**
   * Config to control the acceptable local version topic lag (number of records behind the end of the topic)
   * for a future-version, in-progress-push replica to be allowed to complete the OFFLINE-&gt;STANDBY transition.
   * Only used when {@link #SERVER_FUTURE_VERSION_STANDBY_LAG_CHECK_ENABLED} is true. Default is 1000 records,
   * a small buffer to absorb normal producer/consumer jitter rather than requiring an exact catch-up.
   */
  public static final String SERVER_FUTURE_VERSION_STANDBY_LAG_THRESHOLD =
      "server.future.version.standby.lag.threshold";

  /**
   * Config to control the maximum duration, in minutes, to block the OFFLINE-&gt;STANDBY transition while waiting
   * for a future-version, in-progress-push replica's lag to become acceptable. This is a best-effort wait: once
   * the timeout elapses, the transition proceeds regardless of the measured lag, to avoid liveness issues.
   * Only used when {@link #SERVER_FUTURE_VERSION_STANDBY_LAG_CHECK_ENABLED} is true. Default is 120 min = 2 hours,
   * to accommodate replicas that are still bootstrapping.
   */
  public static final String SERVER_FUTURE_VERSION_STANDBY_LAG_CHECK_TIMEOUT_MINUTES =
      "server.future.version.standby.lag.check.timeout.minutes";

  /**
   * Config to control the interval, in minutes, between successive lag re-measurements while waiting for a
   * future-version, in-progress-push replica's lag to become acceptable. Only used when
   * {@link #SERVER_FUTURE_VERSION_STANDBY_LAG_CHECK_ENABLED} is true. Default is 15 min.
   */
  public static final String SERVER_FUTURE_VERSION_STANDBY_LAG_CHECK_POLL_INTERVAL_MINUTES =
      "server.future.version.standby.lag.check.poll.interval.minutes";

  /**
   * Whether to enable producer throughput optimization for realtime workload or not.
   * Two strategies:
   * 1. Disable compression.
   * 2. Utilizing multiple producers per write.
   * These two options are controlled via store-level config.
   */
  public static final String SERVER_NEARLINE_WORKLOAD_PRODUCER_THROUGHPUT_OPTIMIZATION_ENABLED =
      "server.nearline.workload.producer.throughput.optimization.enabled";
  public static final String SERVER_ZSTD_DICT_COMPRESSION_LEVEL = "server.zstd.dict.compression.level";

  public static final String SERVER_DELETE_UNASSIGNED_PARTITIONS_ON_STARTUP =
      "server.delete.unassigned.partitions.on.startup";
  public static final String CONTROLLER_ENABLE_REAL_TIME_TOPIC_VERSIONING =
      "controller.enable.realtime.topic.versioning";

  public static final boolean DEFAULT_CONTROLLER_ENABLE_REAL_TIME_TOPIC_VERSIONING = false;
  public static final String CONTROLLER_ENABLE_HYBRID_STORE_PARTITION_COUNT_UPDATE =
      "controller.enable.hybrid.store.partition.count.update";
  public static final String PUSH_JOB_VIEW_CONFIGS = "push.job.view.configs";

  /**
   * The maximum number of entries (per type) to be cached in the {@link com.linkedin.venice.meta.NameRepository}.
   *
   * Default: {@value com.linkedin.venice.meta.NameRepository#DEFAULT_MAXIMUM_ENTRY_COUNT}
   */
  public static final String NAME_REPOSITORY_MAX_ENTRY_COUNT = "name.repository.max.entry.count";

  /**
   * Specifies the value to use for Helix's rebalance preference for evenness when using Waged.
   * Must be used in conjunction with {@link ConfigKeys#CONTROLLER_HELIX_REBALANCE_PREFERENCE_LESS_MOVEMENT}.
   * Accepted range: 0 - 1000
   */
  public static final String CONTROLLER_HELIX_REBALANCE_PREFERENCE_EVENNESS =
      "controller.helix.rebalance.preference.evenness";

  /**
   * Specifies the value to use for Helix's rebalance preference for less movement when using Waged.
   * Must be used in conjunction with {@link ConfigKeys#CONTROLLER_HELIX_REBALANCE_PREFERENCE_EVENNESS}.
   * Accepted range: 0 - 1000
   */
  public static final String CONTROLLER_HELIX_REBALANCE_PREFERENCE_LESS_MOVEMENT =
      "controller.helix.rebalance.preference.less.movement";

  /**
   * Specifies the value to use for Helix's rebalance preference for force baseline convergence when using Waged.
   * This shouldn't be enabled, so it doesn't overpower other constraints.
   * Accepted range: 0 - 1000
   */
  public static final String CONTROLLER_HELIX_REBALANCE_PREFERENCE_FORCE_BASELINE_CONVERGE =
      "controller.helix.rebalance.preference.force.baseline.converge";

  /**
   * Specifies the capacity a controller instance can handle.
   * The weight of each Helix resource is determined by {@link ConfigKeys#CONTROLLER_HELIX_RESOURCE_CAPACITY_WEIGHT}.
   */
  public static final String CONTROLLER_HELIX_INSTANCE_CAPACITY = "controller.helix.instance.capacity";

  /**
   * Specifies the weight of each Helix resource.
   * The maximum weight per instance is determined by {@link ConfigKeys#CONTROLLER_HELIX_INSTANCE_CAPACITY}.
   */
  public static final String CONTROLLER_HELIX_RESOURCE_CAPACITY_WEIGHT = "controller.helix.default.instance.capacity";

  /**
   * Specifies how frequently the deferred version swap service runs. Default value is 1 minute
   */
  public static final String CONTROLLER_DEFERRED_VERSION_SWAP_SLEEP_MS = "controller.deferred.version.swap.sleep.ms";

  /**
   * Enables / disables the deferred version swap service. Default value is disabled
   */
  public static final String CONTROLLER_DEFERRED_VERSION_SWAP_SERVICE_ENABLED =
      "controller.deferred.version.swap.service.enabled";

  /**
   * Specifies after how long the wait time has passed before emitting a stalled version swap metric. Default is value 1.1 where
   * the buffer time is 10% of the store wait time;
   */
  public static final String DEFERRED_VERSION_SWAP_BUFFER_TIME = "deferred.version.swap.buffer.time";

  /**
   * Specifies the order in which the regions should roll forward in
   */
  public static final String DEFERRED_VERSION_SWAP_REGION_ROLL_FORWARD_ORDER =
      "deferred.version.swap.region.roll.forward.order";

  /**
   * Specifies the number of threads for DeferredVersionSwapService
   */
  public static final String DEFERRED_VERSION_SWAP_THREAD_POOL_SIZE = "deferred.version.swap.thread.pool.size";

  /**
   * Specifies whether deferred version swap is enabled for empty pushes
   */
  public static final String DEFERRED_VERSION_SWAP_FOR_EMPTY_PUSH_ENABLED =
      "deferred.version.swap.for.empty.push.enabled";

  /**
   * Enables / disables allowing dvc clients to perform a target region push with deferred swap. When enabled, dvc clients
   * will be skipped and target regions will not be set and the deferred version swap service will skip checking stores with
   * isDavinciHeartbeatReported set to true. This is a temporary config until delayed ingestion for dvc is complete. Default value is enabled
   */
  public static final String SKIP_DEFERRED_VERSION_SWAP_FOR_DVC_ENABLED = "skip.deferred.version.swap.for.dvc.enabled";

  /*
   * Both Router and Server will maintain an in-memory cache for connection-level ACLs and the following config
   * controls the TTL of the cache per entry.
   */
  public static final String ACL_IN_MEMORY_CACHE_TTL_MS = "acl.in.memory.cache.ttl.ms";

  /**
   * Enables / disables protocol version auto-detection service in parent controller.
   * This service is responsible for detecting the admin operation protocol version to serialize message
   * Default value is enabled (true).
   */
  public static final String CONTROLLER_PROTOCOL_VERSION_AUTO_DETECTION_SERVICE_ENABLED =
      "controller.protocol.version.auto.detection.service.enabled";

  /**
   * Specifies the sleep time for the protocol version auto-detection service between each detection attempt.
   */
  public static final String CONTROLLER_PROTOCOL_VERSION_AUTO_DETECTION_SLEEP_MS =
      "controller.protocol.version.auto.detection.sleep.ms";

  /**
   * If enabled, the controller's get dead store endpoint will be enabled.
   */
  public static final String CONTROLLER_DEAD_STORE_ENDPOINT_ENABLED = "controller.dead.store.endpoint.enabled";

  /**
   * (Only matters if CONTROLLER_DEAD_STORE_ENDPOINT_ENABLED true). Class name of {@link com.linkedin.venice.controller.stats.DeadStoreStats} implementation
   */
  public static final String CONTROLLER_DEAD_STORE_STATS_CLASS_NAME = "controller.dead.store.stats.class.name";

  /**
   * (Only matters if CONTROLLER_DEAD_STORE_ENDPOINT_ENABLED true) Allow the controller to pre-fetch dead store stats before the endpoint is called
   */
  public static final String CONTROLLER_DEAD_STORE_STATS_PRE_FETCH_ENABLED =
      "controller.dead.store.stats.pre.fetch.enabled";

  /**
   * (Only matters if CONTROLLER_DEAD_STORE_ENDPOINT_ENABLED and CONTROLLER_DEAD_STORE_STATS_PRE_FETCH_ENABLED are true) Amount of time in milliseconds to wait before refetching the dead store stats
   */
  public static final String CONTROLLER_DEAD_STORE_STATS_PRE_FETCH_INTERVAL_MS =
      "controller.dead.store.stats.pre.fetch.interval.ms";

  /**
   * (Only matters if CONTROLLER_DEAD_STORE_ENDPOINT_ENABLED true) Prefix of configs to configure the DeadStoreStats implementation
   */
  public static final String CONTROLLER_DEAD_STORE_STATS_PREFIX = "controller.dead.store.stats.";

  /**
   * Enables / disables the Global RT DIV feature. Default value is disabled. The DIV will be centralized in the
   * ConsumptionTask, and leaders will periodically replicate the RT DIV to followers via VT.
   */
  public static final String GLOBAL_RT_DIV_ENABLED = "global.rt.div.enabled";

  /**
   * The interval for cleaning up the idle store ingestion tasks in a centralized way inside KafkaStoreIngestionService.
   * If config value is non-positive, it means the new clean up service is disabled and the old mechanism is still in place.
   * If config value is positive, it means the new clean up service is enabled and the value is the clean up
   * schedule interval in seconds.
   *
   * Once enabled, Store ingestion tasks will not try to close themselves when they are idle; instead, a service
   * is started inside KafkaStoreIngestionService to clean up idle tasks. This is completely eliminate the race
   * conditions between store ingestion task thread and Helix state transition threads when managing the life cycle
   * of a store ingestion task.
   * TODO: Deprecate this config after new clean up service is fully rolled out and stable.
   */
  public static final String SERVER_IDLE_INGESTION_TASK_CLEANUP_INTERVAL_IN_SECONDS =
      "server.idle.ingestion.task.cleanup.interval.in.seconds";
  public static final String PASS_THROUGH_CONFIG_PREFIXES_LIST_KEY = "pass.through.config.prefixes.list";
  /**
   * The threshold in ms to consider a subscribed topic partition problematic without a new message polled since it was
   * subscribed.
   */
  public static final String SERVER_CONSUMER_POLL_TRACKER_STALE_THRESHOLD_IN_SECONDS =
      "server.consumer.poll.tracker.stale.threshold.in.seconds";
  /**
   * Use heartbeat lag instead of offset lag for ready-to-serve check.
   */
  public static final String SERVER_USE_HEARTBEAT_LAG_FOR_READY_TO_SERVE_CHECK_ENABLED =
      "server.use.heartbeat.lag.for.ready.to.serve.check.enabled";

  /**
   * The amount of threads to perform recovery in the DaVinciRecordTransformer, such as scanning local RocksDB.
   */
  public static final String DAVINCI_RECORD_TRANSFORMER_ON_RECOVERY_THREAD_POOL_SIZE =
      "davinci.record.transformer.on.recovery.thread.pool.size";

  /**
   * If enabled, the parent-controller's multitask scheduler service would be enabled
   */
  public static final String MULTITASK_SCHEDULER_SERVICE_ENABLED = "multitask.scheduler.service.enabled";

  /**
   * (Only matters if MULTITASK_SCHEDULER_SERVICE_ENABLED true). Class name of {@link com.linkedin.venice.controller.multitaskscheduler.MultiTaskSchedulerService} implementation
   */
  public static final String STORE_MIGRATION_THREAD_POOL_SIZE = "store.migration.thread.pool.size";

  /**
   * (Only matters if MULTITASK_SCHEDULER_SERVICE_ENABLED true). Class name of {@link com.linkedin.venice.controller.multitaskscheduler.MultiTaskSchedulerService} implementation
   */
  public static final String STORE_MIGRATION_MAX_RETRY_ATTEMPTS = "store.migration.max.retry.attempts";

  /**
   * (Only matters if MULTITASK_SCHEDULER_SERVICE_ENABLED true). Class name of {@link com.linkedin.venice.controller.multitaskscheduler.MultiTaskSchedulerService} implementation
   */
  public static final String STORE_MIGRATION_FABRIC_LIST = "store.migration.fabric.list";

  /**
   * (Only matters if MULTITASK_SCHEDULER_SERVICE_ENABLED true). Class name of {@link com.linkedin.venice.controller.multitaskscheduler.MultiTaskSchedulerService} implementation
   */
  public static final String STORE_MIGRATION_TASK_SCHEDULING_INTERVAL_SECONDS =
      "store.migration.task.scheduling.interval.seconds";

  /**
   * The strategy for how to share memory-heavy objects used in the ingestion hot path.
   */
  public static final String SERVER_INGESTION_TASK_REUSABLE_OBJECTS_STRATEGY =
      "server.ingestion.task.reusable.objects.strategy";

  public static final String CONTROLLER_BACKUP_VERSION_REPLICA_REDUCTION_ENABLED =
      "controller.backup.version.replica.reduction.enabled";

  public static final String DAVINCI_VALIDATE_SPECIFIC_SCHEMA_ENABLED = "davinci.validate.specific.schema.enabled";

  /**
   * List of stores to be treated as dark cluster target stores. If a store is in this list, all
   * writes to this store will be replicated to dark clusters. If empty, no store will be treated as a dark cluster target store.
   */
  public static final String STORES_TO_REPLICATE = "stores.to.replicate";

  /**
   * Whether the cluster is a dark cluster.
   * Default is false (i.e. not a dark cluster).
   */
  public static final String IS_DARK_CLUSTER = "is.dark.cluster";

  /**
   * When dumping topic partition info for each consumer, there will be one line for each partition. This limit will
   * prevent generating log lines for this consumer, if this consumer taking higher partition number than this limit.
   */
  public static final String SERVER_INGESTION_INFO_LOG_LINE_LIMIT = "server.ingestion.info.log.line.limit";

  /**
   * Experiment config to skip the compaction policy update for hybrid store real-time topic during update store operation
   */
  public static final String SKIP_HYBRID_STORE_RT_TOPIC_COMPACTION_POLICY_UPDATE_ENABLED =
      "skip.hybrid.store.rt.topic.compaction.policy.update.enabled";
  /**
   * Whether the child controller in each data center will use the MultiRegionRealTimeTopicSwitcher to send version swap
   * messages to the RT topics in remote data centers.
   * Default is false (i.e. use the RealTimeTopicSwitcher to only write to local RT topic).
   */
  public static final String CONTROLLER_USE_MULTI_REGION_REAL_TIME_TOPIC_SWITCHER_ENABLED =
      "controller.use.multi.region.real.time.topic.switcher.enabled";

  /**
   * Maximum time in seconds for a multi-region Version Swap Message broadcast, including partition acknowledgements
   * across all regions. Default is 120 seconds.
   */
  public static final String CONTROLLER_VERSION_SWAP_BROADCAST_TIMEOUT_SECONDS =
      "controller.version.swap.broadcast.timeout.seconds";

  /**
   * Number of consecutive cycles to wait before removing a replica that does not have a corresponding entry in local
   * customized view cache before removing it from lag monitor. e.g. if this config is set to 10, and we are using the
   * default sleep interval of 60 seconds then we will only remove the replica from lag monitor after at least 600
   * seconds without having any corresponding entry in customized view.
   */
  public static final String SERVER_LAG_MONITOR_CLEANUP_CYCLE = "server.lag.monitor.cleanup.cycle";

  /**
   * Thread pool size for the async store change notifier service that handles store metadata change events.
   * Default is 1.
   */
  public static final String STORE_CHANGE_NOTIFIER_THREAD_POOL_SIZE = "store.change.notifier.thread.pool.size";

  /**
   * User store version number to retain in Parent Controller to limit 'Store' ZNode size.
   */
  public static final String USER_STORE_VERSION_RETENTION_COUNT = "store.version.retention.count.user.store";
  public static final int DEFAULT_USER_STORE_VERSION_RETENTION_COUNT = 5;

  /**
   * System store version number to retain in Parent Controller to limit 'Store' ZNode size.
   */
  public static final String SYSTEM_STORE_VERSION_RETENTION_COUNT = "store.version.retention.count.system.store";
  public static final int DEFAULT_SYSTEM_STORE_VERSION_RETENTION_COUNT = 5;

  /**
   * Whether storage node read quota will fail-open if CV is unavailable during initialization or it will try to use
   * cluster's instance count to calculate a placeholder/fallback value until CV is available.
   */
  public static final String SERVER_READ_QUOTA_INITIALIZATION_FALLBACK_ENABLED =
      "server.read.quota.initialization.fallback.enabled";

  /**
   * Configures the component name used in {@link com.linkedin.venice.utils.LogContext} for structured logging.
   * Defaults to "SERVER" if not set. DaVinci clients and CDC consumers can override this to use their own
   * component names (e.g., "DAVINCI_CLIENT", "DVRT_STATEFUL_CDC", "DVRT_STATELESS_CDC").
   */
  public static final String VENICE_LOG_CONTEXT_COMPONENT = "venice.log.context.component";

  /**
   * Writes ts=0 RMD with every batch PUT for hybrid A/A stores (SOP→EOP), so DCR can
   * distinguish batch keys from truly new keys without reading the value CF on first RT write.
   * Batch DELETEs intentionally skip RMD so rmd==null correctly identifies them as dead keys.
   * Only effective when the store is hybrid and A/A enabled (gated by isHybridMode()).
   * Server-only — DaVinci clients are excluded at flag initialization.
   */
  public static final String SERVER_ADD_RMD_TO_BATCH_PUSH_FOR_HYBRID_STORES =
      "server.add.rmd.to.batch.push.for.hybrid.stores";

  /**
   * Counts logical PUTs during batch ingestion (SOP→EOP), deduplicating speculative execution
   * via key-order comparison. Persisted atomically with the consumption offset. Temporary —
   * replaced by VPJ per-partition count via EOP headers (PR #2642).
   */
  public static final String SERVER_ACTIVE_KEY_COUNT_FOR_ALL_BATCH_PUSH_ENABLED =
      "server.active.key.count.for.all.batch.push.enabled";

  /**
   * Tracks exact active key count for A/A hybrid stores. Leader computes +1/-1/0 (invalidate)
   * signals from old/new value existence during DCR, propagated to followers via VT headers.
   * Count persisted atomically with the consumption offset.
   */
  public static final String SERVER_ACTIVE_KEY_COUNT_FOR_HYBRID_STORE_ENABLED =
      "server.active.key.count.for.hybrid.store.enabled";

  /**
   * Partial-update results larger than this threshold (in bytes) are tracked in the per-partition heavy-key map
   * for amplification detection. Default: 100 KB.
   */
  public static final String PARTIAL_UPDATE_LARGE_RESULT_LOG_THRESHOLD_BYTES =
      "partial.update.large.result.log.threshold.bytes";

  /**
   * How often (in ms) to emit a per-partition summary report of partial-update amplification.
   * Only partitions with large results are reported. Default: -1 (disabled).
   * Set to a positive value (e.g., 60000 for 1 minute) to enable. Set to -1 to disable entirely
   * (no per-record overhead).
   */
  public static final String PARTIAL_UPDATE_AMPLIFICATION_REPORT_INTERVAL_MS =
      "partial.update.amplification.report.interval.ms";

  /**
   * TEST-ONLY. Regions allowed for A/A DCR bug injection: EI (ei4, ei-ltx1). Map of store->region used to inject a
   * bug into A/A DCR for testing in EI. MUST NEVER be enabled in prod. Injection is refused (and logged) for regions
   * not in the server's EI allowlist.
   */
  public static final String SERVER_AA_DCR_BUG_INJECTION_STORE_TO_REGION_MAP =
      "server.aa.dcr.bug.injection.store.to.region.map";
}
