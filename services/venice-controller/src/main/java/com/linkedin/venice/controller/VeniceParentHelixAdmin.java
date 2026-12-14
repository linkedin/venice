package com.linkedin.venice.controller;

import static com.linkedin.venice.controller.VeniceHelixAdmin.VERSION_ID_UNSET;
import static com.linkedin.venice.meta.Store.NON_EXISTING_VERSION;
import static com.linkedin.venice.meta.Version.VERSION_SEPARATOR;
import static com.linkedin.venice.meta.VersionStatus.ERROR;
import static com.linkedin.venice.meta.VersionStatus.KILLED;
import static com.linkedin.venice.meta.VersionStatus.ONLINE;
import static com.linkedin.venice.meta.VersionStatus.PARTIALLY_ONLINE;
import static com.linkedin.venice.meta.VersionStatus.PUSHED;
import static com.linkedin.venice.meta.VersionStatus.ROLLED_BACK;
import static com.linkedin.venice.meta.VersionStatus.STARTED;
import static com.linkedin.venice.serialization.avro.AvroProtocolDefinition.BATCH_JOB_HEARTBEAT;
import static com.linkedin.venice.serialization.avro.AvroProtocolDefinition.PARENT_CONTROLLER_METADATA_SYSTEM_STORE_VALUE;
import static com.linkedin.venice.serialization.avro.AvroProtocolDefinition.PUSH_JOB_DETAILS;
import static com.linkedin.venice.utils.RegionUtils.isRegionPartOfRegionsFilterList;
import static com.linkedin.venice.utils.RegionUtils.parseRegionsFilterList;
import static com.linkedin.venice.views.VeniceView.VIEW_NAME_SEPARATOR;
import static com.linkedin.venice.writer.VeniceWriter.APP_DEFAULT_LOGICAL_TS;
import static com.linkedin.venice.writer.VeniceWriter.DEFAULT_LEADER_METADATA_WRAPPER;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.venice.ConfigConstants;
import com.linkedin.venice.SSLConfig;
import com.linkedin.venice.acl.AclException;
import com.linkedin.venice.acl.DynamicAccessController;
import com.linkedin.venice.annotation.VisibleForTesting;
import com.linkedin.venice.authorization.AceEntry;
import com.linkedin.venice.authorization.AclBinding;
import com.linkedin.venice.authorization.AuthorizerService;
import com.linkedin.venice.authorization.IdentityParser;
import com.linkedin.venice.authorization.Method;
import com.linkedin.venice.authorization.Permission;
import com.linkedin.venice.authorization.Principal;
import com.linkedin.venice.authorization.Resource;
import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.common.VeniceSystemStoreUtils;
import com.linkedin.venice.controller.authorization.SystemStoreAclSynchronizationTask;
import com.linkedin.venice.controller.init.DelegatingClusterLeaderInitializationRoutine;
import com.linkedin.venice.controller.init.SharedInternalRTStoreInitializationRoutine;
import com.linkedin.venice.controller.kafka.AdminTopicUtils;
import com.linkedin.venice.controller.kafka.consumer.AdminConsumerService;
import com.linkedin.venice.controller.kafka.consumer.AdminMetadata;
import com.linkedin.venice.controller.kafka.protocol.admin.AbortMigration;
import com.linkedin.venice.controller.kafka.protocol.admin.AddVersion;
import com.linkedin.venice.controller.kafka.protocol.admin.AdminOperation;
import com.linkedin.venice.controller.kafka.protocol.admin.CreateStoragePersona;
import com.linkedin.venice.controller.kafka.protocol.admin.DeleteStoragePersona;
import com.linkedin.venice.controller.kafka.protocol.admin.DeleteStore;
import com.linkedin.venice.controller.kafka.protocol.admin.DisableStoreRead;
import com.linkedin.venice.controller.kafka.protocol.admin.ETLStoreConfigRecord;
import com.linkedin.venice.controller.kafka.protocol.admin.EnableStoreRead;
import com.linkedin.venice.controller.kafka.protocol.admin.KillOfflinePushJob;
import com.linkedin.venice.controller.kafka.protocol.admin.MetaSystemStoreAutoCreationValidation;
import com.linkedin.venice.controller.kafka.protocol.admin.MigrateStore;
import com.linkedin.venice.controller.kafka.protocol.admin.PauseStore;
import com.linkedin.venice.controller.kafka.protocol.admin.PushStatusSystemStoreAutoCreationValidation;
import com.linkedin.venice.controller.kafka.protocol.admin.ResumeStore;
import com.linkedin.venice.controller.kafka.protocol.admin.RollbackCurrentVersion;
import com.linkedin.venice.controller.kafka.protocol.admin.SchemaMeta;
import com.linkedin.venice.controller.kafka.protocol.admin.SetStoreOwner;
import com.linkedin.venice.controller.kafka.protocol.admin.SetStorePartitionCount;
import com.linkedin.venice.controller.kafka.protocol.admin.StoreCreation;
import com.linkedin.venice.controller.kafka.protocol.admin.UpdateStoragePersona;
import com.linkedin.venice.controller.kafka.protocol.enums.AdminMessageType;
import com.linkedin.venice.controller.kafka.protocol.enums.SchemaType;
import com.linkedin.venice.controller.kafka.protocol.serializer.AdminOperationSerializer;
import com.linkedin.venice.controller.lingeringjob.DefaultLingeringStoreVersionChecker;
import com.linkedin.venice.controller.lingeringjob.LingeringStoreVersionChecker;
import com.linkedin.venice.controller.logcompaction.CompactionManager;
import com.linkedin.venice.controller.migration.MigrationPushStrategyZKAccessor;
import com.linkedin.venice.controller.repush.RepushJobRequest;
import com.linkedin.venice.controller.stats.DegradedModeStats;
import com.linkedin.venice.controller.storeconfig.StoreConfigUpdater;
import com.linkedin.venice.controller.supersetschema.SupersetSchemaGenerator;
import com.linkedin.venice.controller.systemstore.SystemStoreRegionUtils;
import com.linkedin.venice.controller.versionlifecycle.VersionLifecyclePolicy;
import com.linkedin.venice.controllerapi.AdminCommandExecution;
import com.linkedin.venice.controllerapi.AdminTopicMetadataResponse;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.ControllerResponse;
import com.linkedin.venice.controllerapi.JobStatusQueryResponse;
import com.linkedin.venice.controllerapi.LiveStorageNodeCountResponse;
import com.linkedin.venice.controllerapi.MultiSchemaResponse;
import com.linkedin.venice.controllerapi.MultiStoreInfoResponse;
import com.linkedin.venice.controllerapi.NodeReplicasReadinessState;
import com.linkedin.venice.controllerapi.ReadyForDataRecoveryResponse;
import com.linkedin.venice.controllerapi.RegionPushDetailsResponse;
import com.linkedin.venice.controllerapi.RepushInfo;
import com.linkedin.venice.controllerapi.RepushJobResponse;
import com.linkedin.venice.controllerapi.SchemaUsageResponse;
import com.linkedin.venice.controllerapi.StoreComparisonInfo;
import com.linkedin.venice.controllerapi.StoreDeletedValidationResponse;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.controllerapi.UpdateClusterConfigQueryParams;
import com.linkedin.venice.controllerapi.UpdateDarkClusterConfigQueryParams;
import com.linkedin.venice.controllerapi.UpdateStoragePersonaQueryParams;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.exceptions.AdminMessageConsumptionTimeoutException;
import com.linkedin.venice.exceptions.AdminMessageTooLargeException;
import com.linkedin.venice.exceptions.ConcurrentBatchPushException;
import com.linkedin.venice.exceptions.ConfigurationException;
import com.linkedin.venice.exceptions.ErrorType;
import com.linkedin.venice.exceptions.MetaSystemStoreDisabledException;
import com.linkedin.venice.exceptions.ResourceStillExistsException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceHttpException;
import com.linkedin.venice.exceptions.VeniceNoStoreException;
import com.linkedin.venice.exceptions.VeniceProtocolException;
import com.linkedin.venice.exceptions.VeniceRetriableException;
import com.linkedin.venice.exceptions.VeniceUnsupportedOperationException;
import com.linkedin.venice.helix.HelixReadOnlyStoreConfigRepository;
import com.linkedin.venice.helix.HelixReadOnlyZKSharedSchemaRepository;
import com.linkedin.venice.helix.HelixReadOnlyZKSharedSystemStoreRepository;
import com.linkedin.venice.helix.ParentHelixOfflinePushAccessor;
import com.linkedin.venice.helix.Replica;
import com.linkedin.venice.helix.StoragePersonaRepository;
import com.linkedin.venice.helix.ZkStoreConfigAccessor;
import com.linkedin.venice.meta.DegradedDcInfo;
import com.linkedin.venice.meta.ETLStoreConfig;
import com.linkedin.venice.meta.IngestionPauseMode;
import com.linkedin.venice.meta.Instance;
import com.linkedin.venice.meta.MaterializedViewParameters;
import com.linkedin.venice.meta.ReadWriteStoreRepository;
import com.linkedin.venice.meta.RegionPushDetails;
import com.linkedin.venice.meta.RoutersClusterConfig;
import com.linkedin.venice.meta.StorageMode;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.StoreConfig;
import com.linkedin.venice.meta.StoreDataAudit;
import com.linkedin.venice.meta.StoreGraveyard;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.meta.VeniceETLStrategy;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionStatus;
import com.linkedin.venice.meta.VersionStorageModeUpdateReason;
import com.linkedin.venice.meta.ViewConfig;
import com.linkedin.venice.persona.StoragePersona;
import com.linkedin.venice.protocols.controller.PubSubPositionGrpcWireFormat;
import com.linkedin.venice.pubsub.PubSubTopicRepository;
import com.linkedin.venice.pubsub.api.PubSubMessageHeader;
import com.linkedin.venice.pubsub.api.PubSubMessageHeaders;
import com.linkedin.venice.pubsub.api.PubSubProduceResult;
import com.linkedin.venice.pubsub.api.PubSubTopic;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.pushmonitor.ExecutionStatus;
import com.linkedin.venice.pushstatushelper.PushStatusStoreReader;
import com.linkedin.venice.pushstatushelper.PushStatusStoreWriter;
import com.linkedin.venice.schema.GeneratedSchemaID;
import com.linkedin.venice.schema.SchemaEntry;
import com.linkedin.venice.schema.avro.DirectionalSchemaCompatibilityType;
import com.linkedin.venice.schema.rmd.RmdSchemaEntry;
import com.linkedin.venice.schema.writecompute.DerivedSchemaEntry;
import com.linkedin.venice.schema.writecompute.WriteComputeSchemaConverter;
import com.linkedin.venice.security.SSLFactory;
import com.linkedin.venice.status.protocol.BatchJobHeartbeatKey;
import com.linkedin.venice.status.protocol.BatchJobHeartbeatValue;
import com.linkedin.venice.status.protocol.PushJobDetails;
import com.linkedin.venice.status.protocol.PushJobStatusRecordKey;
import com.linkedin.venice.system.store.MetaStoreReader;
import com.linkedin.venice.system.store.MetaStoreWriter;
import com.linkedin.venice.systemstore.schemas.StoreMetaKey;
import com.linkedin.venice.systemstore.schemas.StoreMetaValue;
import com.linkedin.venice.utils.LogContext;
import com.linkedin.venice.utils.ObjectMapperFactory;
import com.linkedin.venice.utils.Pair;
import com.linkedin.venice.utils.ReflectUtils;
import com.linkedin.venice.utils.RegionUtils;
import com.linkedin.venice.utils.RetryUtils;
import com.linkedin.venice.utils.SslUtils;
import com.linkedin.venice.utils.SystemTime;
import com.linkedin.venice.utils.Time;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.VeniceProperties;
import com.linkedin.venice.utils.concurrent.VeniceConcurrentHashMap;
import com.linkedin.venice.utils.locks.AutoCloseableLock;
import com.linkedin.venice.views.MaterializedView;
import com.linkedin.venice.views.VeniceView;
import com.linkedin.venice.views.ViewUtils;
import com.linkedin.venice.writer.VeniceWriter;
import com.linkedin.venice.writer.VeniceWriterFactory;
import com.linkedin.venice.writer.VeniceWriterOptions;
import io.tehuti.metrics.MetricsRepository;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import org.apache.avro.Schema;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang.Validate;
import org.apache.http.HttpStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * This class is a wrapper of {@link VeniceHelixAdmin}, which will be used in parent controller.
 * There should be only one single Parent Controller, which is the endpoint for all the admin data
 * update.
 * For every admin update operation, it will first push admin operation messages to Kafka,
 * then wait for the admin consumer to consume the message.
 * All validations on the updates should be done before the admin operation message is published to Kafka.
 */
public class VeniceParentHelixAdmin implements Admin {
  private static final long SLEEP_INTERVAL_FOR_DATA_CONSUMPTION_IN_MS = 1000;
  private static final Logger LOGGER = LogManager.getLogger(VeniceParentHelixAdmin.class);

  private static final StackTraceElement[] EMPTY_STACK_TRACE = new StackTraceElement[0];

  public static final List<Class<? extends Throwable>> RETRY_FAILURE_TYPES = Collections.singletonList(Exception.class);
  private static final int ROLL_FORWARD_REQUEST_TIMEOUT = 60 * Time.MS_PER_SECOND;
  private static final int CONTROLLER_STORE_POLL_TIMEOUT = 5 * Time.MS_PER_SECOND;
  private static final int DEFERRED_SWAP_RECOVERY_TIMEOUT_MS = 10 * Time.MS_PER_SECOND;
  private static final int ROLLBACK_STATUS_POLL_MAX_ATTEMPTS = 15;
  private static final Duration ROLLBACK_STATUS_POLL_MAX_DURATION = Duration.ofMinutes(2);
  /**
   * The AdminOperation protocol version that introduced
   * {@link com.linkedin.venice.controller.kafka.protocol.admin.AddVersion#rewindEpochTimeInSecondsOverride}.
   * A non-default (>= 0) absolute rewind epoch can only be emitted on the admin topic once the cluster's agreed
   * admin-operation protocol version (persisted in ZK) has advanced to at least this value. Below it, the
   * {@code SemanticDetector} serialization guard rejects the whole AddVersion message rather than silently dropping
   * the unknown field, so we must suppress the epoch and fall back to the relative rewind override instead.
   */
  static final int REWIND_EPOCH_ADMIN_OPERATION_PROTOCOL_VERSION = 106;

  final Map<String, Boolean> asyncSetupEnabledMap;
  private final VeniceHelixAdmin veniceHelixAdmin;
  private final Map<String, VeniceWriter<byte[], byte[], byte[]>> veniceWriterMap;
  private volatile AdminTopicMetadataAccessor adminTopicMetadataAccessor;
  private final byte[] emptyKeyByteArr = new byte[0];
  private final AdminOperationSerializer adminOperationSerializer = new AdminOperationSerializer();
  private final VeniceControllerMultiClusterConfig multiClusterConfigs;
  private final Map<String, Map<String, ReentrantLock>> perStoreAdminLocks = new ConcurrentHashMap<>();
  private final Map<String, ReentrantLock> perClusterAdminLocks = new ConcurrentHashMap<>();
  /**
   * Best-effort abuse protection for version creation. This state is intentionally process-local and starts empty after
   * a parent-controller restart or leadership handoff.
   */
  private final ConcurrentHashMap<String, VersionCreationAttempt> pushRetryCooldownAttempts = new ConcurrentHashMap<>();
  private final Map<String, AdminCommandExecutionTracker> adminCommandExecutionTrackers;
  private final Set<String> executionIdValidatedClusters = new HashSet<>();
  // Only used for setup work which are intended to be short lived and is bounded by the number of venice clusters.
  // Based on JavaDoc "Threads that have not been used for sixty seconds are terminated and removed from the cache."
  private final ExecutorService asyncSetupExecutor = Executors.newCachedThreadPool();
  private final ExecutorService topicCheckerExecutor = Executors.newSingleThreadExecutor();
  private final TerminalStateTopicCheckerForParentController terminalStateTopicChecker;
  private final SystemStoreAclSynchronizationTask systemStoreAclSynchronizationTask;
  private final UserSystemStoreLifeCycleHelper systemStoreLifeCycleHelper;
  private final DegradedModeStats degradedModeStats;
  private final DegradedModeRecoveryService degradedModeRecoveryService;

  private Time timer = new SystemTime();
  private Optional<SSLFactory> sslFactory = Optional.empty();

  private final MigrationPushStrategyZKAccessor pushStrategyZKAccessor;

  private final PubSubTopicRepository pubSubTopicRepository;

  private ParentHelixOfflinePushAccessor offlinePushAccessor;

  /**
   * The parent controller no longer writes or truncates version topics, so errored version topics are
   * neither retained nor cleaned up here. {@link #maxErroredTopicNumToKeep} now only gates: cleanup of
   * the corresponding stream-reprocessing topic in {@link #killOfflinePush(String, String, boolean)}
   * (when it is 0); and, in {@link #truncateTopicsOptionally}, whether an errored push's stream-reprocessing
   * topic is skipped for truncation and reported as such in the status details (when it is greater than 0).
   */
  private int maxErroredTopicNumToKeep;

  private final int waitingTimeForConsumptionMs;

  private Optional<DynamicAccessController> accessController;

  private final Optional<AuthorizerService> authorizerService;

  private final ExecutorService systemStoreAclSynchronizationExecutor;

  private final LingeringStoreVersionChecker lingeringStoreVersionChecker;

  private final ParentSchemaOrchestrator parentSchemaOrchestrator;
  private final ParentVersionOrchestrator parentVersionOrchestrator;

  private final IdentityParser identityParser;
  private final LogContext logContext;

  private static final Set<VersionStatus> TERMINAL_VERSION_SWAP_STATUSES =
      Utils.setOf(ONLINE, PARTIALLY_ONLINE, KILLED, ERROR);

  // Visible for testing
  public VeniceParentHelixAdmin(
      VeniceHelixAdmin veniceHelixAdmin,
      VeniceControllerMultiClusterConfig multiClusterConfigs,
      MetricsRepository metricsRepository) {
    this(veniceHelixAdmin, multiClusterConfigs, false, Optional.empty(), Optional.empty(), metricsRepository);
  }

  // Visible for testing
  public VeniceParentHelixAdmin(
      VeniceHelixAdmin veniceHelixAdmin,
      VeniceControllerMultiClusterConfig multiClusterConfigs,
      boolean sslEnabled,
      Optional<SSLConfig> sslConfig,
      Optional<AuthorizerService> authorizerService,
      MetricsRepository metricsRepository) {
    this(
        veniceHelixAdmin,
        multiClusterConfigs,
        sslEnabled,
        sslConfig,
        Optional.empty(),
        authorizerService,
        new DefaultLingeringStoreVersionChecker(),
        metricsRepository);
  }

  // Visible for testing
  public VeniceParentHelixAdmin(
      VeniceHelixAdmin veniceHelixAdmin,
      VeniceControllerMultiClusterConfig multiClusterConfigs,
      boolean sslEnabled,
      Optional<SSLConfig> sslConfig,
      Optional<DynamicAccessController> accessController,
      Optional<AuthorizerService> authorizerService,
      LingeringStoreVersionChecker lingeringStoreVersionChecker,
      MetricsRepository metricsRepository) {
    this(
        veniceHelixAdmin,
        multiClusterConfigs,
        sslEnabled,
        sslConfig,
        accessController,
        authorizerService,
        lingeringStoreVersionChecker,
        WriteComputeSchemaConverter.getInstance(), // TODO: make it an input param
        Optional.empty(),
        new PubSubTopicRepository(),
        null,
        null,
        null,
        metricsRepository);
  }

  public VeniceParentHelixAdmin(
      VeniceHelixAdmin veniceHelixAdmin,
      VeniceControllerMultiClusterConfig multiClusterConfigs,
      boolean sslEnabled,
      Optional<SSLConfig> sslConfig,
      Optional<DynamicAccessController> accessController,
      Optional<AuthorizerService> authorizerService,
      LingeringStoreVersionChecker lingeringStoreVersionChecker,
      WriteComputeSchemaConverter writeComputeSchemaConverter,
      Optional<SupersetSchemaGenerator> externalSupersetSchemaGenerator,
      PubSubTopicRepository pubSubTopicRepository,
      DelegatingClusterLeaderInitializationRoutine initRoutineForPushJobDetailsSystemStore,
      DelegatingClusterLeaderInitializationRoutine initRoutineForHeartbeatSystemStore,
      DelegatingClusterLeaderInitializationRoutine initRoutineForParentControllerMetadataSystemStore,
      MetricsRepository metricsRepository) {

    Validate.notNull(lingeringStoreVersionChecker);
    Validate.notNull(writeComputeSchemaConverter);
    this.veniceHelixAdmin = veniceHelixAdmin;
    this.multiClusterConfigs = multiClusterConfigs;
    this.logContext = multiClusterConfigs.getLogContext();
    this.waitingTimeForConsumptionMs = this.multiClusterConfigs.getParentControllerWaitingTimeForConsumptionMs();
    this.veniceWriterMap = new ConcurrentHashMap<>();
    this.adminTopicMetadataAccessor = new ZkAdminTopicMetadataAccessor(
        this.veniceHelixAdmin.getZkClient(),
        this.veniceHelixAdmin.getAdapterSerializer(),
        this.multiClusterConfigs);
    this.adminCommandExecutionTrackers = new HashMap<>();
    this.asyncSetupEnabledMap = new VeniceConcurrentHashMap<>();
    this.accessController = accessController;
    this.authorizerService = authorizerService;
    this.pubSubTopicRepository = pubSubTopicRepository;
    this.systemStoreAclSynchronizationExecutor =
        authorizerService.map(service -> Executors.newSingleThreadExecutor()).orElse(null);
    if (sslEnabled) {
      try {
        String sslFactoryClassName = this.multiClusterConfigs.getSslFactoryClassName();
        Properties sslProperties = sslConfig.get().getSslProperties();
        sslFactory = Optional.of(SslUtils.getSSLFactory(sslProperties, sslFactoryClassName));
      } catch (Exception e) {
        LOGGER.error("Failed to create SSL engine", e);
        throw new VeniceException(e);
      }
    }
    for (String cluster: this.multiClusterConfigs.getClusters()) {
      VeniceControllerClusterConfig config = this.multiClusterConfigs.getControllerConfig(cluster);
      adminCommandExecutionTrackers.put(
          cluster,
          new AdminCommandExecutionTracker(
              config.getClusterName(),
              this.veniceHelixAdmin.getExecutionIdAccessor(),
              this.veniceHelixAdmin.getControllerClientMap(config.getClusterName())));
      perStoreAdminLocks.put(cluster, new ConcurrentHashMap<>());
      perClusterAdminLocks.put(cluster, new ReentrantLock());
    }
    this.pushStrategyZKAccessor = new MigrationPushStrategyZKAccessor(
        this.veniceHelixAdmin.getZkClient(),
        this.veniceHelixAdmin.getAdapterSerializer());
    this.maxErroredTopicNumToKeep = this.multiClusterConfigs.getParentControllerMaxErroredTopicNumToKeep();
    this.offlinePushAccessor = new ParentHelixOfflinePushAccessor(
        this.veniceHelixAdmin.getZkClient(),
        this.veniceHelixAdmin.getAdapterSerializer());
    terminalStateTopicChecker = new TerminalStateTopicCheckerForParentController(
        this,
        this.veniceHelixAdmin.getStoreConfigRepo(),
        this.multiClusterConfigs.getTerminalStateTopicCheckerDelayMs());
    topicCheckerExecutor.submit(terminalStateTopicChecker);
    systemStoreAclSynchronizationTask =
        authorizerService
            .map(
                service -> new SystemStoreAclSynchronizationTask(
                    service,
                    this,
                    this.multiClusterConfigs.getSystemStoreAclSynchronizationDelayMs()))
            .orElse(null);
    if (systemStoreAclSynchronizationTask != null) {
      systemStoreAclSynchronizationExecutor.submit(systemStoreAclSynchronizationTask);
    }
    this.lingeringStoreVersionChecker = lingeringStoreVersionChecker;
    systemStoreLifeCycleHelper = new UserSystemStoreLifeCycleHelper(this, authorizerService, multiClusterConfigs);

    // Initialize degraded mode stats and recovery service. The recovery service (and the
    // DC duration monitor that lives alongside it) is only instantiated when at least one
    // cluster on this parent has auto-recovery enabled at startup. When that flag is off
    // everywhere the service stays null — duration metrics are NOT emitted in that case,
    // and call sites null-check the field. Hot-flipping the config later requires a
    // controller restart to spawn the service.
    DegradedModeStats degradedStats = null;
    try {
      degradedStats = new DegradedModeStats(metricsRepository);
    } catch (Exception e) {
      LOGGER.warn("Failed to initialize DegradedModeStats. Metrics will be disabled.", e);
    }
    this.degradedModeStats = degradedStats;
    // Only spin up the recovery service (and its thread pools + scheduled monitor) if at least
    // one cluster on this parent has auto-recovery enabled. Hot-enabling the config later
    // requires a controller restart to spawn the service. Call sites null-check the field.
    boolean anyClusterHasAutoRecovery = this.multiClusterConfigs.getClusters()
        .stream()
        .anyMatch(cluster -> this.multiClusterConfigs.getControllerConfig(cluster).isDegradedModeAutoRecoveryEnabled());
    if (anyClusterHasAutoRecovery) {
      int recoveryThreadPoolSize = this.multiClusterConfigs.getCommonConfig().getDegradedModeRecoveryThreadPoolSize();
      this.degradedModeRecoveryService =
          new DegradedModeRecoveryService(this, degradedModeStats, recoveryThreadPoolSize, this.multiClusterConfigs);
      this.degradedModeRecoveryService.startDegradedDcMonitor(this.multiClusterConfigs.getClusters());
    } else {
      this.degradedModeRecoveryService = null;
      LOGGER.info("Degraded-mode auto-recovery is disabled on all clusters. Recovery service not started.");
    }

    this.parentSchemaOrchestrator = new ParentSchemaOrchestrator(
        this,
        veniceHelixAdmin.getStoreSchemaManager(),
        writeComputeSchemaConverter,
        externalSupersetSchemaGenerator);
    this.parentVersionOrchestrator = new ParentVersionOrchestrator(this);
    Class<IdentityParser> identityParserClass =
        ReflectUtils.loadClass(multiClusterConfigs.getCommonConfig().getIdentityParserClassName());
    this.identityParser = ReflectUtils.callConstructor(identityParserClass, new Class[0], new Object[0]);

    String pushJobDetailsStoreClusterName = getMultiClusterConfigs().getPushJobStatusStoreClusterName();
    boolean initializePushJobDetailsStore = !StringUtils.isEmpty(pushJobDetailsStoreClusterName);
    if (initRoutineForPushJobDetailsSystemStore != null) {
      if (initializePushJobDetailsStore) {
        UpdateStoreQueryParams updateStoreQueryParamsForPushJobDetails =
            new UpdateStoreQueryParams().setActiveActiveReplicationEnabled(true);
        initRoutineForPushJobDetailsSystemStore.setDelegate(
            new SharedInternalRTStoreInitializationRoutine(
                pushJobDetailsStoreClusterName,
                VeniceSystemStoreUtils.getPushJobDetailsStoreName(),
                PUSH_JOB_DETAILS,
                multiClusterConfigs,
                this,
                PushJobStatusRecordKey.getClassSchema(),
                updateStoreQueryParamsForPushJobDetails));
      } else {
        initRoutineForPushJobDetailsSystemStore.setAllowEmptyDelegateInitializationToSucceed();
      }
    }

    String batchJobHeartbeatStoreClusterName = getMultiClusterConfigs().getBatchJobHeartbeatStoreCluster();
    boolean initializeBatchJobHeartbeatStore = !StringUtils.isEmpty(batchJobHeartbeatStoreClusterName);
    if (initRoutineForHeartbeatSystemStore != null) {
      if (initializeBatchJobHeartbeatStore) {
        UpdateStoreQueryParams updateStoreQueryParamsForHeartbeatSystemStore =
            new UpdateStoreQueryParams().setActiveActiveReplicationEnabled(true);
        initRoutineForHeartbeatSystemStore.setDelegate(
            new SharedInternalRTStoreInitializationRoutine(
                batchJobHeartbeatStoreClusterName,
                BATCH_JOB_HEARTBEAT.getSystemStoreName(),
                BATCH_JOB_HEARTBEAT,
                multiClusterConfigs,
                this,
                BatchJobHeartbeatKey.getClassSchema(),
                updateStoreQueryParamsForHeartbeatSystemStore));
      } else {
        initRoutineForHeartbeatSystemStore.setAllowEmptyDelegateInitializationToSucceed();
      }
    }

    String parentControllerMetadataStoreClusterName =
        getMultiClusterConfigs().getParentControllerMetadataStoreClusterName();
    boolean initializeParentControllerMetadataStore = !StringUtils.isEmpty(parentControllerMetadataStoreClusterName);
    if (initRoutineForParentControllerMetadataSystemStore != null) {
      if (initializeParentControllerMetadataStore) {
        UpdateStoreQueryParams updateStoreQueryParamsForParentControllerMetadataStore =
            new UpdateStoreQueryParams().setActiveActiveReplicationEnabled(true);
        initRoutineForParentControllerMetadataSystemStore.setDelegate(
            new SharedInternalRTStoreInitializationRoutine(
                parentControllerMetadataStoreClusterName,
                VeniceSystemStoreUtils
                    .getParentControllerMetadataStoreNameForCluster(parentControllerMetadataStoreClusterName),
                PARENT_CONTROLLER_METADATA_SYSTEM_STORE_VALUE,
                multiClusterConfigs,
                this,
                Schema.create(Schema.Type.STRING),
                updateStoreQueryParamsForParentControllerMetadataStore));
      } else {
        initRoutineForParentControllerMetadataSystemStore.setAllowEmptyDelegateInitializationToSucceed();
      }
    }
  }

  // For testing purpose.
  void setMaxErroredTopicNumToKeep(int maxErroredTopicNumToKeep) {
    this.maxErroredTopicNumToKeep = maxErroredTopicNumToKeep;
  }

  void setVeniceWriterForCluster(String clusterName, VeniceWriter writer) {
    veniceWriterMap.putIfAbsent(clusterName, writer);
  }

  /**
   * Initialize Venice storage cluster in Helix by:
   * <ul>
   *  <li> creating and configuring required properties in Helix.</li>
   *  <li> waiting resource's (partial) partition to appear in the external view.</li>
   *  <li> making sure admin Kafka topics is created.</li>
   *  <li> creating a Venice writer for the cluster.</li>
   * </ul>
   * @param clusterName Venice cluster name.
   */
  @Override
  public synchronized void initStorageCluster(String clusterName) {
    /*
     * We might not be able to call a lot of functions of veniceHelixAdmin since
     * current controller might not be the leader controller for the given clusterName
     * Even current controller is leader controller, it will take some time to become 'leader'
     * since VeniceHelixAdmin.start won't wait for state becomes 'Leader', but a lot of
     * VeniceHelixAdmin functions have 'leadership' check.
     */

    // Check whether the admin topic exists or not.
    // eg. venice_admin_cluster_1
    PubSubTopic topicName = pubSubTopicRepository.getTopic(AdminTopicUtils.getTopicNameFromClusterName(clusterName));
    TopicManager topicManager = getTopicManager();
    if (topicManager.containsTopicAndAllPartitionsAreOnline(topicName)) {
      LOGGER.info("Admin topic: {} for cluster: {} already exists.", topicName, clusterName);
    } else {
      // Create Kafka topic.
      topicManager.createTopic(
          topicName,
          AdminTopicUtils.PARTITION_NUM_FOR_ADMIN_TOPIC,
          getMultiClusterConfigs().getControllerConfig(clusterName).getAdminTopicReplicationFactor(),
          true,
          false,
          getMultiClusterConfigs().getControllerConfig(clusterName).getMinInSyncReplicasAdminTopics());
      LOGGER.info("Created admin topic: {} for cluster: {}", topicName, clusterName);
    }

    // Initialize producer.
    veniceWriterMap.computeIfAbsent(clusterName, (key) -> {
      /**
       * Venice just needs to check seq id in {@link com.linkedin.venice.controller.kafka.consumer.AdminConsumptionTask} to catch the following scenarios:
       * 1. Data missing;
       * 2. Data out of order;
       * 3. Data duplication;
       */
      return getVeniceWriterFactory().createVeniceWriter(
          new VeniceWriterOptions.Builder(topicName.getName()).setTime(getTimer())
              .setPartitionCount(AdminTopicUtils.PARTITION_NUM_FOR_ADMIN_TOPIC)
              .build());
    });

    getVeniceHelixAdmin().initStorageCluster(clusterName);
    asyncSetupEnabledMap.put(clusterName, true);
  }

  /**
   * Test if a cluster is valid (in Helix cluster list).
   * @param clusterName Venice cluster name.
   * @return <code>true</code> if input cluster is in Helix cluster list;
   *         <code>false</code> otherwise.
   */
  @Override
  public boolean isClusterValid(String clusterName) {
    return getVeniceHelixAdmin().isClusterValid(clusterName);
  }

  public void sendAdminMessageAndWaitForConsumed(String clusterName, String storeName, AdminOperation message) {
    /*
     * Capture the writer reference once at method entry (single lookup, defensive -- the map is
     * never removed-from in current code).
     */
    VeniceWriter<byte[], byte[], byte[]> veniceWriter = veniceWriterMap.get(clusterName);
    if (veniceWriter == null) {
      throw new VeniceException("Cluster: " + clusterName + " is not started yet!");
    }

    /*
     * Validate + size pre-flight before acquiring any locks. On the failure path no lock is held,
     * no execution id is allocated, checkAndRepairCorruptedExecutionId is skipped, and oversized
     * requests don't queue on the admin lock blocking other ops.
     */
    int writerSchemaId = getWriterSchemaIdFromZK(clusterName);
    try {
      adminOperationSerializer.validate(message, writerSchemaId);

      /*
       * Size probe with a Long.MAX_VALUE placeholder for the execution id (largest possible Avro
       * varint encoding, so a passing probe guarantees the real serialization fits). Restored via
       * try/finally so the caller's AdminOperation is observably unmutated on either path.
       */
      long savedExecutionId = message.executionId;
      message.executionId = Long.MAX_VALUE;
      try {
        int probeSize = emptyKeyByteArr.length + adminOperationSerializer.serialize(message, writerSchemaId).length;
        if (probeSize > AdminTopicUtils.MAX_ADMIN_MESSAGE_PAYLOAD_SIZE_BYTES) {
          throw new AdminMessageTooLargeException(
              AdminMessageType.valueOf(message).name(),
              probeSize,
              AdminTopicUtils.MAX_ADMIN_MESSAGE_PAYLOAD_SIZE_BYTES);
        }
      } finally {
        message.executionId = savedExecutionId;
      }

      acquireAdminMessageExecutionIdLock(clusterName);
      try {
        checkAndRepairCorruptedExecutionId(clusterName);
        // Obtain the cluster level read lock so during a graceful shutdown or leadership handover there will be no
        // execution id gap (execution id is generated but the message is not sent).
        try (AutoCloseableLock ignore = veniceHelixAdmin.getHelixVeniceClusterResources(clusterName)
            .getClusterLockManager()
            .createClusterReadLock()) {

          /* Acquire execution id. The pre-flight size check above ensures produce will not reject for size. */
          AdminCommandExecutionTracker adminCommandExecutionTracker = adminCommandExecutionTrackers.get(clusterName);
          AdminCommandExecution execution =
              adminCommandExecutionTracker.createExecution(AdminMessageType.valueOf(message).name());
          message.executionId = execution.getExecutionId();
          byte[] serializedValue = adminOperationSerializer.serialize(message, writerSchemaId);
          PubSubMessageHeaders pubSubMessageHeaders = new PubSubMessageHeaders();
          try {
            pubSubMessageHeaders.add(
                new PubSubMessageHeader(
                    PubSubMessageHeaders.EXECUTION_ID_KEY,
                    ByteBuffer.allocate(Long.BYTES).putLong(message.executionId).array()));
            Future<PubSubProduceResult> future = veniceWriter.put(
                emptyKeyByteArr,
                serializedValue,
                writerSchemaId,
                null,
                DEFAULT_LEADER_METADATA_WRAPPER,
                APP_DEFAULT_LOGICAL_TS,
                null,
                null,
                null,
                pubSubMessageHeaders);
            veniceWriter.flush();
            PubSubProduceResult produceResult = future.get();

            LOGGER.info(
                "Sent message: {} to {}, position: {}",
                message,
                Utils.getReplicaId(produceResult.getTopic(), produceResult.getPartition()),
                produceResult.getPubSubPosition());
          } catch (Exception e) {
            throw new VeniceException("Got exception during sending message to Kafka -- " + e.getMessage(), e);
          }
          // TODO Remove the admin command execution tracking code since no one is using it (might not even be working).
          adminCommandExecutionTracker.startTrackingExecution(execution);
        }
      } finally {
        releaseAdminMessageExecutionIdLock(clusterName);
      }
    } catch (AdminMessageTooLargeException e) {
      /*
       * Pre-fix the visible signal was the resulting admin-queue stall; post-fix that stall is
       * gone, so log the rejection with structured fields -- this plus the HTTP 413 + explicit
       * reason in the response body is enough signal without a dedicated metric.
       */
      LOGGER.warn(
          "Admin message rejected for size before execution-id allocation. cluster={}, store={}, operation={}, size={} bytes, max={} bytes.",
          clusterName,
          storeName,
          e.getOperationName(),
          e.getSize(),
          e.getMax());
      throw e;
    } catch (VeniceProtocolException e) {
      /*
       * Catches VeniceProtocolException from either the pre-flight (validate / size-probe serialize)
       * or the post-lock serialize, so the same logging + stats fire regardless of where it was raised.
       */
      LOGGER.error(
          "Failed to serialize admin message in cluster {}: {}. "
              + "Please check the schema compatibility. Full error message: {}",
          clusterName,
          message,
          e.getMessage());
      getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName)
          .getVeniceAdminStats()
          .recordFailedSerializingAdminOperationMessageCount();
      throw e;
    }
    waitingMessageToBeConsumed(clusterName, storeName, message.executionId);
  }

  @Override
  public void deleteValueSchemas(String clusterName, String storeName, Set<Integer> unusedValueSchemaIds) {
    parentSchemaOrchestrator.deleteValueSchemas(clusterName, storeName, unusedValueSchemaIds);
  }

  /**
   * This method is used to auto-migrate a store from one cluster to another.
   * @param srcClusterName
   * @param destClusterName
   * @param storeName
   * @param currStep
   * @param abortOnFailure
   */
  @Override
  public void autoMigrateStore(
      String srcClusterName,
      String destClusterName,
      String storeName,
      Optional<Integer> currStep,
      Optional<Integer> pauseAfterStep,
      Optional<Boolean> abortOnFailure) {
    veniceHelixAdmin
        .autoMigrateStore(srcClusterName, destClusterName, storeName, currStep, pauseAfterStep, abortOnFailure);
  }

  @Override
  public Set<Integer> getInUseValueSchemaIds(String clusterName, String storeName) {
    Map<String, ControllerClient> controllerClients = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    Set<Integer> result = new HashSet<>();
    for (Map.Entry<String, ControllerClient> entry: controllerClients.entrySet()) {
      String region = entry.getKey();
      ControllerClient controllerClient = entry.getValue();
      SchemaUsageResponse response = controllerClient.getInUseSchemaIds(storeName);
      if (response.isError()) {
        if (response.isError()) {
          LOGGER.error(
              "Could not query store from region: " + region + " for cluster: " + clusterName + ". "
                  + response.getError());
        }
        return Collections.emptySet();
      } else {
        // make union of all used schemas
        result.addAll(response.getInUseValueSchemaIds());
      }
    }
    return result;
  }

  /**
   * Fetches the writer schema ID from ZK.
   * If the upstream protocol version (the one in /adminTopicMetadataV2) is -1 or larger than latest schema, returns the latest;
   * otherwise, returns the version in ZK.
   * @param clusterName The name of the cluster for which the writer schema id is to be fetched.
   * @return The writer schema id to be used to serialize the admin operation.
   */
  private int getWriterSchemaIdFromZK(String clusterName) {
    AdminMetadata metadata = adminTopicMetadataAccessor.getMetadata(clusterName);
    int adminOperationProtocolVersion = metadata.getAdminOperationProtocolVersion().intValue();
    return (adminOperationProtocolVersion > 0
        && adminOperationProtocolVersion <= AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION)
            ? adminOperationProtocolVersion
            : AdminOperationSerializer.LATEST_SCHEMA_ID_FOR_ADMIN_OPERATION;
  }

  private void checkAndRepairCorruptedExecutionId(String clusterName) {
    if (!executionIdValidatedClusters.contains(clusterName)) {
      ExecutionIdAccessor executionIdAccessor = getVeniceHelixAdmin().getExecutionIdAccessor();
      long lastGeneratedExecutionId = executionIdAccessor.getLastGeneratedExecutionId(clusterName);
      long lastConsumedExecutionId =
          AdminTopicMetadataAccessor.getExecutionId(adminTopicMetadataAccessor.getMetadata(clusterName));
      if (lastGeneratedExecutionId < lastConsumedExecutionId) {
        // Invalid state, resetting the last generated execution id to last consumed execution id.
        LOGGER.warn(
            "Invalid executionId state detected, last generated execution id: {}, last consumed execution id: {}. "
                + "Resetting last generated execution id to: {}",
            lastGeneratedExecutionId,
            lastConsumedExecutionId,
            lastConsumedExecutionId);
        executionIdAccessor.updateLastGeneratedExecutionId(clusterName, lastConsumedExecutionId);
      }
      executionIdValidatedClusters.add(clusterName);
    }
  }

  private void waitingMessageToBeConsumed(String clusterName, String storeName, long executionId) {
    // Blocking until consumer consumes the new message or timeout
    long startTime = SystemTime.INSTANCE.getMilliseconds();
    while (true) {
      Long consumedExecutionId = getVeniceHelixAdmin().getLastSucceededExecutionId(clusterName, storeName);
      if (consumedExecutionId != null && consumedExecutionId >= executionId) {
        break;
      }
      // Check whether timeout
      long currentTime = SystemTime.INSTANCE.getMilliseconds();
      if (currentTime - startTime > waitingTimeForConsumptionMs) {
        Exception lastException =
            (storeName == null) ? null : getVeniceHelixAdmin().getLastExceptionForStore(clusterName, storeName);
        String errMsg =
            "Timed out after waiting for " + waitingTimeForConsumptionMs + "ms for admin consumption to catch up.";
        errMsg += " Consumed execution id: " + consumedExecutionId + ", waiting to be consumed id: " + executionId;
        errMsg += (lastException == null) ? "" : " Last exception: " + lastException.getMessage();
        throw new AdminMessageConsumptionTimeoutException(errMsg, lastException);
      }

      LOGGER.info(
          "Waiting execution id: {} to be consumed, currently at: {} clusterName: {} storeName: {}",
          executionId,
          consumedExecutionId,
          clusterName,
          storeName);
      Utils.sleep(SLEEP_INTERVAL_FOR_DATA_CONSUMPTION_IN_MS);
    }
    LOGGER.info("The message has been consumed, execution id: {}", executionId);
  }

  /**
   * Acquire the cluster level lock used to ensure no duplicate admin message execution id is generated and admin
   * messages are written to the admin topic in the correct order (with incrementing execution id).
   * This lock is held when generating the new execution and writing the admin message with the new execution id to the
   * admin topic.
   */
  private void acquireAdminMessageExecutionIdLock(String clusterName) {
    try {
      if (clusterName == null) {
        throw new VeniceException("Cannot acquire admin message execution id lock with a null cluster name");
      }
      boolean acquired =
          perClusterAdminLocks.get(clusterName).tryLock(waitingTimeForConsumptionMs, TimeUnit.MILLISECONDS);
      if (!acquired) {
        throw new VeniceException(
            "Failed to acquire cluster level admin message execution id lock after waiting for "
                + waitingTimeForConsumptionMs
                + "ms. Another ongoing admin operation might be holding up the lock for cluster:" + clusterName);
      }
    } catch (InterruptedException e) {
      throw new VeniceException("Got interrupted during acquiring lock", e);
    }
  }

  private void releaseAdminMessageExecutionIdLock(String clusterName) {
    if (clusterName == null) {
      throw new VeniceException("Cannot release admin message execution id lock with null cluster name");
    }
    perClusterAdminLocks.get(clusterName).unlock();
  }

  /**
   * Acquire the store level lock used to ensure no other admin operation is performed on the same store while the
   * ongoing admin operation is being performed.
   * This lock is held when generating, writing and processing the admin messages for the given store.
   */
  void acquireAdminMessageLock(String clusterName, String storeName) {
    try {
      if (clusterName == null) {
        throw new VeniceException("Cannot acquire admin message lock with a null cluster name");
      }
      if (storeName == null) {
        throw new VeniceException("Cannot acquire admin message lock with a null name");
      }
      // First check whether an exception already exist in the admin channel for the given store
      String regularStoreName = VeniceSystemStoreType.getSystemStoreType(storeName) == VeniceSystemStoreType.META_STORE
          ? VeniceSystemStoreType.META_STORE.extractRegularStoreName(storeName)
          : storeName;
      Exception lastException = getVeniceHelixAdmin().getLastExceptionForStore(clusterName, regularStoreName);
      if (lastException != null) {
        throw new VeniceException(
            "Unable to start new admin operations for store: " + storeName + " in cluster: " + clusterName
                + " due to existing exception: " + lastException.getMessage(),
            lastException);
      }
      Lock storeAdminLock =
          perStoreAdminLocks.get(clusterName).computeIfAbsent(regularStoreName, k -> new ReentrantLock());
      boolean acquired = storeAdminLock.tryLock(waitingTimeForConsumptionMs, TimeUnit.MILLISECONDS);
      if (!acquired) {
        throw new VeniceException(
            "Failed to acquire store level admin message lock after waiting for " + waitingTimeForConsumptionMs
                + "ms. Another ongoing admin operation might be holding up the lock for store:" + storeName);
      }
    } catch (InterruptedException e) {
      throw new VeniceException("Got interrupted during acquiring lock", e);
    }
  }

  void releaseAdminMessageLock(String clusterName, String storeName) {
    if (clusterName == null) {
      throw new VeniceException("Cannot release admin message lock with null cluster name");
    }
    if (storeName == null) {
      throw new VeniceException("Cannot release admin message lock with null store name");
    }
    Lock storeAdminMessageLock = perStoreAdminLocks.get(clusterName)
        .get(
            VeniceSystemStoreType.getSystemStoreType(storeName) == VeniceSystemStoreType.META_STORE
                ? VeniceSystemStoreType.META_STORE.extractRegularStoreName(storeName)
                : storeName);
    if (storeAdminMessageLock != null) {
      storeAdminMessageLock.unlock();
    }
  }

  /**
   * Create a store by sending {@link AdminMessageType#STORE_CREATION STORE_CREATION} admin message to the Kafka admin topic,
   * sending {@link AdminMessageType#META_SYSTEM_STORE_AUTO_CREATION_VALIDATION META_SYSTEM_STORE_AUTO_CREATION_VALIDATION} admin message,
   * and performing initialization steps for using authorize server to manage ACLs for the input store.
   */
  @Override
  public void createStore(
      String clusterName,
      String storeName,
      String owner,
      String keySchema,
      String valueSchema,
      boolean isSystemStore,
      Optional<String> accessPermissions) {
    acquireAdminMessageLock(clusterName, storeName);
    try {
      valueSchema = getVeniceHelixAdmin().getStoreSchemaManager()
          .normalizeSchemaForMigration(clusterName, storeName, valueSchema);
      getVeniceHelixAdmin()
          .checkPreConditionForCreateStore(clusterName, storeName, keySchema, valueSchema, isSystemStore, false);
      LOGGER.info("Adding store: {} to cluster: {}", storeName, clusterName);

      // Provisioning ACL needs to be the first step in store creation process.
      provisionAclsForStore(storeName, accessPermissions, Collections.emptyList());
      sendStoreCreationAdminMessage(clusterName, storeName, owner, keySchema, valueSchema);
      /**
       * If the newly created store operation is triggered by store migration, Parent Controller will skip the system store
       * auto-materialization since the system stores will be taken care by store migration logic.
       * Otherwise, for each user store level system store, we will send admin message to validate the creation is successful.
       */
      boolean isStoreMigrating = false;
      ZkStoreConfigAccessor storeConfigAccessor =
          getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName).getStoreConfigAccessor();
      if (storeConfigAccessor.containsConfig(storeName)) {
        StoreConfig storeConfig = storeConfigAccessor.getStoreConfig(storeName);
        isStoreMigrating = !storeConfig.isDeleting() && clusterName.equals(storeConfig.getMigrationDestCluster());
        if (isStoreMigrating) {
          LOGGER.info(
              "Store: {} is migrating to cluster: {}, will skip system store auto-materialization",
              storeName,
              clusterName);
        }
      }
      // Don't materialize system stores for system stores.
      if (!isStoreMigrating && !isSystemStore) {
        for (VeniceSystemStoreType systemStoreType: getSystemStoreLifeCycleHelper()
            .materializeSystemStoresForUserStore(clusterName, storeName)) {
          LOGGER.info(
              "Materializing system store: {} for store: {} in cluster: {}",
              systemStoreType,
              storeName,
              clusterName);
          sendUserSystemStoreCreationValidationAdminMessage(clusterName, storeName, systemStoreType);
        }
      }
      if (VeniceSystemStoreType.BATCH_JOB_HEARTBEAT_STORE.getPrefix().equals(storeName)) {
        setupResourceForBatchJobHeartbeatStore(storeName);
      }

    } finally {
      releaseAdminMessageLock(clusterName, storeName);
    }

    /**
     * Enable storage quota and user-store write quota after store creation.
     * For store migration use cases, a following store update restores the source store's quota settings.
     * Check {@link VeniceHelixAdmin#migrateStore} for more details.
      */
    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setStorageNodeReadQuotaEnabled(true);
    if (!isSystemStore && !VeniceSystemStoreUtils.isSystemStore(storeName)) {
      params.setWriteQuotaEnabled(true);
    }
    updateStore(clusterName, storeName, params);
  }

  private void sendStoreCreationAdminMessage(
      String clusterName,
      String storeName,
      String owner,
      String keySchema,
      String valueSchema) {
    // Write store creation message to Kafka
    final StoreCreation storeCreation = (StoreCreation) AdminMessageType.STORE_CREATION.getNewInstance();
    storeCreation.clusterName = clusterName;
    storeCreation.storeName = storeName;
    storeCreation.owner = owner;
    storeCreation.keySchema = new SchemaMeta();
    storeCreation.keySchema.schemaType = SchemaType.AVRO_1_4.getValue();
    storeCreation.keySchema.definition = keySchema;
    storeCreation.valueSchema = new SchemaMeta();
    storeCreation.valueSchema.schemaType = SchemaType.AVRO_1_4.getValue();
    storeCreation.valueSchema.definition = valueSchema;

    final AdminOperation message = new AdminOperation();
    message.operationType = AdminMessageType.STORE_CREATION.getValue();
    message.payloadUnion = storeCreation;
    sendAdminMessageAndWaitForConsumed(clusterName, storeName, message);
  }

  private void sendUserSystemStoreCreationValidationAdminMessage(
      String clusterName,
      String storeName,
      VeniceSystemStoreType systemStoreType) {
    final AdminOperation message = new AdminOperation();
    switch (systemStoreType) {
      case META_STORE:
        MetaSystemStoreAutoCreationValidation metaSystemStoreAutoCreationValidation =
            (MetaSystemStoreAutoCreationValidation) AdminMessageType.META_SYSTEM_STORE_AUTO_CREATION_VALIDATION
                .getNewInstance();
        metaSystemStoreAutoCreationValidation.clusterName = clusterName;
        metaSystemStoreAutoCreationValidation.storeName = storeName;
        message.operationType = AdminMessageType.META_SYSTEM_STORE_AUTO_CREATION_VALIDATION.getValue();
        message.payloadUnion = metaSystemStoreAutoCreationValidation;
        break;
      case DAVINCI_PUSH_STATUS_STORE:
        PushStatusSystemStoreAutoCreationValidation pushStatusSystemStoreAutoCreationValidation =
            (PushStatusSystemStoreAutoCreationValidation) AdminMessageType.PUSH_STATUS_SYSTEM_STORE_AUTO_CREATION_VALIDATION
                .getNewInstance();
        pushStatusSystemStoreAutoCreationValidation.clusterName = clusterName;
        pushStatusSystemStoreAutoCreationValidation.storeName = storeName;
        message.operationType = AdminMessageType.PUSH_STATUS_SYSTEM_STORE_AUTO_CREATION_VALIDATION.getValue();
        message.payloadUnion = pushStatusSystemStoreAutoCreationValidation;
        break;
      default:
        LOGGER.warn(
            "System store type: {} is not a user store level system store, will not send store creation "
                + "validation message.",
            systemStoreType);
        return;
    }
    LOGGER.info(
        "Sending system store creation validation message for user store: {}, system store type: {}",
        storeName,
        systemStoreType);
    sendAdminMessageAndWaitForConsumed(clusterName, storeName, message);
  }

  private void setupResourceForBatchJobHeartbeatStore(String batchJobHeartbeatStoreName) {
    if (authorizerService.isPresent()) {
      authorizerService.get().setupResource(new Resource(batchJobHeartbeatStoreName));
      LOGGER.info("Set up wildcard ACL regex for store: {}", batchJobHeartbeatStoreName);
    } else {
      LOGGER.warn(
          "Skip setting up wildcard ACL regex for store: {} since the authorizer service is not provided",
          batchJobHeartbeatStoreName);
    }
  }

  /**
   * Delete a store by sending {@link AdminMessageType#DELETE_STORE DELETE_STORE} admin message to the Kafka admin topic and clearing all ACLs and release
   * resource for the target store from authorize service.
   */
  @Override
  public void deleteStore(
      String clusterName,
      String storeName,
      boolean isAbortMigrationCleanup,
      int largestUsedVersionNumber,
      boolean waitOnRTTopicDeletion) {
    if (isAbortMigrationCleanup) {
      HelixVeniceClusterResources resources = getHelixVeniceClusterResources(clusterName);
      try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreReadLock(storeName)) {
        ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
        Store store = repository.getStore(storeName);
        if (store != null && !store.isMigrating()) {
          LOGGER.warn(
              "Deletion of store: {} in cluster: {} was issued as part of abort migration resource cleanup, but the store's "
                  + "migrating flag is false. Please ensure the store's migrating flag is set to true in the destination "
                  + "cluster before issuing the deleteStore to prevent accidental deletion of shared resources.",
              storeName,
              clusterName);
          throw new VeniceException(
              "Store " + storeName + "'s migrating flag is false. Not safe to delete a store "
                  + "that is assumed to be migrating without the migrating flag setup as true.",
              ErrorType.INVALID_CONFIG);
        }
      }
    }
    acquireAdminMessageLock(clusterName, storeName);
    Store store = null;
    try {
      LOGGER.info("Deleting store: {} from cluster: {}", storeName, clusterName);
      try {
        store = getVeniceHelixAdmin().checkPreConditionForDeletion(clusterName, storeName);
      } catch (VeniceNoStoreException e) {
        // It's possible for a store to partially exist due to partial delete/creation failures.
        LOGGER.warn("Store object is missing for store: {} will proceed with the rest of store deletion", storeName);
      }
      DeleteStore deleteStore = (DeleteStore) AdminMessageType.DELETE_STORE.getNewInstance();
      deleteStore.clusterName = clusterName;
      deleteStore.storeName = storeName;
      // Tell each prod colo the largest used version number in corp to make it consistent.
      deleteStore.largestUsedVersionNumber = store == null ? Store.IGNORE_VERSION : store.getLargestUsedVersionNumber();
      AdminOperation message = new AdminOperation();
      message.operationType = AdminMessageType.DELETE_STORE.getValue();
      message.payloadUnion = deleteStore;

      sendAdminMessageAndWaitForConsumed(clusterName, storeName, message);
      pushRetryCooldownAttempts.remove(getPushRetryCooldownKey(clusterName, storeName));
    } catch (AdminMessageConsumptionTimeoutException timeoutException) {
      LOGGER.info(
          "Timed out while waiting for delete store admin message to be consumed for store: {} in cluster: {}",
          storeName,
          clusterName,
          timeoutException);
      throw timeoutException;
    } catch (Exception e) {
      LOGGER.info("Caught an exception when deleting store {} in cluster {}", storeName, clusterName, e);
      throw e;
    } finally {
      releaseAdminMessageLock(clusterName, storeName);
    }
  }

  /**
   * @see Admin#addVersionAndStartIngestion(String, String, String, int, int, Version.PushType, String, long, int, boolean, int, int)
   */
  @Override
  public void addVersionAndStartIngestion(
      String clusterName,
      String storeName,
      String pushJobId,
      int versionNumber,
      int numberOfPartitions,
      Version.PushType pushType,
      String remoteKafkaBootstrapServers,
      long rewindTimeInSecondsOverride,
      long rewindEpochTimeInSecondsOverride,
      int ignoredRmdVersionID,
      boolean versionSwapDeferred,
      int repushSourceVersion,
      int repushTtlSeconds) {
    boolean metadataStore = VeniceSystemStoreType.getSystemStoreType(storeName) == VeniceSystemStoreType.META_STORE;
    if (metadataStore) {
      acquireAdminMessageLock(clusterName, storeName);
    }
    try {
      checkMetaSystemStoreNotExplicitlyDisabled(clusterName, storeName);
      Store store = getStore(clusterName, storeName);
      if (store == null) {
        throw new VeniceNoStoreException(storeName, clusterName);
      }

      // Parent controller will always pick the replicationMetadataVersionId from configs.
      final int replicationMetadataVersionId = getRmdVersionID(storeName, clusterName);
      int largestUsedRTVersionNumber = store.getLargestUsedRTVersionNumber();
      Version version = getVeniceHelixAdmin().addVersionOnly(
          clusterName,
          storeName,
          pushJobId,
          versionNumber,
          numberOfPartitions,
          pushType,
          remoteKafkaBootstrapServers,
          rewindTimeInSecondsOverride,
          rewindEpochTimeInSecondsOverride,
          replicationMetadataVersionId,
          largestUsedRTVersionNumber);
      if (version.isActiveActiveReplicationEnabled()) {
        parentSchemaOrchestrator.updateReplicationMetadataSchemaForAllValueSchema(clusterName, storeName);
      }
      if (!metadataStore) {
        acquireAdminMessageLock(clusterName, storeName);
      }
      try {
        sendAddVersionAdminMessage(
            clusterName,
            storeName,
            pushJobId,
            version,
            numberOfPartitions,
            pushType,
            null,
            -1,
            largestUsedRTVersionNumber);
      } finally {
        if (!metadataStore) {
          releaseAdminMessageLock(clusterName, storeName);
        }
      }
    } finally {
      if (metadataStore) {
        releaseAdminMessageLock(clusterName, storeName);
      }
    }
  }

  int getRmdVersionID(final String storeName, final String clusterName) {
    final Store store = getVeniceHelixAdmin().getStore(clusterName, storeName);
    if (store == null) {
      LOGGER.warn(
          "No store found in the store repository. Will get store-level RMD version ID from cluster config. "
              + "Store name: {}, cluster: {}",
          storeName,
          clusterName);
    } else if (store.getRmdVersion() == ConfigConstants.UNSPECIFIED_REPLICATION_METADATA_VERSION) {
      LOGGER.info("No store-level RMD version ID found for store {} in cluster {}", storeName, clusterName);
    } else {
      LOGGER.info(
          "Found store-level RMD version ID {} for store {} in cluster {}",
          store.getRmdVersion(),
          storeName,
          clusterName);
      return store.getRmdVersion();
    }

    final VeniceControllerClusterConfig controllerConfig = getMultiClusterConfigs().getControllerConfig(clusterName);
    if (controllerConfig == null) {
      throw new VeniceException("No controller cluster config found for cluster " + clusterName);
    }
    final int rmdVersionID = controllerConfig.getReplicationMetadataVersion();
    LOGGER.info("Use RMD version ID {} for cluster {}", rmdVersionID, clusterName);
    return rmdVersionID;
  }

  /**
   * Since there is no offline push running in Parent Controller,
   * the old store versions won't be cleaned up by job completion action, so Parent Controller chooses
   * to clean it up when the new store version gets created.
   * It is OK to clean up the old store versions in Parent Controller without notifying Child Controller since
   * store version in Parent Controller doesn't maintain actual version status, and only for tracking
   * the store version creation history.
   *
   * @param inFlightVersionNumber a version that was just created and has not finished its push yet; it is never
   *                              deleted, otherwise a following end-of-push on it would fail with a missing version.
   *                              Pass {@link Store#NON_EXISTING_VERSION} when there is none.
   */
  void cleanupHistoricalVersions(String clusterName, String storeName, int inFlightVersionNumber) {
    HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
    try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreWriteLock(storeName)) {
      ReadWriteStoreRepository storeRepo = resources.getStoreMetadataRepository();
      Store store = storeRepo.getStore(storeName);
      if (store == null) {
        LOGGER.info("The store to clean up: {} doesn't exist", storeName);
        return;
      }
      List<Version> versions = store.getVersions();
      final int versionCount = versions.size();
      int storeVersionRetentionCount;
      if (store.isSystemStore()) {
        storeVersionRetentionCount =
            multiClusterConfigs.getControllerConfig(clusterName).getSystemStoreVersionRetentionCount();
      } else {
        storeVersionRetentionCount =
            multiClusterConfigs.getControllerConfig(clusterName).getUserStoreVersionRetentionCount();
      }
      if (versionCount <= storeVersionRetentionCount) {
        return;
      }
      Map<String, Integer> currentVersionsMap = getCurrentVersionsForMultiColos(clusterName, storeName);
      List<Version> clonedVersions = new ArrayList<>(versions);
      clonedVersions.stream()
          .sorted()
          .filter(v -> v.getNumber() != inFlightVersionNumber)
          .filter(v -> !currentVersionsMap.containsValue(v.getNumber()))
          .limit(versionCount - storeVersionRetentionCount)
          .forEach(v -> store.deleteVersion(v.getNumber()));
      storeRepo.updateStore(store);
    }
  }

  /**
   * Reap "stranded" bootstrapped versions at the start of a new push using the DELETE_OLD_VERSION admin message.
   * PUSHED can mean a colo is awaiting its swap, so a version is only deleted when we know it has been abandoned
   * (at least one fabric reports it as ROLLED_BACK or KILLED).
   *
   * A version that is uniformly PUSHED/STARTED across the fabrics with none rolled back or killed is left untouched,
   * since that can be an in-progress or healthy push pending a deferred swap. The version is never touched if it is
   * the current (serving) version in any fabric.
   */
  void deleteStrandedNonCurrentVersions(String clusterName, String storeName) {
    Store store = getVeniceHelixAdmin().getStore(clusterName, storeName);
    if (store == null) {
      return;
    }
    // Filter for PUSHED, ROLLED_BACK, and KILLED. Only further check multiple child fabrics if there are candidates.
    List<Integer> candidateVersionNums = new ArrayList<>();
    for (Version version: store.getVersions()) {
      VersionStatus parentStatus = version.getStatus();
      if (parentStatus == PUSHED || parentStatus == ROLLED_BACK || parentStatus == KILLED) {
        candidateVersionNums.add(version.getNumber());
      }
    }
    if (candidateVersionNums.isEmpty()) {
      return;
    }
    Map<String, ControllerClient> controllerClientMap = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    if (controllerClientMap.isEmpty()) {
      return;
    }
    Map<String, StoreInfo> regionStores = new HashMap<>();
    for (Map.Entry<String, ControllerClient> entry: controllerClientMap.entrySet()) {
      String region = entry.getKey();
      StoreResponse storeResponse;
      try {
        storeResponse = entry.getValue().getStore(storeName);
      } catch (Exception e) {
        // Cannot determine this fabric's state; be conservative and skip the delete entirely.
        LOGGER.warn(
            "Skipping stranded-version cleanup for store: {} version: {}; failed to read store from region: {}",
            storeName,
            candidateVersionNums,
            region,
            e);
        return;
      }
      if (storeResponse == null || storeResponse.isError() || storeResponse.getStore() == null) {
        // Cannot determine this fabric's state; be conservative and skip the delete entirely.
        LOGGER.warn(
            "Skipping stranded-version cleanup for store: {} version: {}; failed to read store from region: {} ({})",
            storeName,
            candidateVersionNums,
            region,
            storeResponse == null
                ? "null response"
                : storeResponse.isError() ? storeResponse.getError() : "store payload was null");
        return;
      }
      regionStores.put(region, storeResponse.getStore());
    }
    for (int versionNum: candidateVersionNums) {
      if (!isVersionStrandedAcrossFabrics(versionNum, regionStores)) {
        continue;
      }
      try {
        LOGGER.info(
            "Deleting stranded non-current version: {} for store: {} in cluster: {}",
            versionNum,
            storeName,
            clusterName);
        deleteOldVersionInStore(clusterName, storeName, versionNum);
      } catch (Exception e) {
        LOGGER.warn(
            "Failed to delete stranded version: {} for store: {} in cluster: {}",
            versionNum,
            storeName,
            clusterName,
            e);
      }
    }
  }

  /**
   * Returns {@code true} only when the given version has positive cross-fabric evidence of being an
   * abandoned, stranded version that is safe to delete fleet-wide. See
   * {@link #deleteStrandedNonCurrentVersions} for the guardrail rationale. Returns {@code false}
   * (conservatively skipping the delete) if any fabric's state cannot be read, if the version is
   * current or actively pushing (STARTED) in any fabric, or if there is no evidence of abandonment.
   */
  private boolean isVersionStrandedAcrossFabrics(int versionNum, Map<String, StoreInfo> regionStores) {
    boolean abandonedInSomeFabric = false;
    for (StoreInfo storeInfo: regionStores.values()) {
      Optional<Version> regionVersion = storeInfo.getVersion(versionNum);
      if (!regionVersion.isPresent()) {
        continue;
      }
      VersionStatus regionStatus = regionVersion.get().getStatus();
      // Never delete a version that is serving (current) or still actively pushing in any fabric.
      if (storeInfo.getCurrentVersion() == versionNum || regionStatus == STARTED) {
        return false;
      }
      if (regionStatus == ROLLED_BACK || regionStatus == KILLED) {
        abandonedInSomeFabric = true;
      }
    }
    // Delete only with positive evidence of abandonment: rolled back or killed in at least one fabric.
    return abandonedInSomeFabric;
  }

  /**
   * If there is no ongoing push for specified store currently, this function will return {@link Optional#empty()},
   * else will return the ongoing Kafka topic.
   *
   * <p>Note: {@code isIncrementalPush} and {@code isRepush} are accepted for interface/call-site compatibility but
   * are not used by this parent-controller implementation, which relies solely on parent version status.
   */
  public Optional<String> getTopicForCurrentPushJob(
      String clusterName,
      String storeName,
      boolean isIncrementalPush,
      boolean isRepush) {
    Store store = getStore(clusterName, storeName);
    if (store == null) {
      return Optional.empty();
    }
    int lastVersionNum = store.getLargestUsedVersionNumber();
    Version lastVersion = store.getVersion(lastVersionNum);

    if (lastVersionNum == NON_EXISTING_VERSION) {
      LOGGER.info("Store {} does not have any version", storeName);
      return Optional.empty();
    }
    if (lastVersion == null) {
      // largestUsedVersionNumber is monotonic and isn't decremented on deleteVersion, and can also be
      // advanced before the corresponding Version is added (e.g. initiateDataRecovery); in either case
      // there is no ongoing push to wait on for this (missing) version.
      LOGGER.info(
          "Store {} largest used version {} does not correspond to an existing version; no ongoing push to wait on",
          storeName,
          lastVersionNum);
      return Optional.empty();
    }

    // Terminal statuses for the latest version — no in-flight push to wait on, so the next push may
    // proceed:
    // - KILLED / ERROR: failed/aborted push, not serving.
    // - ROLLED_BACK / PARTIALLY_ONLINE: rollback (PARTIALLY_ONLINE = region-filtered); the
    // rolled-back retention window is enforced separately by checkRollbackOriginVersionCapacityForNewPush.
    // - ONLINE: push already completed; any pending deferred-swap roll-forward is orchestrated by
    // DeferredVersionSwapService and a subsequent push simply supersedes it. Keys off ZK version
    // status alone (not the parent VT, which may never exist under PARENT_VERSION_STATUS_ONLY).
    // - NOT_CREATED: no real version (also the rolling-deployment fallback for an unrecognized status
    // id, see VersionStatus#getVersionStatusFromInt); documented to be inert and non-blocking.
    // CREATED/PUSHED block the next push outright. STARTED can still represent a normal push whose
    // current-version promotion has already completed but whose parent version status has not caught up.
    switch (lastVersion.getStatus()) {
      case KILLED:
      case ERROR:
      case ROLLED_BACK:
      case PARTIALLY_ONLINE:
      case ONLINE:
      case NOT_CREATED:
        LOGGER.info(
            "Store {} version {} is in status {} (no ongoing push); allowing the next push to proceed",
            storeName,
            lastVersionNum,
            lastVersion.getStatus());
        return Optional.empty();
      default:
        // Non-terminal — fall through to the block-the-next-push branch below.
        break;
    }

    if (lastVersion.getStatus() == STARTED && !lastVersion.isVersionSwapDeferred()) {
      Map<String, Integer> currentVersions = getCurrentVersionsForMultiColos(clusterName, storeName);
      boolean allFabricsServingLastVersion = currentVersions != null && !currentVersions.isEmpty()
          && currentVersions.values()
              .stream()
              .allMatch(currentVersion -> Objects.equals(currentVersion, lastVersionNum));
      if (store.getCurrentVersion() == lastVersionNum || allFabricsServingLastVersion) {
        LOGGER.info(
            "Store {} version {} is already current while its status is still STARTED; allowing the next push to proceed",
            storeName,
            lastVersionNum);
        return Optional.empty();
      }
      LOGGER.info(
          "Store {} version {} is still STARTED and is not current in all fabrics: {}",
          storeName,
          lastVersionNum,
          currentVersions);
    }

    // The only statuses left after the terminal cases above are non-terminal: CREATED (version exists
    // but its push has not begun), STARTED (push in flight), and PUSHED (a deferred-swap version whose
    // push completed in its target region but whose swap is still pending). In all of these the version
    // is not yet done from the user's perspective, so the next push must wait. STARTED is treated the
    // same as CREATED/PUSHED for deferred-swap versions, or when the version is not current yet, rather
    // than polling the child job status: a job-status poll only observes ingestion completion, which for
    // a deferred-swap version does not imply the version swap has finished, so unblocking on a terminal
    // poll would let a concurrent push slip in during the STARTED -> PUSHED transition.
    LOGGER.info(
        "The push for version {} (pushJobId {}) of store {} is not completed (status {}); the next push must wait.",
        lastVersionNum,
        lastVersion.getPushJobId(),
        storeName,
        lastVersion.getStatus());
    return Optional.of(Version.composeKafkaTopic(storeName, lastVersionNum));
  }

  /**
   * Test if the given certificate has the write-access permission for the given batch-job heartbeat store.
   * @param requesterCert X.509 certificate object.
   * @param batchJobHeartbeatStoreName name of the batch-job heartbeat store.
   * @return <code>true</code> if input certificate has write-access permission for the given store;
   *         <code>false</code> otherwise.
   * @throws AclException
   */
  @Override
  public boolean hasWritePermissionToBatchJobHeartbeatStore(
      X509Certificate requesterCert,
      String batchJobHeartbeatStoreName) throws AclException {
    if (!accessController.isPresent()) {
      throw new VeniceException(
          String.format(
              "Cannot check write permission on store %s since the access controller " + "does not present for cert %s",
              batchJobHeartbeatStoreName,
              requesterCert));
    }
    final String accessMethodName = Method.Write.name();
    // Currently write access on a Venice store needs to be checked using this hasAccessToTopic method
    final boolean hasAccess =
        accessController.get().hasAccessToTopic(requesterCert, batchJobHeartbeatStoreName, accessMethodName);
    StringBuilder sb = new StringBuilder();
    sb.append("Requester");
    sb.append(hasAccess ? " has " : " does not have ");
    sb.append(accessMethodName + " access on " + batchJobHeartbeatStoreName);
    sb.append(" with identity: ");
    sb.append(identityParser.parseIdentityFromCert(requesterCert));
    LOGGER.info(sb.toString());
    return hasAccess;
  }

  /**
   * @see Admin#isActiveActiveReplicationEnabledInAllRegion(String, String, boolean)
   */
  @Override
  public boolean isActiveActiveReplicationEnabledInAllRegion(
      String clusterName,
      String storeName,
      boolean checkCurrentVersion) {
    Map<String, ControllerClient> controllerClients = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    Store store = getVeniceHelixAdmin().getStore(clusterName, storeName);

    if (!store.isActiveActiveReplicationEnabled()) {
      LOGGER.info(
          "isActiveActiveReplicationEnabledInAllRegion: {} store is not enabled for Active/Active in parent region",
          storeName);
      return false;
    }

    for (Map.Entry<String, ControllerClient> entry: controllerClients.entrySet()) {
      String region = entry.getKey();
      ControllerClient controllerClient = entry.getValue();
      StoreResponse response = controllerClient.retryableRequest(5, c -> c.getStore(storeName));
      if (response.isError()) {
        LOGGER.warn(
            "isActiveActiveReplicationEnabledInAllRegion: Could not query store from region: {} for cluster: {}. "
                + "{}. Default child AA config to true, since AA is already enabled in parent.",
            region,
            clusterName,
            response.getError());
      } else {
        if (!response.getStore().isActiveActiveReplicationEnabled()) {
          if (store.isActiveActiveReplicationEnabled()) {
            throw new VeniceException(
                String.format(
                    "Store %s doesn't have Active/Active enabled in region %s, but A/A is "
                        + "enabled in parent which indicates A/A is fully ramped",
                    storeName,
                    region));
          }
          LOGGER.info(
              "isActiveActiveReplicationEnabledInAllRegion: store: {} is not enabled for Active/Active in region: {}",
              storeName,
              region);
          return false;
        }

        /**
         * check version level config as well. In case there is no version it should be fine to return true.
         */
        if (checkCurrentVersion) {
          int currentVersion = response.getStore().getCurrentVersion();
          for (Version version: response.getStore().getVersions()) {
            if (currentVersion == version.getNumber()) {
              if (!version.isActiveActiveReplicationEnabled()) {
                LOGGER.info(
                    "isActiveActiveReplicationEnabledInAllRegion: store: {} current version: {} is not enabled "
                        + "for Active/Active in region: {}",
                    storeName,
                    version.getNumber(),
                    region);
                return false;
              }
            }
          }
        }
      }
    }
    return true;
  }

  /**
   * @see Admin#incrementVersionIdempotent(String, String, String, int, int)
   */
  @Override
  public Version incrementVersionIdempotent(
      String clusterName,
      String storeName,
      String pushJobId,
      int numberOfPartitions,
      int replicationFactor,
      Version.PushType pushType,
      boolean sendStartOfPush,
      boolean sorted,
      String compressionDictionary,
      Optional<String> sourceGridFabric,
      Optional<X509Certificate> requesterCert,
      long rewindTimeInSecondsOverride,
      long rewindEpochTimeInSecondsOverride,
      Optional<String> emergencySourceRegion,
      boolean versionSwapDeferred,
      String targetedRegions,
      int repushSourceVersion,
      int repushTtlSeconds) {
    checkMetaSystemStoreNotExplicitlyDisabled(clusterName, storeName);
    Store store = getStore(clusterName, storeName);

    if (store != null) {
      // Reject version-creating pushes (BATCH / INCREMENTAL / STREAM_REPROCESSING) while ingestion
      // is paused. Nearline STREAM writers do not flow through this method, so they can continue
      // producing to RT — the paused servers will pick up the accumulated data on resume.
      IngestionPauseMode pauseMode = store.getIngestionPauseMode();
      if (pauseMode != null && pauseMode != IngestionPauseMode.NOT_PAUSED) {
        List<String> pausedRegions = store.getIngestionPausedRegions();
        String regionInfo =
            (pausedRegions == null || pausedRegions.isEmpty()) ? "all regions" : "regions: " + pausedRegions;
        throw new VeniceHttpException(
            HttpStatus.SC_CONFLICT,
            "Cannot create new version for store " + storeName + " because ingestion is paused (mode=" + pauseMode
                + ", " + regionInfo + "). Resume with: --update-store --store " + storeName
                + " --ingestion-pause-mode NOT_PAUSED",
            ErrorType.BAD_REQUEST);
      }

      // Block on the parent if a child still has a ROLLED_BACK version within retention, or backup
      // versions pending deletion within the min cleanup delay — verified from LIVE child status,
      // not stale parent metadata. See the method javadoc for rationale.
      if (VeniceSystemStoreType.getSystemStoreType(storeName) == null) {
        checkNewPushCapacityFromChildren(clusterName, storeName);
      }
    }

    Optional<String> currentPushTopic =
        getTopicForCurrentPushJob(clusterName, storeName, pushType.isIncremental(), Version.isPushIdRePush(pushJobId));

    if (currentPushTopic.isPresent()) {
      int currentPushVersion = Version.parseVersionFromKafkaTopicName(currentPushTopic.get());
      Version version = store.getVersion(currentPushVersion);
      if (version == null) {
        throw new VeniceException(
            "A corresponding version should exist with the ongoing push with topic " + currentPushTopic);
      }
      String existingPushJobId = version.getPushJobId();
      if (existingPushJobId.equals(pushJobId)) {
        return version;
      }

      // If version swap is enabled, do not check for lingering push as user may swap at much later time.
      if (!version.isVersionSwapDeferred() && getLingeringStoreVersionChecker()
          .isStoreVersionLingering(store, version, timer, this, requesterCert, identityParser)) {
        if (pushType.isIncremental()) {
          /**
           * Incremental push shouldn't kill the previous full push, there could be a transient issue that parents couldn't
           * get the right job states from child colos; once child colos recover, next incremental push should succeed.
           *
           * If the previous full push is indeed lingering, users should issue to full push to clean up the lingering job
           * instead of running incremental push.
           */
          throw new VeniceException(
              "Version " + version.getNumber() + " is not healthy in Venice backend; please "
                  + "consider running a full batch push for your store: " + storeName
                  + " before running incremental push, " + "or reach out to Venice team.");
        } else {
          // Kill the lingering version and allow the new push to start.
          LOGGER.info(
              "Found lingering topic: {} with push id: {}. Killing the lingering version that was created at: {}",
              currentPushTopic.get(),
              existingPushJobId,
              version.getCreatedTime());
          killOfflinePush(clusterName, currentPushTopic.get(), true);
        }
      } else if (Version.canIncomingPushKillExistingPush(existingPushJobId, pushJobId, pushType)) {
        // Kill the existing system push (repush or compliance push) if incoming push is a user-initiated push.
        // This allows user-initiated pushes to preempt system pushes.
        LOGGER.info(
            "Found running system push job (repush/compliance) with push id: {} and incoming push is a "
                + "user-initiated batch job or stream reprocessing job with push id: {}. Killing the system push for store: {}",
            existingPushJobId,
            pushJobId,
            storeName);
        killOfflinePush(clusterName, currentPushTopic.get(), true);
      } else if (pushType.isIncremental()) {
        // No op. Allow concurrent inc push to RT to continue when there is an ongoing batch push
        LOGGER.info(
            "Found a running batch push job: {} and incoming push: {} is an incremental push. "
                + "Letting the push continue for the store: {}",
            existingPushJobId,
            pushJobId,
            storeName);
      } else {
        String msg;
        boolean versionSwapFinalized = false;
        if (version.isVersionSwapDeferred() && version.getStatus() == PUSHED) {
          String targetSwapRegion = version.getTargetSwapRegion();
          Map<String, Integer> currentVersions;
          acquireAdminMessageLock(clusterName, storeName);
          try {
            long deadlineNs =
                deferredSwapRecoveryTimeNs() + TimeUnit.MILLISECONDS.toNanos(DEFERRED_SWAP_RECOVERY_TIMEOUT_MS);
            versionSwapFinalized = StringUtils.isEmpty(targetSwapRegion)
                && tryFinalizeDeferredVersionSwap(clusterName, storeName, currentPushVersion, deadlineNs);
            currentVersions = versionSwapFinalized
                ? Collections.emptyMap()
                : getCurrentVersionsForDeferredSwapRecovery(clusterName, storeName, deadlineNs);
          } finally {
            releaseAdminMessageLock(clusterName, storeName);
          }
          msg = ". Version " + version.getNumber() + " of store " + storeName
              + " has completed its push and is waiting on deferred version swap (colo-by-colo roll-forward);"
              + " current version per region: " + currentVersions
              + (StringUtils.isNotEmpty(targetSwapRegion) ? ", target swap region(s): " + targetSwapRegion : "")
              + ". Roll it forward to make it current in all regions (or roll it back) before starting a new push.";
        } else {
          msg = ". An ongoing push for version " + version.getNumber() + " (status " + version.getStatus()
              + ", pushJobId " + existingPushJobId + ", topic " + currentPushTopic.get()
              + ") is still in progress and must complete or be terminated before another push can be started.";
        }
        if (!versionSwapFinalized) {
          VeniceException e = new ConcurrentBatchPushException(
              "Unable to start the push with pushJobId " + pushJobId + " for store " + storeName + msg);
          e.setStackTrace(EMPTY_STACK_TRACE);
          throw e;
        }
      }
    }

    store = getStore(clusterName, storeName);
    if (store != null) {
      for (Version existingVersion: store.getVersions()) {
        if (existingVersion.getPushJobId().equals(pushJobId)) {
          LOGGER.info(
              "Version request for pushId {} and store {}. pushId already exists, so returning existing version {}",
              pushJobId,
              storeName,
              existingVersion.getNumber());
          return existingVersion;
        }
      }
    }

    // Block all incremental pushes when any DC is degraded, regardless of AA status.
    // Gate behind isDegradedModeEnabled to avoid the read when the feature is off.
    if (isDegradedModeEnabled(clusterName) && pushType.isIncremental()) {
      Map<String, DegradedDcInfo> degradedDcs = getDegradedDatacenters(clusterName);
      if (!degradedDcs.isEmpty()) {
        if (degradedModeStats != null) {
          degradedModeStats.recordPushBlockedIncremental(clusterName, storeName);
        }
        throw new VeniceException(
            "Incremental push blocked: DC(s) " + degradedDcs.keySet()
                + " are degraded. Incremental pushes are not supported during degraded mode for store " + storeName
                + ".");
      }
    }

    // Auto-convert to targeted region push if degraded mode is enabled and DCs are degraded.
    // Applies to batch and stream reprocessing (repush) pushes on non-hybrid user stores.
    // System stores are excluded — they don't support targeted region push with deferred swap.
    //
    // Two cases handled here:
    // 1) Caller did NOT supply targetedRegions — base target = all known DCs; we drop degraded
    // DCs from it.
    // 2) Caller DID supply targetedRegions (e.g. VPJ already uses target-region push with
    // deferred swap) — base target = the supplied list; we drop degraded DCs from that.
    // Without this branch, degraded mode would be a no-op for all current VPJ pushes.
    String effectiveTargetedRegions = targetedRegions;
    boolean effectiveVersionSwapDeferred = versionSwapDeferred;
    // Tracks whether degraded-mode auto-conversion actually changed the target set. Used by the
    // recovery service as the discriminator that this version was created during degraded mode
    // (versus other sources of PARTIALLY_ONLINE: DVSS partial rollforward, rollbacks).
    boolean autoConvertedForDegraded = false;
    if (isDegradedModeEnabled(clusterName)) {
      Map<String, DegradedDcInfo> degradedDcs = getDegradedDatacenters(clusterName);
      if (!degradedDcs.isEmpty() && !pushType.isIncremental() && !store.isHybrid()
          && VeniceSystemStoreType.getSystemStoreType(storeName) == null) {
        Map<String, String> allRegions = getVeniceHelixAdmin().getChildDataCenterControllerUrlMap(clusterName);
        Set<String> baseTargetSet = StringUtils.isEmpty(targetedRegions)
            ? new TreeSet<>(allRegions.keySet())
            : new TreeSet<>(parseRegionsFilterList(targetedRegions));
        Set<String> healthyTarget = new TreeSet<>(baseTargetSet);
        healthyTarget.removeAll(degradedDcs.keySet());
        if (healthyTarget.isEmpty()) {
          throw new VeniceException(
              "Cannot push to store " + storeName + ": requested target DCs are all degraded. Requested: "
                  + baseTargetSet + ", degraded: " + degradedDcs.keySet());
        }
        // Only mark the push as auto-converted when degraded mode actually changed the target
        // set. If the caller already excluded every degraded DC, this is a no-op.
        if (!healthyTarget.equals(baseTargetSet)) {
          effectiveTargetedRegions = String.join(",", healthyTarget);
          effectiveVersionSwapDeferred = true;
          autoConvertedForDegraded = true;
          if (degradedModeStats != null) {
            degradedModeStats.recordPushAutoConverted(clusterName, storeName);
          }
          LOGGER.info(
              "Auto-converting push for store {}: dropping degraded DCs {} from target set. Base target: {}, "
                  + "effective target: {}",
              storeName,
              degradedDcs.keySet(),
              baseTargetSet,
              effectiveTargetedRegions);
        }
      }
    }

    Version newVersion;
    if (pushType.isIncremental()) {
      newVersion = getVeniceHelixAdmin().getIncrementalPushVersion(clusterName, storeName, pushJobId);
    } else {
      if (VeniceSystemStoreType.getSystemStoreType(storeName) != null
          && (effectiveVersionSwapDeferred && StringUtils.isNotEmpty(effectiveTargetedRegions))) {
        LOGGER.warn(
            "Target region push with deferred swap is not supported for system store {}. Ignoring versionSwapDeferred and targetedRegions configs.",
            storeName);
        effectiveVersionSwapDeferred = false;
        effectiveTargetedRegions = null;
      }

      validateTargetedRegions(effectiveTargetedRegions, clusterName);

      checkAndRecordPushAttempt(clusterName, storeName, pushJobId, pushType);
      newVersion = addVersionAndTopicOnly(
          clusterName,
          storeName,
          pushJobId,
          VERSION_ID_UNSET,
          numberOfPartitions,
          replicationFactor,
          pushType,
          sendStartOfPush,
          sorted,
          compressionDictionary,
          sourceGridFabric,
          rewindTimeInSecondsOverride,
          rewindEpochTimeInSecondsOverride,
          emergencySourceRegion,
          effectiveVersionSwapDeferred,
          effectiveTargetedRegions,
          repushSourceVersion,
          store.getLargestUsedRTVersionNumber(),
          repushTtlSeconds,
          autoConvertedForDegraded);
    }
    if (VeniceSystemStoreType.getSystemStoreType(storeName) == null) {
      if (pushType.isBatch()) {
        getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName)
            .getVeniceAdminStats()
            .recordSuccessfullyStartedUserBatchPushParentAdminCount();
      } else if (pushType.isIncremental()) {
        getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName)
            .getVeniceAdminStats()
            .recordSuccessfullyStartedUserIncrementalPushParentAdminCount();
      }
    }

    return newVersion;
  }

  @VisibleForTesting
  long deferredSwapRecoveryTimeNs() {
    return System.nanoTime();
  }

  private int remainingDeferredSwapRecoveryTimeMs(long deadlineNs) {
    return (int) Math.max(
        0,
        Math.min(
            CONTROLLER_STORE_POLL_TIMEOUT,
            TimeUnit.NANOSECONDS.toMillis(deadlineNs - deferredSwapRecoveryTimeNs())));
  }

  @VisibleForTesting
  Map<String, Integer> getCurrentVersionsForDeferredSwapRecovery(
      String clusterName,
      String storeName,
      long deadlineNs) {
    Map<String, Integer> currentVersions = new HashMap<>();
    for (Map.Entry<String, ControllerClient> entry: getVeniceHelixAdmin().getControllerClientMap(clusterName)
        .entrySet()) {
      int timeoutMs = remainingDeferredSwapRecoveryTimeMs(deadlineNs);
      if (timeoutMs <= 0) {
        LOGGER
            .warn("Deferred version swap recovery deadline exhausted while reading current versions for {}", storeName);
        break;
      }
      try {
        StoreResponse response = entry.getValue().getStoreWithTimeout(storeName, timeoutMs);
        if (response != null && !response.isError() && response.getStore() != null) {
          currentVersions.put(entry.getKey(), response.getStore().getCurrentVersion());
        } else {
          LOGGER.warn(
              "Missing or failed current-version response in region {} for store {}: {}",
              entry.getKey(),
              storeName,
              response == null ? "missing response" : response.getError());
        }
      } catch (Exception e) {
        LOGGER.warn("Could not read current version in region {} for store {}", entry.getKey(), storeName, e);
      }
    }
    return currentVersions;
  }

  private boolean haveChildRegionsConsumedAdminMessages(String clusterName, String storeName, long deadlineNs) {
    // The store admin lock excludes new commands for this store, but a published rollback may still be pending in the
    // parent or a child. The durable generated ID covers both queues, including across leadership changes. Since IDs
    // are allocated cluster-wide, compare cluster checkpoints before reading current versions, not store checkpoints.
    // Recovery fails closed for allocated-but-unpublished IDs as well.
    Long executionId;
    try {
      executionId = getVeniceHelixAdmin().getExecutionIdAccessor().getLastGeneratedExecutionId(clusterName);
    } catch (Exception e) {
      LOGGER.warn("Could not read generated admin execution ID for store {} in cluster {}", storeName, clusterName, e);
      return false;
    }
    if (executionId == null || executionId < 0) {
      LOGGER.warn("Missing generated admin execution ID for store {} in cluster {}", storeName, clusterName);
      return false;
    }
    for (Map.Entry<String, ControllerClient> entry: getVeniceHelixAdmin().getControllerClientMap(clusterName)
        .entrySet()) {
      try {
        int timeoutMs = remainingDeferredSwapRecoveryTimeMs(deadlineNs);
        if (timeoutMs <= 0) {
          return false;
        }
        AdminTopicMetadataResponse response =
            entry.getValue().getAdminTopicMetadataWithTimeout(Optional.empty(), timeoutMs);
        if (response == null || response.isError() || response.getExecutionId() < 0) {
          String checkpointError;
          if (response == null) {
            checkpointError = "missing response";
          } else if (response.isError()) {
            checkpointError = response.getError();
          } else {
            checkpointError = "missing execution ID";
          }
          LOGGER.warn(
              "Could not read child admin checkpoint for store {} in cluster {} region {}: {}",
              storeName,
              clusterName,
              entry.getKey(),
              checkpointError);
          return false;
        }
        if (response.getExecutionId() < executionId) {
          LOGGER.info(
              "Deferring version swap recovery for store {} in cluster {}: region {} admin checkpoint {} is behind required ID {}",
              storeName,
              clusterName,
              entry.getKey(),
              response.getExecutionId(),
              executionId);
          return false;
        }
      } catch (Exception e) {
        LOGGER.warn(
            "Could not verify child admin consumption for store {} in cluster {} region {}",
            storeName,
            clusterName,
            entry.getKey(),
            e);
        return false;
      }
    }
    return true;
  }

  private boolean tryFinalizeDeferredVersionSwap(
      String clusterName,
      String storeName,
      int versionNumber,
      long deadlineNs) {
    if (!haveChildRegionsConsumedAdminMessages(clusterName, storeName, deadlineNs)) {
      return false;
    }
    Map<String, Integer> currentVersions =
        getCurrentVersionsForDeferredSwapRecovery(clusterName, storeName, deadlineNs);
    if (remainingDeferredSwapRecoveryTimeMs(deadlineNs) <= 0 || currentVersions.isEmpty()
        || !currentVersions.keySet().equals(getVeniceHelixAdmin().getControllerClientMap(clusterName).keySet())
        || !currentVersions.values()
            .stream()
            .allMatch(currentVersion -> Integer.valueOf(versionNumber).equals(currentVersion))) {
      return false;
    }

    HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
    try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreWriteLock(storeName)) {
      ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
      Store parentStore = repository.getStore(storeName);
      Version parentVersion = parentStore.getVersion(versionNumber);
      if (parentVersion == null || !parentVersion.isVersionSwapDeferred()
          || StringUtils.isNotEmpty(parentVersion.getTargetSwapRegion()) || parentVersion.getStatus() != PUSHED
          || parentStore.getCurrentVersion() > versionNumber) {
        return false;
      }
      parentStore.updateVersionStatus(versionNumber, ONLINE);
      parentStore.setCurrentVersion(versionNumber);
      repository.updateStore(parentStore);
      LOGGER.info(
          "Finalized deferred version swap for store {} version {} after all regions reported it as current",
          storeName,
          versionNumber);
      return true;
    }
  }

  @VisibleForTesting
  void checkAndRecordPushAttempt(String clusterName, String storeName, String pushJobId, Version.PushType pushType) {
    long cooldownMs = getMultiClusterConfigs().getControllerConfig(clusterName).getPushRetryCooldownMs();
    if (cooldownMs <= 0 || !pushType.isBatchOrStreamReprocessing() || VeniceSystemStoreUtils.isSystemStore(storeName)) {
      return;
    }

    long attemptTimestampMs = getTimer().getMilliseconds();
    AtomicReference<VersionCreationAttempt> rejectedByAttempt = new AtomicReference<>();
    pushRetryCooldownAttempts.compute(getPushRetryCooldownKey(clusterName, storeName), (key, previousAttempt) -> {
      if (previousAttempt == null) {
        return new VersionCreationAttempt(pushJobId, attemptTimestampMs);
      }
      if (previousAttempt.pushJobId.equals(pushJobId)) {
        return previousAttempt;
      }

      long elapsedMs = Math.max(0, attemptTimestampMs - previousAttempt.attemptTimestampMs);
      if (elapsedMs >= cooldownMs) {
        return new VersionCreationAttempt(pushJobId, attemptTimestampMs);
      }

      rejectedByAttempt.set(previousAttempt);
      return previousAttempt;
    });

    VersionCreationAttempt previousAttempt = rejectedByAttempt.get();
    if (previousAttempt == null) {
      return;
    }

    long elapsedMs = Math.max(0, attemptTimestampMs - previousAttempt.attemptTimestampMs);
    long remainingCooldownMs = cooldownMs - elapsedMs;
    getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName)
        .getVeniceAdminStats()
        .recordPushRetryCooldownRejection(pushType);
    VeniceHttpException exception = new VeniceHttpException(
        HttpStatus.SC_TOO_MANY_REQUESTS,
        "Cannot start " + pushType + " version-creation attempt with pushJobId " + pushJobId + " for store " + storeName
            + " in cluster " + clusterName + ": pushJobId " + previousAttempt.pushJobId + " was admitted within the "
            + cooldownMs + " ms cooldown. Retry in " + remainingCooldownMs + " ms.",
        ErrorType.BAD_REQUEST);
    exception.setStackTrace(EMPTY_STACK_TRACE);
    throw exception;
  }

  /**
   * Allow the next distinct push to be admitted immediately once this push job has been observed to complete
   * successfully, instead of waiting out the remainder of the cooldown window. This keeps the cooldown scoped to
   * blocking retries of a failing/stuck push rather than throttling legitimate back-to-back successful pushes.
   * Only clears the entry if it still corresponds to this push job ID, so a newer, already-admitted push attempt
   * isn't inadvertently un-throttled.
   */
  private void clearPushRetryCooldownAttemptIfSucceeded(
      String clusterName,
      String storeName,
      Version version,
      ExecutionStatus currentReturnStatus) {
    if (version == null || !currentReturnStatus.equals(ExecutionStatus.COMPLETED)) {
      return;
    }
    String completedPushJobId = version.getPushJobId();
    if (completedPushJobId == null) {
      return;
    }
    pushRetryCooldownAttempts.computeIfPresent(
        getPushRetryCooldownKey(clusterName, storeName),
        (key, recordedAttempt) -> completedPushJobId.equals(recordedAttempt.pushJobId) ? null : recordedAttempt);
  }

  private static String getPushRetryCooldownKey(String clusterName, String storeName) {
    return clusterName + "/" + storeName;
  }

  private static class VersionCreationAttempt {
    private final String pushJobId;
    private final long attemptTimestampMs;

    private VersionCreationAttempt(String pushJobId, long attemptTimestampMs) {
      this.pushJobId = pushJobId;
      this.attemptTimestampMs = attemptTimestampMs;
    }
  }

  /**
   * Validate the given targeted regions are all valid. A valid region should have a controller client present in the cluster.
   * @param targetedRegions
   * @param clusterName
   */
  private void validateTargetedRegions(String targetedRegions, String clusterName) throws VeniceException {
    if (StringUtils.isEmpty(targetedRegions)) {
      return;
    }
    Set<String> targetedRegionSet = parseRegionsFilterList(targetedRegions);
    Map<String, ControllerClient> clientMap = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    for (String region: targetedRegionSet) {
      if (!clientMap.containsKey(region)) {
        throw new VeniceException(
            "One of the targeted region " + region + " is not a valid region in cluster " + clusterName);
      }
    }
  }

  Version addVersionAndTopicOnly(
      String clusterName,
      String storeName,
      String pushJobId,
      int versionNumber,
      int numberOfPartitions,
      int replicationFactor,
      Version.PushType pushType,
      boolean sendStartOfPush,
      boolean sorted,
      String compressionDictionary,
      Optional<String> sourceGridFabric,
      long rewindTimeInSecondsOverride,
      long rewindEpochTimeInSecondsOverride,
      Optional<String> emergencySourceRegion,
      boolean versionSwapDeferred,
      String targetedRegions,
      int repushSourceVersion,
      int largestUsedRTVersionNumber,
      int repushTtlSeconds,
      boolean isDegradedPush) {
    // Cover allocation, publishing the admin operation, and its parent consumption with the same normalized
    // admin-message lock as regular-store disable/recovery. Never hold the metadata write lock while waiting.
    boolean metadataStore = VeniceSystemStoreType.getSystemStoreType(storeName) == VeniceSystemStoreType.META_STORE;
    if (metadataStore) {
      acquireAdminMessageLock(clusterName, storeName);
    }
    try {
      checkMetaSystemStoreNotExplicitlyDisabled(clusterName, storeName);
      Store store = getStore(clusterName, storeName);
      if (store == null) {
        throw new VeniceNoStoreException(storeName, clusterName);
      }
      if (metadataStore) {
        Map<String, ControllerClient> candidates =
            new HashMap<>(getVeniceHelixAdmin().getControllerClientMap(clusterName));
        Set<String> targets = parseRegionsFilterList(targetedRegions);
        if (!targets.isEmpty()) {
          candidates.keySet().retainAll(targets);
        }
        if (candidates.isEmpty()) {
          throw new VeniceException("No configured child matches metadata materialization targets: " + targets);
        }
        Optional<String> effectiveEmergencySource =
            emergencySourceRegion.isPresent() ? emergencySourceRegion : getEmergencySourceRegion(clusterName);
        Optional<String> requiredSource =
            (effectiveEmergencySource.isPresent() ? effectiveEmergencySource : sourceGridFabric)
                .filter(candidates::containsKey);
        Map<String, ControllerClient> enabledRegions =
            getEnabledMetadataSourcesAfterAdminOperations(clusterName, storeName, candidates, requiredSource);
        checkMetaSystemStoreNotExplicitlyDisabled(clusterName, storeName);
        if (enabledRegions.isEmpty()) {
          throw new MetaSystemStoreDisabledException(storeName);
        }
        if (effectiveEmergencySource.isPresent() && !enabledRegions.containsKey(effectiveEmergencySource.get())) {
          throw new VeniceHttpException(
              HttpStatus.SC_BAD_REQUEST,
              "Emergency source " + effectiveEmergencySource.get()
                  + " is not a known enabled targeted metadata region: " + enabledRegions.keySet(),
              ErrorType.BAD_REQUEST);
        }
        emergencySourceRegion = effectiveEmergencySource;
        sourceGridFabric = Optional.of(
            getVeniceHelixAdmin().getNativeReplicationSourceFabric(
                clusterName,
                store,
                sourceGridFabric,
                emergencySourceRegion,
                String.join(",", enabledRegions.keySet())));
      }

      final int replicationMetadataVersionId = getRmdVersionID(storeName, clusterName);
      Pair<Boolean, Version> result = getVeniceHelixAdmin().addVersionAndTopicOnly(
          clusterName,
          storeName,
          pushJobId,
          versionNumber,
          numberOfPartitions,
          replicationFactor,
          sendStartOfPush,
          sorted,
          pushType,
          compressionDictionary,
          null,
          sourceGridFabric,
          rewindTimeInSecondsOverride,
          rewindEpochTimeInSecondsOverride,
          replicationMetadataVersionId,
          emergencySourceRegion,
          versionSwapDeferred,
          targetedRegions,
          repushSourceVersion,
          largestUsedRTVersionNumber,
          repushTtlSeconds,
          isDegradedPush);
      Version newVersion = result.getSecond();
      if (result.getFirst()) {
        if (newVersion.isActiveActiveReplicationEnabled()) {
          parentSchemaOrchestrator.updateReplicationMetadataSchemaForAllValueSchema(clusterName, storeName);
        }
        // Send admin message if the version is newly created.
        acquireAdminMessageLock(clusterName, storeName);
        try {
          sendAddVersionAdminMessage(
              clusterName,
              storeName,
              pushJobId,
              newVersion,
              numberOfPartitions,
              pushType,
              targetedRegions,
              repushSourceVersion,
              largestUsedRTVersionNumber);
        } finally {
          releaseAdminMessageLock(clusterName, storeName);
        }
        getSystemStoreLifeCycleHelper().maybeCreateSystemStoreWildcardAcl(storeName);
      }
      deleteStrandedNonCurrentVersions(clusterName, storeName);
      cleanupHistoricalVersions(clusterName, storeName, newVersion.getNumber());
      return newVersion;
    } finally {
      if (metadataStore) {
        releaseAdminMessageLock(clusterName, storeName);
      }
    }
  }

  void checkMetaSystemStoreNotExplicitlyDisabled(String clusterName, String storeName) {
    if (VeniceSystemStoreType.getSystemStoreType(storeName) == VeniceSystemStoreType.META_STORE) {
      try (AutoCloseableLock ignored = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName)
          .getClusterLockManager()
          .createStoreReadLock(storeName)) {
        getVeniceHelixAdmin().checkMetaSystemStoreNotExplicitlyDisabled(clusterName, storeName);
      }
    }
  }

  private Map<String, ControllerClient> getEnabledMetadataSourcesAfterAdminOperations(
      String clusterName,
      String metaName,
      Map<String, ControllerClient> candidates,
      Optional<String> requiredSource) {
    String regularName = VeniceSystemStoreType.META_STORE.extractRegularStoreName(metaName);
    Long generatedPrefix = getVeniceHelixAdmin().getExecutionIdAccessor().getLastGeneratedExecutionId(clusterName);
    if (generatedPrefix == null) {
      throw new VeniceException("Cannot establish the issued admin prefix for metadata materialization");
    }
    Duration pollInterval = Duration.ofMillis(100);
    Duration maxPollInterval = Duration.ofMillis(200);
    // Leave time for other regular-store operations to acquire the issue lock after allocation and EOP probes.
    int probeBudgetMs = Math.min(CONTROLLER_STORE_POLL_TIMEOUT, Math.max(1, waitingTimeForConsumptionMs / 4));
    int attempts = Math.max(1, probeBudgetMs / 100);
    Duration probeBudget = Duration.ofMillis(probeBudgetMs);
    long deadlineNs = System.nanoTime() + probeBudget.toNanos();
    AdminMetadata parentCheckpoint = RetryUtils.executeWithMaxAttemptAndExponentialBackoffNoLog(
        () -> getVeniceHelixAdmin().getProcessedStoreAdminCheckpoint(clusterName, regularName, generatedPrefix),
        attempts,
        pollInterval,
        maxPollInterval,
        probeBudget,
        Collections.singletonList(VeniceRetriableException.class));
    Supplier<Map<String, ControllerClient>> probe = () -> {
      Map<String, ControllerClient> enabled = new HashMap<>();
      VeniceRetriableException unverified = null;
      int remainingCandidates = candidates.size();
      for (Map.Entry<String, ControllerClient> candidate: candidates.entrySet()) {
        long now = System.nanoTime();
        long childDeadline = now + (deadlineNs - now) / remainingCandidates--;
        try {
          StoreInfo state = readMetadataSourceIntent(regularName, candidate, childDeadline);
          if (state.isStoreMetaSystemStoreExplicitlyDisabled()) {
            continue;
          }
          if (parentCheckpoint != null) {
            AdminTopicMetadataResponse child = candidate.getValue()
                .getAdminTopicMetadataWithTimeout(
                    Optional.of(regularName),
                    remainingMetadataProbeTimeMs(childDeadline));
            if (child == null || child.isError() || child.getExecutionId() < parentCheckpoint.getExecutionId()) {
              throw new VeniceRetriableException(
                  "Prior metadata control is pending or unavailable in " + candidate.getKey() + " for " + regularName);
            }
            // Admission must use the intent observed after the child reaches the issued prefix.
            state = readMetadataSourceIntent(regularName, candidate, childDeadline);
          }
          if (!state.isStoreMetaSystemStoreExplicitlyDisabled()) {
            enabled.put(candidate.getKey(), candidate.getValue());
          }
        } catch (VeniceRetriableException e) {
          if (requiredSource.filter(candidate.getKey()::equals).isPresent()) {
            throw e;
          }
          unverified = e;
          LOGGER.debug("Not selecting an unverified metadata source in {} for {}", candidate.getKey(), regularName, e);
        }
      }
      if (enabled.isEmpty() && unverified != null) {
        throw unverified;
      }
      return enabled;
    };
    return parentCheckpoint == null
        ? probe.get()
        : RetryUtils.executeWithMaxAttemptAndExponentialBackoffNoLog(
            probe::get,
            attempts,
            pollInterval,
            maxPollInterval,
            Duration.ofMillis(remainingMetadataProbeTimeMs(deadlineNs)),
            Collections.singletonList(VeniceRetriableException.class));
  }

  private StoreInfo readMetadataSourceIntent(
      String regularName,
      Map.Entry<String, ControllerClient> candidate,
      long deadlineNs) {
    StoreResponse response =
        candidate.getValue().getStoreWithTimeout(regularName, remainingMetadataProbeTimeMs(deadlineNs));
    if (response == null || response.isError() || response.getStore() == null) {
      throw new VeniceRetriableException(
          "Cannot read authoritative metadata intent in " + candidate.getKey() + " for " + regularName);
    }
    return response.getStore();
  }

  private static int remainingMetadataProbeTimeMs(long deadlineNs) {
    long remainingNs = deadlineNs - System.nanoTime();
    if (remainingNs <= 0) {
      throw new VeniceRetriableException("Timed out verifying metadata source authority");
    }
    return (int) Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNs));
  }

  void sendAddVersionAdminMessage(
      String clusterName,
      String storeName,
      String pushJobId,
      Version version,
      int numberOfPartitions,
      Version.PushType pushType,
      String targetedRegions,
      int repushSourceVersion,
      int largestUsedRTVersion) {
    AdminOperation message = new AdminOperation();
    message.operationType = AdminMessageType.ADD_VERSION.getValue();
    message.payloadUnion = getAddVersionMessage(
        clusterName,
        storeName,
        pushJobId,
        version,
        numberOfPartitions,
        pushType,
        targetedRegions,
        repushSourceVersion,
        largestUsedRTVersion);
    sendAdminMessageAndWaitForConsumed(clusterName, storeName, message);
  }

  // package-private for testing of protocol-aware rewind-epoch resolution
  AddVersion getAddVersionMessage(
      String clusterName,
      String storeName,
      String pushJobId,
      Version version,
      int numberOfPartitions,
      Version.PushType pushType,
      String targetedRegions,
      int repushSourceVersion,
      int largestUsedRTVersion) {
    AddVersion addVersion = (AddVersion) AdminMessageType.ADD_VERSION.getNewInstance();
    addVersion.clusterName = clusterName;
    addVersion.storeName = storeName;
    addVersion.pushJobId = pushJobId;
    addVersion.versionNum = version.getNumber();
    addVersion.numberOfPartitions = numberOfPartitions;
    addVersion.pushType = pushType.getValue();
    // Check whether native replication is enabled
    if (version.isNativeReplicationEnabled()) {
      addVersion.pushStreamSourceAddress = version.getPushStreamSourceAddress();
    }
    if (version.getHybridStoreConfig() != null) {
      addVersion.rewindTimeInSecondsOverride = version.getHybridStoreConfig().getRewindTimeInSeconds();
      addVersion.rewindEpochTimeInSecondsOverride =
          getProtocolAwareRewindEpochTimeInSecondsOverride(clusterName, storeName, version, addVersion);
    } else {
      // Default value, unused for non hybrid store
      addVersion.rewindTimeInSecondsOverride = -1;
      addVersion.rewindEpochTimeInSecondsOverride = -1;
    }
    if (StringUtils.isNotEmpty(targetedRegions)) {
      addVersion.targetedRegions = new ArrayList<>(parseRegionsFilterList(targetedRegions));
    }
    addVersion.timestampMetadataVersionId = version.getRmdVersionId();
    addVersion.versionSwapDeferred = version.isVersionSwapDeferred();
    addVersion.repushSourceVersion = repushSourceVersion;
    addVersion.currentRTVersionNumber = largestUsedRTVersion;
    addVersion.repushTtlSeconds = version.getRepushTtlSeconds();
    // Snapshot the degraded DC set into the admin message so child controllers can enforce
    // skipConsumption for degraded DCs in AdminExecutionTask, independent of cross-region
    // state propagation. Gated on isDegradedModeEnabled to avoid the defensive-copy allocation
    // on every push when the feature is off; the field's schema default is an empty list.
    if (isDegradedModeEnabled(clusterName)) {
      Map<String, DegradedDcInfo> degradedDcs = getDegradedDatacenters(clusterName);
      if (!degradedDcs.isEmpty()) {
        addVersion.degradedDatacenters = new ArrayList<>(degradedDcs.keySet());
      }
    }
    return addVersion;
  }

  /**
   * Protocol-aware resolution of {@link com.linkedin.venice.controller.kafka.protocol.admin.AddVersion#rewindEpochTimeInSecondsOverride}.
   *
   * <p>The absolute rewind-epoch field was introduced in AdminOperation schema v106. When the cluster's agreed
   * admin-operation protocol version (persisted in ZK) has not yet advanced to v106, emitting a non-default epoch
   * would be rejected outright by the {@code SemanticDetector} serialization guard in
   * {@link #sendAdminMessageAndWaitForConsumed} -- a hard failure, not a graceful fallback. In that window we drop
   * the epoch (-1) and rely on the relative {@code rewindTimeInSecondsOverride}, which the push job already populates
   * with the same buffered landing point. Once every controller in the cluster is upgraded and the agreed protocol
   * version reaches v106, the exact epoch flows through automatically with no push-job or config change.</p>
   *
   * @return the epoch to place on the message: the store's configured override when the protocol allows it, else -1.
   */
  private long getProtocolAwareRewindEpochTimeInSecondsOverride(
      String clusterName,
      String storeName,
      Version version,
      AddVersion addVersion) {
    long rewindEpochTimeInSecondsOverride = version.getHybridStoreConfig().getRewindEpochTimeInSecondsOverride();
    if (rewindEpochTimeInSecondsOverride < 0) {
      // Already the default sentinel -- nothing to suppress, carries no new semantic.
      return rewindEpochTimeInSecondsOverride;
    }
    int writerSchemaId = getWriterSchemaIdFromZK(clusterName);
    if (writerSchemaId < REWIND_EPOCH_ADMIN_OPERATION_PROTOCOL_VERSION) {
      LOGGER.warn(
          "Suppressing absolute rewind epoch {} for store {} in cluster {}: admin-operation protocol version {} < {}. "
              + "Falling back to relative rewindTimeInSecondsOverride {}. The exact epoch will activate automatically "
              + "once the cluster's agreed protocol version reaches {}.",
          rewindEpochTimeInSecondsOverride,
          storeName,
          clusterName,
          writerSchemaId,
          REWIND_EPOCH_ADMIN_OPERATION_PROTOCOL_VERSION,
          addVersion.rewindTimeInSecondsOverride,
          REWIND_EPOCH_ADMIN_OPERATION_PROTOCOL_VERSION);
      return -1;
    }
    return rewindEpochTimeInSecondsOverride;
  }

  /**
   * A couple of extra checks are needed in parent controller
   * 1. check batch job statuses across child controllers. (We cannot only check the version status
   * in parent controller since they are marked as STARTED)
   * 2. check if the topic is marked to be truncated or not. (This could be removed if we don't
   * preserve incremental push topic in parent Kafka anymore
   */
  @Override
  public Version getIncrementalPushVersion(String clusterName, String storeName, String pushJobId) {
    Version incrementalPushVersion = getVeniceHelixAdmin().getIncrementalPushVersion(clusterName, storeName, pushJobId);
    String incrementalPushTopic = incrementalPushVersion.kafkaTopicName();
    ExecutionStatus status = getOffLinePushStatus(clusterName, incrementalPushTopic).getExecutionStatus();

    return getIncrementalPushVersion(incrementalPushVersion, status);
  }

  @Override
  public Version getReferenceVersionForStreamingWrites(String clusterName, String storeName, String pushJobId) {
    return getVeniceHelixAdmin().getReferenceVersionForStreamingWrites(clusterName, storeName, pushJobId);
  }

  // This method is only for internal / test use case
  Version getIncrementalPushVersion(Version incrementalPushVersion, ExecutionStatus status) {
    String storeName = incrementalPushVersion.getStoreName();
    if (!status.isTerminal()) {
      throw new VeniceException("Cannot start incremental push since batch push is on going." + " store: " + storeName);
    }

    String incrementalPushTopic = Utils.composeRealTimeTopic(storeName);
    if (status.isError() || getVeniceHelixAdmin().isTopicTruncated(incrementalPushTopic)) {
      throw new VeniceException(
          "Cannot start incremental push since previous batch push has failed. Please run another bash job."
              + " store: " + storeName);
    }
    return incrementalPushVersion;
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public int getCurrentVersion(String clusterName, String storeName) {
    return parentVersionOrchestrator.getCurrentVersion(clusterName, storeName);
  }

  /**
   * Query the current version for the given store. In parent colo, Venice do not update the current version because
   * there is not offline push monitor. So parent controller will query each prod controller and return the map.
   */
  @Override
  public Map<String, Integer> getCurrentVersionsForMultiColos(String clusterName, String storeName) {
    return parentVersionOrchestrator.getCurrentVersionsForMultiColos(clusterName, storeName);
  }

  /**
   * @return a RepushInfo object with store information retrieved from the specified cluster and fabric.
   */
  @Override
  public RepushInfo getRepushInfo(String clusterName, String storeName, Optional<String> fabricName) {
    return parentVersionOrchestrator.getRepushInfo(clusterName, storeName, fabricName);
  }

  /**
   * @see Admin#getFutureVersionsForMultiColos(String, String)
   */
  @Override
  public Map<String, String> getFutureVersionsForMultiColos(String clusterName, String storeName) {
    return parentVersionOrchestrator.getFutureVersionsForMultiColos(clusterName, storeName);
  }

  @Override
  public Map<String, String> getBackupVersionsForMultiColos(String clusterName, String storeName) {
    return parentVersionOrchestrator.getBackupVersionsForMultiColos(clusterName, storeName);
  }

  /**
   * Unsupported operation in the parent controller and returns {@linkplain Store#NON_EXISTING_VERSION}.
   */
  @Override
  public int getFutureVersion(String clusterName, String storeName) {
    return parentVersionOrchestrator.getFutureVersion(clusterName, storeName);
  }

  @Override
  public int getBackupVersion(String clusterName, String storeName) {
    return parentVersionOrchestrator.getBackupVersion(clusterName, storeName);
  }

  /**
   * @see Admin#deleteAllVersionsInStore(String, String)
   */
  @Override
  public List<Version> deleteAllVersionsInStore(String clusterName, String storeName) {
    return parentVersionOrchestrator.deleteAllVersionsInStore(clusterName, storeName);
  }

  /**
   * @see Admin#deleteOldVersionInStore(String, String, int)
   */
  @Override
  public void deleteOldVersionInStore(String clusterName, String storeName, int versionNum) {
    parentVersionOrchestrator.deleteOldVersionInStore(clusterName, storeName, versionNum);
  }

  /**
   * @return all versions of the specified store from a cluster.
   */
  @Override
  public List<Version> versionsForStore(String clusterName, String storeName) {
    return parentVersionOrchestrator.versionsForStore(clusterName, storeName);
  }

  /**
   * @return all stores in the specified cluster.
   */
  @Override
  public List<Store> getAllStores(String clusterName) {
    return getVeniceHelixAdmin().getAllStores(clusterName);
  }

  @Override
  public long getClusterProvisionedVeniceUnits(String clusterName) {
    return getVeniceHelixAdmin().getClusterProvisionedVeniceUnits(clusterName);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public Map<String, String> getAllStoreStatuses(String clusterName) {
    throw new VeniceUnsupportedOperationException("getAllStoreStatuses");
  }

  /**
   * @return <code>Store</code> object reference from the input store name.
   */
  @Override
  public Store getStore(String clusterName, String storeName) {
    return getVeniceHelixAdmin().getStore(clusterName, storeName);
  }

  /**
   * @see VeniceHelixAdmin#hasStore(String, String)
   */
  @Override
  public boolean hasStore(String clusterName, String storeName) {
    return getVeniceHelixAdmin().hasStore(clusterName, storeName);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public void setStoreCurrentVersion(String clusterName, String storeName, int versionNumber) {
    parentVersionOrchestrator.setStoreCurrentVersion(clusterName, storeName, versionNumber);
  }

  @Override
  public void rollForwardToFutureVersion(String clusterName, String storeName, String regionFilter) {
    acquireAdminMessageLock(clusterName, storeName);
    try {
      getVeniceHelixAdmin().checkPreConditionForUpdateStoreMetadata(clusterName, storeName);

      // get the future version from the interested regions which will be used to compare after roll forward
      Map<String, String> futureVersionsBeforeRollForward = getFutureVersionsForMultiColos(clusterName, storeName);
      int futureVersionBeforeRollForward = 0;
      for (Map.Entry<String, String> entry: futureVersionsBeforeRollForward.entrySet()) {
        if (!isRegionPartOfRegionsFilterList(entry.getKey(), regionFilter)) {
          continue;
        }
        futureVersionBeforeRollForward = Integer.parseInt(entry.getValue());
        if (futureVersionBeforeRollForward > 0) {
          break;
        }
      }

      if (futureVersionBeforeRollForward <= 0) {
        Store parentStore = getStore(clusterName, storeName);
        Version deferredVersion = parentStore == null
            ? null
            : parentStore.getVersions()
                .stream()
                .filter(
                    version -> version.isVersionSwapDeferred() && version.getStatus() == PUSHED
                        && StringUtils.isEmpty(version.getTargetSwapRegion()))
                .max(Comparator.comparingInt(Version::getNumber))
                .orElse(null);
        long deadlineNs =
            deferredSwapRecoveryTimeNs() + TimeUnit.MILLISECONDS.toNanos(DEFERRED_SWAP_RECOVERY_TIMEOUT_MS);
        if (deferredVersion != null
            && tryFinalizeDeferredVersionSwap(clusterName, storeName, deferredVersion.getNumber(), deadlineNs)) {
          return;
        }
        throw new VeniceException("Roll forward failed without any future version");
      }

      LOGGER.info(
          "Sending roll forward command to future version {} for store {} to child controllers",
          futureVersionBeforeRollForward,
          storeName);
      Set<String> failedRegions = new HashSet<>();
      Map<String, ControllerClient> controllerClients = getVeniceHelixAdmin().getControllerClientMap(clusterName);
      for (Map.Entry<String, ControllerClient> entry: controllerClients.entrySet()) {
        ControllerClient controllerClient = entry.getValue();
        RetryUtils.executeWithMaxAttemptAndExponentialBackoff(() -> {
          failedRegions.remove(entry.getKey());
          ControllerResponse response =
              controllerClient.rollForwardToFutureVersion(storeName, regionFilter, ROLL_FORWARD_REQUEST_TIMEOUT);
          if (response.isError()) {
            LOGGER.info("Roll forward in region {} failed with error: {}", entry.getKey(), response.getError());
            failedRegions.add(entry.getKey());
            throw new VeniceException(
                "Roll forward failed in the following regions: " + failedRegions
                    + " Please try the roll forward action again");
          }
        }, 5, Duration.ofMillis(100), Duration.ofMillis(500), Duration.ofSeconds(10), RETRY_FAILURE_TYPES);
      }

      String kafkaTopic = Version.composeKafkaTopic(storeName, futureVersionBeforeRollForward);

      // Verify that all regions are serving the future version after roll forward
      // before marking status as ONLINE
      Map<String, Integer> coloToCurrentVersion = getCurrentVersionsForMultiColos(clusterName, storeName);
      boolean allRegionsServingFutureVersion = true;
      for (Map.Entry<String, Integer> entry: coloToCurrentVersion.entrySet()) {
        if (!entry.getValue().equals(futureVersionBeforeRollForward)) {
          allRegionsServingFutureVersion = false;
          LOGGER.warn(
              "Region {} is serving version {} instead of future version {} for store {}",
              entry.getKey(),
              entry.getValue(),
              futureVersionBeforeRollForward,
              storeName);
        }
      }

      HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
      try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreWriteLock(storeName)) {
        ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
        Store parentStore = repository.getStore(storeName);

        Version parentVersion = parentStore.getVersion(futureVersionBeforeRollForward);
        if (parentVersion != null && StringUtils.isEmpty(parentVersion.getTargetSwapRegion())
            && parentVersion.isVersionSwapDeferred() && allRegionsServingFutureVersion) {
          int version = Version.parseVersionFromKafkaTopicName(kafkaTopic);
          parentStore.updateVersionStatus(version, ONLINE);
          parentStore.setCurrentVersion(version);
          repository.updateStore(parentStore);
          LOGGER.info(
              "Updating parent store {} version {} status to {} after roll-forward",
              parentStore.getName(),
              version,
              ONLINE);
        } else if (!allRegionsServingFutureVersion) {
          LOGGER.info(
              "Not all regions are serving future version {} for store {}. Per-region versions: {}. "
                  + "Skipping parent version status update to ONLINE.",
              futureVersionBeforeRollForward,
              storeName,
              coloToCurrentVersion);
        }
      }
    } finally {
      releaseAdminMessageLock(clusterName, storeName);
    }
  }

  /**
   * Set backup version as current version in all child regions, then update the parent version status.
   * If all child regions have rolled back to a previous version, the parent version is marked ROLLED_BACK.
   * If only some regions have rolled back, the parent version is marked PARTIALLY_ONLINE.
   */
  @Override
  public void rollbackToBackupVersion(String clusterName, String storeName, String regionFilter) {
    rollbackToBackupVersion(clusterName, storeName, regionFilter, true);
  }

  /**
   * Deferred swaps leave the parent's current version on the backup while rolling back promoted child regions.
   * {@link DeferredVersionSwapService} finalizes the target version status, so parent rollback aggregation is both
   * redundant and harmful here because its two-minute poll would block the service's single worker.
   */
  void rollbackToBackupVersionForDeferredVersionSwap(String clusterName, String storeName, String regionFilter) {
    rollbackToBackupVersion(clusterName, storeName, regionFilter, false);
  }

  private void rollbackToBackupVersion(
      String clusterName,
      String storeName,
      String regionFilter,
      boolean updateParentStatus) {
    int rolledBackVersionNum;
    acquireAdminMessageLock(clusterName, storeName);
    try {
      getVeniceHelixAdmin().checkPreConditionForUpdateStoreMetadata(clusterName, storeName);
      // Capture the current version before rollback - this is the version that will be marked ROLLED_BACK
      rolledBackVersionNum = getStore(clusterName, storeName).getCurrentVersion();

      // Send admin message to set backup version as current version. Child controllers will execute the admin message.
      RollbackCurrentVersion rollbackCurrentVersion =
          (RollbackCurrentVersion) AdminMessageType.ROLLBACK_CURRENT_VERSION.getNewInstance();
      rollbackCurrentVersion.clusterName = clusterName;
      rollbackCurrentVersion.storeName = storeName;
      rollbackCurrentVersion.regionsFilter = regionFilter;
      AdminOperation message = new AdminOperation();
      message.operationType = AdminMessageType.ROLLBACK_CURRENT_VERSION.getValue();
      message.payloadUnion = rollbackCurrentVersion;

      sendAdminMessageAndWaitForConsumed(clusterName, storeName, message);
    } finally {
      releaseAdminMessageLock(clusterName, storeName);
    }

    // Update parent version status outside of admin message lock to avoid blocking concurrent
    // admin operations during the exponential-backoff polling of child regions.
    if (updateParentStatus && rolledBackVersionNum != NON_EXISTING_VERSION) {
      updateParentVersionStatusAfterRollback(clusterName, storeName, rolledBackVersionNum, regionFilter);
    }
  }

  /**
   * Parent-only push-start gate: for each reachable child region, fetch its LIVE {@code StoreInfo}
   * once and apply both capacity guards — rollback-origin retention and backup-version cleanup
   * delay — to that single snapshot. We use live child status, not parent metadata, which can go
   * stale and either falsely block or falsely allow. It runs only on the parent: a throw during
   * child admin-message consumption ({@code VeniceHelixAdmin.addVersion}) would wedge the admin
   * channel.
   *
   * <p>Rollback matches {@code ROLLED_BACK} only: a per-region rollback is binary, so a child is
   * never rollback-{@code PARTIALLY_ONLINE} (that is a parent-only aggregate); a child
   * {@code PARTIALLY_ONLINE} is a degraded-mode forward push and must not block. A partial rollback
   * is still caught because its rolled-back region reports {@code ROLLED_BACK}.
   *
   * <p>Unreachable/errored/malformed regions are skipped (and logged); with no reachable child that
   * violates either guard the push is allowed. A genuine violation throws to reject the push.
   */
  void checkNewPushCapacityFromChildren(String clusterName, String storeName) {
    long rolledBackVersionRetentionMs =
        getMultiClusterConfigs().getControllerConfig(clusterName).getRolledBackVersionRetentionMs();
    int minNumberOfStoreVersionsToPreserve = getMultiClusterConfigs().getMinNumberOfStoreVersionsToPreserve();
    long minBackupVersionCleanupDelayMs =
        getMultiClusterConfigs().getControllerConfig(clusterName).getBackupVersionMinCleanupDelayMs();

    Map<String, ControllerClient> controllerClients = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    if (controllerClients.isEmpty()) {
      // No children to verify against; parent metadata can be stale, so skip rather than block.
      LOGGER.warn(
          "No child controller clients for cluster {}; skipping new-push capacity checks for store {}",
          clusterName,
          storeName);
      return;
    }
    for (Map.Entry<String, ControllerClient> entry: controllerClients.entrySet()) {
      String region = entry.getKey();
      StoreResponse storeResponse;
      try {
        storeResponse = entry.getValue().getStore(storeName, CONTROLLER_STORE_POLL_TIMEOUT);
      } catch (Exception e) {
        LOGGER.warn(
            "Could not get store {} from region {} for new-push capacity checks; skipping region",
            storeName,
            region,
            e);
        continue;
      }
      if (storeResponse == null || storeResponse.isError()) {
        LOGGER.warn(
            "Could not get store {} from region {} for new-push capacity checks ({}); skipping region",
            storeName,
            region,
            storeResponse == null ? "null response" : storeResponse.getError());
        continue;
      }
      StoreInfo childStore = storeResponse.getStore();
      if (childStore == null || childStore.getVersions() == null) {
        // StoreInfo defaults versions to null; treat a missing snapshot like any other bad response.
        LOGGER.warn(
            "Missing store/version payload for {} from region {} during new-push capacity checks; skipping region",
            storeName,
            region);
        continue;
      }
      long currentTimeMs = timer.getMilliseconds();
      VersionLifecyclePolicy.checkRollbackOriginVersionCapacityForNewPush(
          clusterName,
          storeName,
          region,
          childStore.getVersions(),
          childStore.getCurrentVersion(),
          childStore.getLatestVersionPromoteToCurrentTimestamp(),
          rolledBackVersionRetentionMs,
          currentTimeMs);
      VersionLifecyclePolicy.checkBackupVersionCleanupCapacityForNewPush(
          clusterName,
          storeName,
          region,
          childStore.getVersions(),
          childStore.getCurrentVersion(),
          childStore.getNumVersionsToPreserve(),
          childStore.isMigrating(),
          childStore.getBackupStrategy(),
          minNumberOfStoreVersionsToPreserve,
          childStore.getLatestVersionPromoteToCurrentTimestamp(),
          minBackupVersionCleanupDelayMs,
          currentTimeMs);
    }
  }

  private void updateParentVersionStatusAfterRollback(
      String clusterName,
      String storeName,
      int rolledBackVersionNum,
      String regionFilter) {
    Map<String, ControllerClient> controllerClients = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    if (controllerClients.isEmpty()) {
      LOGGER.warn("No child controller clients for cluster {}; skipping parent rollback status update", clusterName);
      return;
    }

    boolean filterProvided = regionFilter != null && !regionFilter.isEmpty();
    Set<String> targetedRegions = parseRegionsFilterList(regionFilter);
    if (filterProvided) {
      Set<String> unknownRegions = new HashSet<>(targetedRegions);
      unknownRegions.removeAll(controllerClients.keySet());
      if (!unknownRegions.isEmpty()) {
        LOGGER.warn(
            "Region filter for rollback of store {} contains unknown regions: {}. Known regions: {}",
            storeName,
            unknownRegions,
            controllerClients.keySet());
        targetedRegions.removeAll(unknownRegions);
      }
      if (targetedRegions.isEmpty()) {
        LOGGER.warn(
            "Region filter for rollback of store {} contained no known regions; skipping parent rollback status update",
            storeName);
        return;
      }
    }

    // Always poll ALL regions to detect cumulative rollback state. An operator may roll back
    // regions one at a time; polling only targeted regions would miss that all regions are now
    // rolled back and incorrectly leave the parent as PARTIALLY_ONLINE.
    Set<String> allRegions = new HashSet<>(controllerClients.keySet());

    // Only assume rollback on unreachability for explicitly targeted regions whose admin message
    // we already sent. When no filter was provided (full-cluster rollback), unreachability is not
    // a positive signal — treat those regions as not-confirmed so we don't inflate the count.
    Set<String> assumeRolledBackIfUnreachable = filterProvided ? targetedRegions : Collections.emptySet();

    // Poll beyond the multi-region Version Swap broadcast deadline so child metadata has time to become visible.
    int rolledBackRegionCount = 0;
    try {
      rolledBackRegionCount = RetryUtils.executeWithMaxAttemptAndExponentialBackoff(() -> {
        int count = pollChildRegionsForRollbackStatus(
            controllerClients,
            allRegions,
            assumeRolledBackIfUnreachable,
            storeName,
            rolledBackVersionNum);
        if (count < allRegions.size()) {
          throw new VeniceException(
              String.format(
                  "Not all regions have ROLLED_BACK status for store %s version %d (%d/%d)",
                  storeName,
                  rolledBackVersionNum,
                  count,
                  allRegions.size()));
        }
        return count;
      },
          ROLLBACK_STATUS_POLL_MAX_ATTEMPTS,
          Duration.ofSeconds(1),
          Duration.ofSeconds(10),
          ROLLBACK_STATUS_POLL_MAX_DURATION,
          Collections.singletonList(VeniceException.class));
    } catch (Exception e) {
      // Retries exhausted — do a final poll to get the latest count
      rolledBackRegionCount = pollChildRegionsForRollbackStatus(
          controllerClients,
          allRegions,
          assumeRolledBackIfUnreachable,
          storeName,
          rolledBackVersionNum);
      LOGGER.warn(
          "Not all regions confirmed ROLLED_BACK for store {} version {} after retries ({}/{} confirmed)",
          storeName,
          rolledBackVersionNum,
          rolledBackRegionCount,
          allRegions.size());
    }

    // If no region confirmed ROLLED_BACK, leave the parent status unchanged — downgrading to
    // PARTIALLY_ONLINE on zero evidence could mask a rollback that simply hasn't propagated yet.
    if (rolledBackRegionCount == 0) {
      LOGGER.warn(
          "No child region confirmed ROLLED_BACK for store {} version {} after rollback; "
              + "leaving parent version status unchanged",
          storeName,
          rolledBackVersionNum);
      return;
    }

    // If all regions are rolled back (including from cumulative partial rollbacks), mark as ROLLED_BACK.
    // Otherwise (some but not all) mark as PARTIALLY_ONLINE.
    VersionStatus parentStatus = rolledBackRegionCount == allRegions.size() ? ROLLED_BACK : PARTIALLY_ONLINE;

    HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
    try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreWriteLock(storeName)) {
      ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
      Store store = repository.getStore(storeName);
      // Decrement parent.currentVersion to the backup version so it tracks the rolled-back-to state,
      // mirroring what children do during admin-message consumption. Without this, parent.currentVersion
      // remains at the rolled-back-from version, breaking the rollback-origin filter in
      // checkRollbackOriginVersionCapacityForNewPush (which requires rollback-origin versions to have
      // number > currentVersion so stale ROLLED_BACK entries lingering in parent metadata age out).
      int backupVersionNum =
          VersionLifecyclePolicy.getBackupVersionNumber(store.getVersions(), store.getCurrentVersion());
      if (backupVersionNum != NON_EXISTING_VERSION) {
        store.setCurrentVersion(backupVersionNum);
      } else {
        LOGGER.warn(
            "No backup version found for store {} during rollback completion; parent currentVersion "
                + "left at {}. This shouldn't be reachable if rollbackToBackupVersion succeeded — "
                + "the rollback-origin filter will fall back to legacy semantics for this store.",
            storeName,
            store.getCurrentVersion());
      }
      store.updateVersionStatus(rolledBackVersionNum, parentStatus);
      repository.updateStore(store);
      LOGGER.info(
          "Updated parent store {} version {} status to {} (currentVersion -> {}) after rollback "
              + "({}/{} regions confirmed ROLLED_BACK)",
          storeName,
          rolledBackVersionNum,
          parentStatus,
          store.getCurrentVersion(),
          rolledBackRegionCount,
          allRegions.size());
    } catch (Exception e) {
      LOGGER.error(
          "Failed to update parent store {} version {} status to {} after rollback",
          storeName,
          rolledBackVersionNum,
          parentStatus,
          e);
    }
  }

  /**
   * Polls child regions for rollback status.
   *
   * @param assumeRolledBackIfUnreachable regions whose admin message was already consumed —
   *        if unreachable during polling, count them as rolled back.
   */
  private int pollChildRegionsForRollbackStatus(
      Map<String, ControllerClient> controllerClients,
      Set<String> regionsToPoll,
      Set<String> assumeRolledBackIfUnreachable,
      String storeName,
      int rolledBackVersionNum) {
    int count = 0;
    for (String region: regionsToPoll) {
      ControllerClient client = controllerClients.get(region);
      if (client == null) {
        LOGGER.warn("No controller client for region {} during rollback poll for store {}", region, storeName);
        if (assumeRolledBackIfUnreachable.contains(region)) {
          count++;
        }
        continue;
      }
      StoreResponse storeResponse = client.getStore(storeName, CONTROLLER_STORE_POLL_TIMEOUT);
      if (storeResponse.isError()) {
        LOGGER.warn(
            "Failed to get store {} from region {} to check rollback status: {}",
            storeName,
            region,
            storeResponse.getError());
        if (assumeRolledBackIfUnreachable.contains(region)) {
          count++;
        }
        continue;
      }
      Optional<Version> version = storeResponse.getStore().getVersion(rolledBackVersionNum);
      if (!version.isPresent()) {
        LOGGER.warn(
            "Version {} not found for store {} in region {} during rollback status poll",
            rolledBackVersionNum,
            storeName,
            region);
        if (assumeRolledBackIfUnreachable.contains(region)) {
          count++;
        }
        continue;
      }
      if (version.get().getStatus() == ROLLED_BACK) {
        count++;
      }
    }
    return count;
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public void setStoreLargestUsedVersion(String clusterName, String storeName, int versionNumber) {
    parentVersionOrchestrator.setStoreLargestUsedVersion(clusterName, storeName, versionNumber);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public void setStoreLargestUsedRTVersion(String clusterName, String storeName, int versionNumber) {
    parentVersionOrchestrator.setStoreLargestUsedRTVersion(clusterName, storeName, versionNumber);
  }

  /**
   * Update the owner of a specified store by sending {@link AdminMessageType#SET_STORE_OWNER SET_STORE_OWNER} admin message
   * to the admin topic.
   */
  @Override
  public void setStoreOwner(String clusterName, String storeName, String owner) {
    acquireAdminMessageLock(clusterName, storeName);
    try {
      getVeniceHelixAdmin().checkPreConditionForUpdateStoreMetadata(clusterName, storeName);

      SetStoreOwner setStoreOwner = (SetStoreOwner) AdminMessageType.SET_STORE_OWNER.getNewInstance();
      setStoreOwner.clusterName = clusterName;
      setStoreOwner.storeName = storeName;
      setStoreOwner.owner = owner;
      AdminOperation message = new AdminOperation();
      message.operationType = AdminMessageType.SET_STORE_OWNER.getValue();
      message.payloadUnion = setStoreOwner;

      sendAdminMessageAndWaitForConsumed(clusterName, storeName, message);
    } finally {
      releaseAdminMessageLock(clusterName, storeName);
    }
  }

  /**
   * Update the partition count of a specified store by sending {@link AdminMessageType#SET_STORE_PARTITION SET_STORE_PARTITION}
   * admin message to the admin topic.
   */
  @Override
  public void setStorePartitionCount(String clusterName, String storeName, int partitionCount) {
    acquireAdminMessageLock(clusterName, storeName);
    try {
      getVeniceHelixAdmin().checkPreConditionForUpdateStoreMetadata(clusterName, storeName);

      int maxPartitionNum =
          getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName).getConfig().getMaxNumberOfPartitions();
      if (partitionCount > maxPartitionNum) {
        throw new ConfigurationException(
            "Partition count: " + partitionCount + " should be less than max: " + maxPartitionNum);
      }
      if (partitionCount < 0) {
        throw new ConfigurationException("Partition count: " + partitionCount + " should NOT be negative");
      }

      SetStorePartitionCount setStorePartition =
          (SetStorePartitionCount) AdminMessageType.SET_STORE_PARTITION.getNewInstance();
      setStorePartition.clusterName = clusterName;
      setStorePartition.storeName = storeName;
      setStorePartition.partitionNum = partitionCount;
      AdminOperation message = new AdminOperation();
      message.operationType = AdminMessageType.SET_STORE_PARTITION.getValue();
      message.payloadUnion = setStorePartition;

      sendAdminMessageAndWaitForConsumed(clusterName, storeName, message);
    } finally {
      releaseAdminMessageLock(clusterName, storeName);
    }
  }

  /**
   * Update the readability of a specified store by sending {@link AdminMessageType#ENABLE_STORE_READ ENABLE_STORE_READ}
   * or {@link AdminMessageType#DISABLE_STORE_READ DISABLE_STORE_READ} admin message.
   */
  @Override
  public void setStoreReadability(String clusterName, String storeName, boolean desiredReadability) {
    acquireAdminMessageLock(clusterName, storeName);
    try {
      getVeniceHelixAdmin().checkPreConditionForUpdateStoreMetadata(clusterName, storeName);

      AdminOperation message = new AdminOperation();

      if (desiredReadability) {
        message.operationType = AdminMessageType.ENABLE_STORE_READ.getValue();
        EnableStoreRead enableStoreRead = (EnableStoreRead) AdminMessageType.ENABLE_STORE_READ.getNewInstance();
        enableStoreRead.clusterName = clusterName;
        enableStoreRead.storeName = storeName;
        message.payloadUnion = enableStoreRead;
      } else {
        message.operationType = AdminMessageType.DISABLE_STORE_READ.getValue();
        DisableStoreRead disableStoreRead = (DisableStoreRead) AdminMessageType.DISABLE_STORE_READ.getNewInstance();
        disableStoreRead.clusterName = clusterName;
        disableStoreRead.storeName = storeName;
        message.payloadUnion = disableStoreRead;
      }

      sendAdminMessageAndWaitForConsumed(clusterName, storeName, message);
    } finally {
      releaseAdminMessageLock(clusterName, storeName);
    }
  }

  /**
   * Update the writability of a specified store by sending {@link AdminMessageType#ENABLE_STORE_WRITE ENABLE_STORE_WRITE}
   * or {@link AdminMessageType#DISABLE_STORE_WRITE DISABLE_STORE_WRITE} admin message.
   */
  @Override
  public void setStoreWriteability(String clusterName, String storeName, boolean desiredWriteability) {
    acquireAdminMessageLock(clusterName, storeName);
    try {
      getVeniceHelixAdmin().checkPreConditionForUpdateStoreMetadata(clusterName, storeName);

      AdminOperation message = new AdminOperation();

      if (desiredWriteability) {
        message.operationType = AdminMessageType.ENABLE_STORE_WRITE.getValue();
        ResumeStore resumeStore = (ResumeStore) AdminMessageType.ENABLE_STORE_WRITE.getNewInstance();
        resumeStore.clusterName = clusterName;
        resumeStore.storeName = storeName;
        message.payloadUnion = resumeStore;
      } else {
        message.operationType = AdminMessageType.DISABLE_STORE_WRITE.getValue();
        PauseStore pauseStore = (PauseStore) AdminMessageType.DISABLE_STORE_WRITE.getNewInstance();
        pauseStore.clusterName = clusterName;
        pauseStore.storeName = storeName;
        message.payloadUnion = pauseStore;
      }

      sendAdminMessageAndWaitForConsumed(clusterName, storeName, message);
    } finally {
      releaseAdminMessageLock(clusterName, storeName);
    }
  }

  /**
   * Update both readability and writability of a specified store.
   */
  @Override
  public void setStoreReadWriteability(String clusterName, String storeName, boolean isAccessible) {
    setStoreReadability(clusterName, storeName, isAccessible);
    setStoreWriteability(clusterName, storeName, isAccessible);
  }

  /**
   * Update a target store properties by first applying the provided deltas and then sending
   * {@link AdminMessageType#UPDATE_STORE UPDATE_STORE} admin message.
   * @param clusterName name of the Venice cluster.
   * @param storeName name of the to-be-updated store.
   * @param params to-be-updated store properties.
   */
  @Override
  public void updateStore(String clusterName, String storeName, UpdateStoreQueryParams params) {
    acquireAdminMessageLock(clusterName, storeName);
    try {
      StoreConfigUpdater.applyOnParent(this, clusterName, storeName, params);
    } finally {
      releaseAdminMessageLock(clusterName, storeName);
    }
  }

  public Map<String, ViewConfig> validateAndDecorateStoreViewConfigs(Map<String, String> stringMap, Store store) {
    Map<String, ViewConfig> configs = StoreViewUtils.convertStringMapViewToViewConfigMap(stringMap);
    Map<String, ViewConfig> validatedConfigs = new HashMap<>();
    for (Map.Entry<String, ViewConfig> viewConfigEntry: configs.entrySet()) {
      ViewConfig validatedViewConfig =
          validateAndDecorateStoreViewConfig(store, viewConfigEntry.getValue(), viewConfigEntry.getKey());
      validatedConfigs.put(viewConfigEntry.getKey(), validatedViewConfig);
    }
    return validatedConfigs;
  }

  public ViewConfig validateAndDecorateStoreViewConfig(Store store, ViewConfig viewConfig, String viewName) {
    // TODO: Pass a proper properties object here. Today this isn't used in this context
    if (viewConfig.getViewClassName().equals(MaterializedView.class.getCanonicalName())) {
      if (viewName.contains(VERSION_SEPARATOR)) {
        throw new VeniceException(String.format("View name cannot contain version separator: %s", VERSION_SEPARATOR));
      }
      if (viewName.contains(VIEW_NAME_SEPARATOR)) {
        throw new VeniceException(
            String.format("View name cannot contain view name separator: %s", VIEW_NAME_SEPARATOR));
      }
      Map<String, String> viewParams = viewConfig.getViewParameters();
      MaterializedViewParameters.Builder decoratedViewParamBuilder =
          new MaterializedViewParameters.Builder(viewName, viewParams);
      if (!viewParams.containsKey(MaterializedViewParameters.MATERIALIZED_VIEW_PARTITIONER.name())) {
        decoratedViewParamBuilder.setPartitioner(store.getPartitionerConfig().getPartitionerClass());
        if (!store.getPartitionerConfig().getPartitionerParams().isEmpty()) {
          decoratedViewParamBuilder.setPartitionerParams(store.getPartitionerConfig().getPartitionerParams());
        }
      }
      if (!viewParams.containsKey(MaterializedViewParameters.MATERIALIZED_VIEW_PARTITION_COUNT.name())) {
        decoratedViewParamBuilder.setPartitionCount(store.getPartitionCount());
      }
      viewConfig.setViewParameters(decoratedViewParamBuilder.build());
    }
    VeniceView view = ViewUtils.getVeniceView(
        viewConfig.getViewClassName(),
        new Properties(),
        store.getName(),
        viewConfig.getViewParameters());
    view.validateConfigs(store);
    return viewConfig;
  }

  public SupersetSchemaGenerator getSupersetSchemaGenerator(String clusterName) {
    return parentSchemaOrchestrator.getSupersetSchemaGenerator(clusterName);
  }

  public void addSupersetSchemaForStore(String clusterName, String storeName, boolean activeActiveReplicationEnabled) {
    parentSchemaOrchestrator.addSupersetSchemaForStore(clusterName, storeName, activeActiveReplicationEnabled);
  }

  /**
   * @see VeniceHelixAdmin#updateClusterConfig(String, UpdateClusterConfigQueryParams)
   */
  @Override
  public void updateClusterConfig(String clusterName, UpdateClusterConfigQueryParams params) {
    getVeniceHelixAdmin().updateClusterConfig(clusterName, params);
  }

  @Override
  public void updateDarkClusterConfig(String clusterName, UpdateDarkClusterConfigQueryParams params) {
    getVeniceHelixAdmin().updateDarkClusterConfig(clusterName, params);
  }

  @Override
  public void markDatacenterDegraded(String clusterName, String datacenterName, int timeoutMinutes, String operatorId) {
    // Validate that the DC exists in our known regions
    Map<String, String> childControllerUrlMap = getVeniceHelixAdmin().getChildDataCenterControllerUrlMap(clusterName);
    if (!childControllerUrlMap.containsKey(datacenterName)) {
      throw new VeniceException(
          "Unknown datacenter: " + datacenterName + ". Known datacenters: " + childControllerUrlMap.keySet());
    }
    // Use per-cluster lock to make the health check + mark atomic, preventing two concurrent
    // marks from both passing the health check and leaving <2 healthy DCs.
    ReentrantLock clusterLock = perClusterAdminLocks.get(clusterName);
    if (clusterLock == null) {
      throw new VeniceException("No admin lock found for cluster: " + clusterName);
    }
    try {
      if (!clusterLock.tryLock(waitingTimeForConsumptionMs, TimeUnit.MILLISECONDS)) {
        throw new VeniceException(
            "Failed to acquire admin lock for cluster " + clusterName
                + " within timeout. Another admin operation may be in progress.");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new VeniceException("Interrupted while waiting for admin lock for cluster " + clusterName, e);
    }
    try {
      // Validate minimum healthy DCs
      Map<String, DegradedDcInfo> currentDegraded = getVeniceHelixAdmin().getDegradedDatacenters(clusterName);
      // Subtract 1 only if this DC is not already degraded, to avoid double-counting on idempotent re-mark
      int healthyDcsAfterMark =
          childControllerUrlMap.size() - currentDegraded.size() - (currentDegraded.containsKey(datacenterName) ? 0 : 1);
      if (healthyDcsAfterMark < 2) {
        throw new VeniceException(
            "Cannot mark datacenter " + datacenterName + " as degraded: would leave only " + healthyDcsAfterMark
                + " healthy DCs. At least 2 healthy DCs are required.");
      }
      getVeniceHelixAdmin().markDatacenterDegraded(clusterName, datacenterName, timeoutMinutes, operatorId);
      if (degradedModeStats != null) {
        degradedModeStats.recordDegradedDcActiveCount(clusterName, getDegradedDatacenters(clusterName).size());
      }
    } finally {
      clusterLock.unlock();
    }
  }

  @Override
  public void unmarkDatacenterDegraded(String clusterName, String datacenterName) {
    // Gate metric and recovery on a real state transition. The inner unmarkDatacenterDegraded
    // is idempotent — it warns and returns when the DC is not currently degraded. Without this
    // pre-check, calling unmark on an already-non-degraded DC would still fire the metric update
    // and a phantom recovery cycle.
    boolean wasDegraded = getDegradedDatacenters(clusterName).containsKey(datacenterName);
    getVeniceHelixAdmin().unmarkDatacenterDegraded(clusterName, datacenterName);
    if (!wasDegraded) {
      return;
    }
    if (degradedModeStats != null) {
      degradedModeStats.recordDegradedDcActiveCount(clusterName, getDegradedDatacenters(clusterName).size());
    }
    // Trigger auto-recovery if enabled. The recovery service is null when no cluster on this
    // parent had auto-recovery enabled at startup; if the config is hot-flipped on at runtime
    // a controller restart is required to spin up the service, and we log+skip here rather
    // than NPE during unmark.
    VeniceControllerClusterConfig config = multiClusterConfigs.getControllerConfig(clusterName);
    if (!config.isDegradedModeAutoRecoveryEnabled()) {
      LOGGER.info(
          "Auto-recovery disabled for cluster: {}. Skipping recovery for datacenter: {}",
          clusterName,
          datacenterName);
      return;
    }
    if (degradedModeRecoveryService == null) {
      LOGGER.warn(
          "Auto-recovery is enabled for cluster {} but the recovery service was not initialized "
              + "at controller startup (no cluster had auto-recovery enabled then). Restart the "
              + "controller to spawn the service. Skipping recovery for datacenter: {}",
          clusterName,
          datacenterName);
      return;
    }
    LOGGER.info(
        "Auto-recovery enabled. Triggering recovery for datacenter: {} in cluster: {}",
        datacenterName,
        clusterName);
    degradedModeRecoveryService.triggerRecovery(clusterName, datacenterName);
  }

  @Override
  public boolean isDegradedModeEnabled(String clusterName) {
    return getVeniceHelixAdmin().isDegradedModeEnabled(clusterName);
  }

  @Override
  public Map<String, DegradedDcInfo> getDegradedDatacenters(String clusterName) {
    return getVeniceHelixAdmin().getDegradedDatacenters(clusterName);
  }

  @Override
  public RecoveryProgress getRecoveryProgress(String clusterName, String datacenterName) {
    // Service is null when no cluster on this parent has auto-recovery enabled. Treat the
    // request as "no recovery progress recorded" — same shape as a never-triggered recovery.
    return degradedModeRecoveryService == null
        ? null
        : degradedModeRecoveryService.getRecoveryProgress(clusterName, datacenterName);
  }

  @Override
  public int getCurrentVersionInRegion(String clusterName, String storeName, String regionName) {
    return parentVersionOrchestrator.getCurrentVersionInRegion(clusterName, storeName, regionName);
  }

  @Override
  public void updateStoreVersionStatus(String clusterName, String storeName, int version, VersionStatus status) {
    parentVersionOrchestrator.updateStoreVersionStatus(clusterName, storeName, version, status);
  }

  @Override
  public void updateStoreVersionStorageMode(
      String clusterName,
      String storeName,
      int version,
      StorageMode storageMode,
      String regionFilter,
      VersionStorageModeUpdateReason reason) {
    Map<String, ControllerClient> controllerClientMap = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    if (controllerClientMap.isEmpty()) {
      throw new VeniceException("No child controller clients found for cluster " + clusterName);
    }

    Set<String> targetRegions = StringUtils.isEmpty(regionFilter)
        ? new TreeSet<>(controllerClientMap.keySet())
        : new TreeSet<>(parseRegionsFilterList(regionFilter));
    Set<String> unknownRegions = new HashSet<>(targetRegions);
    unknownRegions.removeAll(controllerClientMap.keySet());
    if (!unknownRegions.isEmpty()) {
      throw new VeniceException(
          "Unknown regions " + unknownRegions + " requested for store " + storeName + " in cluster " + clusterName);
    }

    for (String region: targetRegions) {
      ControllerClient childControllerClient = controllerClientMap.get(region);
      ControllerResponse response;
      try {
        /**
         * The region filter is already resolved into one request per target region, so the child call carries no
         * filter of its own. The reason is forwarded so the child — which is the affected region — is the one that
         * emits the fail-open metric.
         */
        response = childControllerClient.updateStoreVersionStorageMode(storeName, version, storageMode, null, reason);
      } catch (Exception e) {
        throw new VeniceException(
            "Failed to update version storage mode for store " + storeName + " v" + version + " in region " + region,
            e);
      }
      if (response.isError()) {
        throw new VeniceException(
            "Failed to update version storage mode for store " + storeName + " v" + version + " in region " + region
                + ": " + response.getError());
      }
    }
  }

  public void validateActiveActiveReplicationEnableConfigs(
      Optional<Boolean> activeActiveReplicationEnabledOptional,
      Optional<Boolean> nativeReplicationEnabledOptional,
      Store store) {
    final boolean activeActiveReplicationEnabled = activeActiveReplicationEnabledOptional.orElse(false);
    if (!activeActiveReplicationEnabled) {
      return;
    }

    final boolean nativeReplicationEnabled = nativeReplicationEnabledOptional.isPresent()
        ? nativeReplicationEnabledOptional.get()
        : store.isNativeReplicationEnabled();

    if (!nativeReplicationEnabled) {
      throw new VeniceHttpException(
          HttpStatus.SC_BAD_REQUEST,
          "Active/Active Replication cannot be enabled for store " + store.getName()
              + " since Native Replication is not enabled on it.",
          ErrorType.INVALID_CONFIG);
    }
  }

  /**
   * @see VeniceHelixAdmin#getStorageEngineOverheadRatio(String)
   */
  @Override
  public double getStorageEngineOverheadRatio(String clusterName) {
    return getVeniceHelixAdmin().getStorageEngineOverheadRatio(clusterName);
  }

  /**
   * @see VeniceHelixAdmin#getKeySchema(String, String)
   */
  @Override
  public SchemaEntry getKeySchema(String clusterName, String storeName) {
    return getVeniceHelixAdmin().getKeySchema(clusterName, storeName);
  }

  /**
   * @see VeniceHelixAdmin#getValueSchemas(String, String)
   */
  @Override
  public Collection<SchemaEntry> getValueSchemas(String clusterName, String storeName) {
    return getVeniceHelixAdmin().getValueSchemas(clusterName, storeName);
  }

  /**
   * @see VeniceHelixAdmin#getDerivedSchemas(String, String)
   */
  @Override
  public Collection<DerivedSchemaEntry> getDerivedSchemas(String clusterName, String storeName) {
    return getVeniceHelixAdmin().getDerivedSchemas(clusterName, storeName);
  }

  /**
   * @see VeniceHelixAdmin#getValueSchemaId(String, String, String)
   */
  @Override
  public int getValueSchemaId(String clusterName, String storeName, String valueSchemaStr) {
    return getVeniceHelixAdmin().getValueSchemaId(clusterName, storeName, valueSchemaStr);
  }

  /**
   * @see VeniceHelixAdmin#getDerivedSchemaId(String, String, String)
   */
  @Override
  public GeneratedSchemaID getDerivedSchemaId(String clusterName, String storeName, String schemaStr) {
    return getVeniceHelixAdmin().getDerivedSchemaId(clusterName, storeName, schemaStr);
  }

  /**
   * @see VeniceHelixAdmin#getValueSchema(String, String, int)
   */
  @Override
  public SchemaEntry getValueSchema(String clusterName, String storeName, int id) {
    return getVeniceHelixAdmin().getValueSchema(clusterName, storeName, id);
  }

  /**
   * Add a new value schema for the given store with all specified properties by sending a
   * {@link AdminMessageType#VALUE_SCHEMA_CREATION VALUE_SCHEMA_CREATION} admin message.
   * @return an <code>SchemaEntry</code> object composed of a schema and its corresponding id.
   */
  @Override
  public SchemaEntry addValueSchema(
      String clusterName,
      String storeName,
      String newValueSchemaStr,
      DirectionalSchemaCompatibilityType expectedCompatibilityType) {
    return parentSchemaOrchestrator
        .addValueSchema(clusterName, storeName, newValueSchemaStr, expectedCompatibilityType);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public SchemaEntry addSupersetSchema(
      String clusterName,
      String storeName,
      String valueSchemaStr,
      int valueSchemaId,
      String supersetSchemaStr,
      int supersetSchemaId) {
    throw new VeniceUnsupportedOperationException("addSupersetSchema");
  }

  @Override
  public SchemaEntry addValueSchema(
      String clusterName,
      String storeName,
      String newValueSchemaStr,
      int schemaId,
      DirectionalSchemaCompatibilityType expectedCompatibilityType) {
    return parentSchemaOrchestrator
        .addValueSchema(clusterName, storeName, newValueSchemaStr, schemaId, expectedCompatibilityType);
  }

  /**
   * Add a new superset schema for the given store with all specified properties by sending a
   * {@link AdminMessageType#DERIVED_SCHEMA_CREATION DERIVED_SCHEMA_CREATION} admin message.
   * @return an <code>DerivedSchemaEntry</code> object composed of a derived schema and its corresponding id.
   */
  @Override
  public DerivedSchemaEntry addDerivedSchema(
      String clusterName,
      String storeName,
      int valueSchemaId,
      String derivedSchemaStr) {
    return parentSchemaOrchestrator.addDerivedSchema(clusterName, storeName, valueSchemaId, derivedSchemaStr);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public DerivedSchemaEntry addDerivedSchema(
      String clusterName,
      String storeName,
      int valueSchemaId,
      int derivedSchemaId,
      String derivedSchemaStr) {
    throw new VeniceUnsupportedOperationException("addDerivedSchema");
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public DerivedSchemaEntry removeDerivedSchema(
      String clusterName,
      String storeName,
      int valueSchemaId,
      int derivedSchemaId) {
    throw new VeniceUnsupportedOperationException("removeDerivedSchema");
  }

  /**
   * @see VeniceHelixAdmin#getReplicationMetadataSchemas(String, String)
   */
  @Override
  public Collection<RmdSchemaEntry> getReplicationMetadataSchemas(String clusterName, String storeName) {
    return getVeniceHelixAdmin().getReplicationMetadataSchemas(clusterName, storeName);
  }

  /**
   * @see VeniceHelixAdmin#getReplicationMetadataSchema(String, String, int, int)
   */
  @Override
  public Optional<Schema> getReplicationMetadataSchema(
      String clusterName,
      String storeName,
      int valueSchemaID,
      int rmdVersionID) {
    return getVeniceHelixAdmin().getReplicationMetadataSchema(clusterName, storeName, valueSchemaID, rmdVersionID);
  }

  /**
   * Create a new <code>ReplicationMetadataSchemaEntry</code> object with the given properties and add it into schema
   * repository by sending {@link AdminMessageType#REPLICATION_METADATA_SCHEMA_CREATION REPLICATION_METADATA_SCHEMA_CREATION} admin message.
   */
  @Override
  public RmdSchemaEntry addReplicationMetadataSchema(
      String clusterName,
      String storeName,
      int valueSchemaId,
      int replicationMetadataVersionId,
      String replicationMetadataSchemaStr) {
    return parentSchemaOrchestrator.addReplicationMetadataSchema(
        clusterName,
        storeName,
        valueSchemaId,
        replicationMetadataVersionId,
        replicationMetadataSchemaStr);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public void validateAndMaybeRetrySystemStoreAutoCreation(
      String clusterName,
      String storeName,
      VeniceSystemStoreType veniceSystemStoreType) {
    throw new VeniceUnsupportedOperationException("validateAndMaybeRetrySystemStoreAutoCreation");
  }

  public void updateReplicationMetadataSchemaForAllValueSchema(String clusterName, String storeName) {
    parentSchemaOrchestrator.updateReplicationMetadataSchemaForAllValueSchema(clusterName, storeName);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public List<String> getStorageNodes(String clusterName) {
    throw new VeniceUnsupportedOperationException("getStorageNodes");
  }

  @Override
  public Map<String, Integer> getLiveStorageNodeCount(String clusterName) {
    getVeniceHelixAdmin().checkControllerLeadershipFor(clusterName);
    Map<String, Integer> counts = new HashMap<>();
    for (Map.Entry<String, ControllerClient> entry: getVeniceHelixAdmin().getControllerClientMap(clusterName)
        .entrySet()) {
      String fabric = entry.getKey();
      String errorMessage =
          "Failed to get live storage node count for cluster " + clusterName + " from fabric " + fabric;
      LiveStorageNodeCountResponse response;
      try {
        response = entry.getValue().getLiveStorageNodeCount();
      } catch (Exception e) {
        throw new VeniceException(errorMessage, e);
      }
      if (response == null || response.isError()) {
        throw new VeniceException(errorMessage + ": " + (response == null ? "null response" : response.getError()));
      }
      Map<String, Integer> fabricCounts = response.getLiveStorageNodeCountPerFabric();
      Integer count = fabricCounts == null ? null : fabricCounts.get(fabric);
      if (count == null || count < 0 || fabricCounts.size() != 1) {
        throw new VeniceException(errorMessage + ": invalid fabric counts: " + fabricCounts);
      }
      counts.put(fabric, count);
    }
    return counts;
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public Map<String, String> getStorageNodesStatus(String clusterName, boolean enableReplica) {
    throw new VeniceUnsupportedOperationException("getStorageNodesStatus");
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public void removeStorageNode(String clusterName, String instanceId) {
    throw new VeniceUnsupportedOperationException("removeStorageNode");
  }

  /**
   * Queries child clusters for status.
   * Of all responses, return highest of (in order) NOT_CREATED, NEW, STARTED, PROGRESS.
   * If all responses are COMPLETED, returns COMPLETED.
   * If any response is ERROR and all responses are terminal (COMPLETED or ERROR), returns ERROR
   * If any response is ERROR and any response is not terminal, returns PROGRESS
   * ARCHIVED is treated as NOT_CREATED
   *
   * If error in querying half or more of clusters, returns PROGRESS. (so that polling will continue)
   *
   * @param clusterName
   * @param kafkaTopic
   * @return
   */
  @Override
  public OfflinePushStatusInfo getOffLinePushStatus(String clusterName, String kafkaTopic) {
    Map<String, ControllerClient> controllerClients = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    return getOffLineJobStatus(clusterName, kafkaTopic, controllerClients);
  }

  /** Empty means all metadata repair targets are explicitly disabled, not that the push completed. */
  public Optional<OfflinePushStatusInfo> getMetaStoreRepairPushStatus(String clusterName, String kafkaTopic) {
    String metaName = Version.parseStoreFromKafkaTopicName(kafkaTopic);
    String regularName = VeniceSystemStoreType.META_STORE.extractRegularStoreName(metaName);
    Map<String, ControllerClient> clients = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    if (clients.isEmpty()) {
      Store regular = getStore(clusterName, regularName);
      if (regular != null && regular.isStoreMetaSystemStoreExplicitlyDisabled()) {
        return Optional.empty();
      }
      throw new VeniceException("No configured child matches metadata repair targets for " + metaName);
    }
    Map<String, ControllerClient> enabled = SystemStoreRegionUtils.getEnabledRegions(clusterName, metaName, clients);
    return enabled.isEmpty()
        ? Optional.empty()
        : Optional.of(
            aggregateOfflineJobStatus(
                clusterName,
                kafkaTopic,
                enabled,
                Optional.empty(),
                null,
                Collections.emptySet(),
                false));
  }

  /**
   * @see Admin#getOffLinePushStatus(String, String)
   */
  @Override
  public OfflinePushStatusInfo getOffLinePushStatus(
      String clusterName,
      String kafkaTopic,
      Optional<String> incrementalPushVersion,
      String region,
      String targetedRegions,
      boolean isTargetRegionPushWithDeferredSwap) {
    Map<String, ControllerClient> controllerClients = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    if (region != null) {
      if (!controllerClients.containsKey(region)) {
        throw new VeniceException("Region " + region + " does not exist in " + controllerClients.keySet());
      }
      JobStatusQueryResponse response = controllerClients.get(region).queryDetailedJobStatus(kafkaTopic, region);
      if (response.isError()) {
        throw new VeniceException(
            "Couldn't query " + region + " for job " + kafkaTopic + " status: " + response.getError());
      }
      ExecutionStatus status = ExecutionStatus.valueOf(response.getStatus());
      String statusDetails = response.getOptionalStatusDetails().orElse(null);
      OfflinePushStatusInfo offlinePushStatusInfo =
          new OfflinePushStatusInfo(status, response.getStatusUpdateTimestamp(), statusDetails);
      offlinePushStatusInfo.setUncompletedPartitions(response.getUncompletedPartitions());
      return offlinePushStatusInfo;
    }
    return getOffLineJobStatus(
        clusterName,
        kafkaTopic,
        controllerClients,
        incrementalPushVersion,
        targetedRegions,
        isTargetRegionPushWithDeferredSwap);
  }

  OfflinePushStatusInfo getOffLineJobStatus(
      String clusterName,
      String kafkaTopic,
      Map<String, ControllerClient> controllerClients) {
    return getOffLineJobStatus(clusterName, kafkaTopic, controllerClients, Optional.empty(), null, false);
  }

  /**
   * Querying child controllers for status in different regions and then aggregate them.
   * @param clusterName
   * @param kafkaTopic
   * @param controllerClients
   * @param incrementalPushVersion
   * @param targetedRegions
   * @return
   */
  private OfflinePushStatusInfo getOffLineJobStatus(
      String clusterName,
      String kafkaTopic,
      Map<String, ControllerClient> controllerClients,
      Optional<String> incrementalPushVersion,
      String targetedRegions,
      boolean isTargetRegionPushWithDeferredSwap) {
    String queriedStore = Version.parseStoreFromKafkaTopicName(kafkaTopic);
    Set<String> targetedRegionSet = parseRegionsFilterList(targetedRegions);
    boolean metadataStore = VeniceSystemStoreType.getSystemStoreType(queriedStore) == VeniceSystemStoreType.META_STORE;
    if (metadataStore && !targetedRegionSet.isEmpty() && !isTargetRegionPushWithDeferredSwap) {
      controllerClients = new HashMap<>(controllerClients);
      controllerClients.keySet().retainAll(targetedRegionSet);
    }
    if (metadataStore && controllerClients.isEmpty()) {
      throw new VeniceException("No configured child matches metadata completion targets: " + targetedRegionSet);
    }
    controllerClients = SystemStoreRegionUtils.getEnabledRegions(clusterName, queriedStore, controllerClients);
    if (metadataStore && controllerClients.isEmpty()) {
      return new OfflinePushStatusInfo(
          ExecutionStatus.ERROR,
          null,
          "Metadata system store is intentionally disabled in all requested child regions");
    }
    return aggregateOfflineJobStatus(
        clusterName,
        kafkaTopic,
        controllerClients,
        incrementalPushVersion,
        targetedRegions,
        targetedRegionSet,
        isTargetRegionPushWithDeferredSwap);
  }

  private OfflinePushStatusInfo aggregateOfflineJobStatus(
      String clusterName,
      String kafkaTopic,
      Map<String, ControllerClient> controllerClients,
      Optional<String> incrementalPushVersion,
      String targetedRegions,
      Set<String> targetedRegionSet,
      boolean isTargetRegionPushWithDeferredSwap) {
    Set<String> childRegions = controllerClients.keySet();
    Map<String, ExecutionStatus> statuses = new HashMap<>();
    Map<String, String> extraInfo = new HashMap<>();
    Map<String, String> extraDetails = new HashMap<>();
    Map<String, Long> extraInfoUpdateTimestamp = new HashMap<>();
    int numChildRegionsFailedToFetchStatus = 0;

    for (Map.Entry<String, ControllerClient> entry: controllerClients.entrySet()) {
      String region = entry.getKey();
      // if targetedRegions is present, and it is not a target region push with deferred swap, only query the targeted
      // regions
      // otherwise, query all regions
      if (!targetedRegionSet.isEmpty() && !targetedRegionSet.contains(region) && !isTargetRegionPushWithDeferredSwap) {
        continue;
      }
      ControllerClient controllerClient = entry.getValue();
      String leaderControllerUrl;
      try {
        leaderControllerUrl = controllerClient.getLeaderControllerUrl();
      } catch (VeniceException exception) {
        LOGGER.warn("Couldn't query {} for job status of {}", region, kafkaTopic, exception);
        statuses.put(region, ExecutionStatus.UNKNOWN);
        extraInfo.put(region, ExecutionStatus.UNKNOWN.toString());
        extraDetails.put(region, "Failed to get leader controller url " + exception.getMessage());
        continue;
      }
      JobStatusQueryResponse response = controllerClient.queryJobStatus(kafkaTopic, incrementalPushVersion);
      if (response.isError()) {
        numChildRegionsFailedToFetchStatus += 1;
        LOGGER.warn("Couldn't query {} for job {} status: {}", region, kafkaTopic, response.getError());
        statuses.put(region, ExecutionStatus.UNKNOWN);
        extraInfo.put(region, ExecutionStatus.UNKNOWN.toString());
        extraDetails.put(region, leaderControllerUrl + " " + response.getError());
      } else {
        ExecutionStatus status = ExecutionStatus.valueOf(response.getStatus());
        statuses.put(region, status);
        extraInfo.put(region, response.getStatus());
        if (response.getStatusUpdateTimestamp() != null) {
          extraInfoUpdateTimestamp.put(region, response.getStatusUpdateTimestamp());
        }
        Optional<String> statusDetails = response.getOptionalStatusDetails();
        statusDetails.ifPresent(s -> extraDetails.put(region, leaderControllerUrl + " " + s));
      }
    }

    StringBuilder currentReturnStatusDetails = new StringBuilder();

    ExecutionStatus currentReturnStatus = VersionLifecyclePolicy
        .getFinalReturnStatus(statuses, childRegions, numChildRegionsFailedToFetchStatus, currentReturnStatusDetails);

    String storeName = Version.parseStoreFromKafkaTopicName(kafkaTopic);
    int versionNum = Version.parseVersionFromKafkaTopicName(kafkaTopic);
    HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
    ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
    boolean metadataStore = VeniceSystemStoreType.getSystemStoreType(storeName) == VeniceSystemStoreType.META_STORE;
    String lockStoreName =
        metadataStore ? VeniceSystemStoreType.META_STORE.extractRegularStoreName(storeName) : storeName;
    try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreWriteLock(lockStoreName)) {
      Store parentStore = repository.getStore(storeName);
      if (parentStore == null) {
        throw new VeniceNoStoreException(storeName, clusterName);
      }
      Version version = parentStore.getVersion(versionNum);
      if (isTargetRegionPushWithDeferredSwap && parentStore.getVersionStatus(versionNum) == STARTED) {
        updateParentVersionStatusIfTerminal(targetedRegionSet, extraInfo, parentStore, repository, versionNum);
      }
      if (currentReturnStatus.isTerminal()) {
        LOGGER.info("Received terminal status: {} for topic: {}", currentReturnStatus, kafkaTopic);
        clearPushRetryCooldownAttemptIfSucceeded(clusterName, storeName, version, currentReturnStatus);

        // Do not truncate the parent version topic if it is a push w/ deferred swap to prevent concurrent pushes
        // Otherwise, truncate the parent version topic and update the version status
        boolean isDeferredSwap = version != null && version.isVersionSwapDeferred();
        if (!isDeferredSwap) {
          handleTerminalJobStatus(
              clusterName,
              kafkaTopic,
              incrementalPushVersion,
              targetedRegions,
              parentStore,
              version,
              versionNum,
              currentReturnStatus,
              currentReturnStatusDetails,
              repository);
        }

        if (isTargetRegionPushWithDeferredSwap) {
          VersionStatus versionStatus = getParentVersionStatus(parentStore, version, versionNum);
          boolean isVersionTerminal = TERMINAL_VERSION_SWAP_STATUSES.contains(versionStatus);
          if (isVersionTerminal) {
            LOGGER.info(
                "Truncating parent VT {} after push status {} and version status {}",
                kafkaTopic,
                currentReturnStatus.getRootStatus(),
                versionStatus);
            truncateTopicsOptionally(
                clusterName,
                kafkaTopic,
                incrementalPushVersion,
                currentReturnStatus,
                currentReturnStatusDetails);
          }
        }
      } else {
        // If the aggregate status is not terminal, but the parent version status is marked as KILLED (or the version
        // was deleted), we should mark the push job status as terminal (ERROR) as job was killed
        if (getParentVersionStatus(parentStore, version, versionNum) == KILLED) {
          LOGGER.info(
              "Marking execution status as ERROR for store {} because parent version {} is {}",
              storeName,
              versionNum,
              version == null ? "deleted" : "KILLED");
          return new OfflinePushStatusInfo(
              ExecutionStatus.ERROR,
              null,
              extraInfo,
              currentReturnStatusDetails.toString(),
              extraDetails,
              extraInfoUpdateTimestamp);
        }
      }
    }

    return new OfflinePushStatusInfo(
        currentReturnStatus,
        null,
        extraInfo,
        currentReturnStatusDetails.toString(),
        extraDetails,
        extraInfoUpdateTimestamp);
  }

  /**
   * Returns the status of the parent version. A version missing from the parent store was either deleted or not
   * created yet. A deleted version, whose number is not larger than the largest used version number, can never
   * complete, so it is reported as KILLED: a non-terminal aggregate status for it is reported as ERROR and pollers
   * stop, instead of the controller dereferencing a null version and returning HTTP 500. A version the push has not
   * created yet, e.g. one polled right after the push job started, is reported as NOT_CREATED, so its job status
   * stays non-terminal and pollers keep waiting for it.
   */
  private static VersionStatus getParentVersionStatus(Store parentStore, Version version, int versionNum) {
    if (version != null) {
      return version.getStatus();
    }
    return versionNum <= parentStore.getLargestUsedVersionNumber() ? KILLED : VersionStatus.NOT_CREATED;
  }

  /**
   * Checks if all target regions have reached a terminal status (COMPLETED or ERROR). If all regions are in a COMPLETED
   * state, mark the version status as PUSHED so the DeferredVersionSwapService can start monitoring the store to roll forward.
   * If amy region's push failed, mark the version status as ERROR so the DeferredVersionSwapService doesn't try to roll forward
   * @param targetRegions
   * @param regionToPushStatusInfo
   * @param parentStore
   * @param repository
   * @param versionNum
   */
  private void updateParentVersionStatusIfTerminal(
      Set<String> targetRegions,
      Map<String, String> regionToPushStatusInfo,
      Store parentStore,
      ReadWriteStoreRepository repository,
      int versionNum) {
    Set<String> completedRegions = new HashSet<>();
    Set<String> failedRegions = new HashSet<>();
    for (Map.Entry<String, String> entry: regionToPushStatusInfo.entrySet()) {
      String region = entry.getKey();
      String pushStatus = regionToPushStatusInfo.get(region);
      if (targetRegions.contains(region)) {
        if (pushStatus.equals(ExecutionStatus.COMPLETED.toString())) {
          completedRegions.add(region);
        } else if (pushStatus.equals(ExecutionStatus.ERROR.toString())) {
          failedRegions.add(region);
        }
      }
    }

    if (completedRegions.size() == targetRegions.size()) {
      parentStore.updateVersionStatus(versionNum, PUSHED);
      repository.updateStore(parentStore);
      LOGGER.info(
          "Updating parent store {} version {} status to {} for target region push w/ deferred swap",
          parentStore.getName(),
          versionNum,
          PUSHED);
    } else if (failedRegions.size() > 0) {
      parentStore.updateVersionStatus(versionNum, ERROR);
      repository.updateStore(parentStore);
      LOGGER.info(
          "Updating parent store {} version {} status to {} for target region push w/ deferred swap",
          parentStore.getName(),
          versionNum,
          ERROR);
    }
  }

  /**
   * For a job with a terminal status, the following tasks are performed:
   * 1. Truncate the parent topic so that we can start another push. Truncation happens if
   *    a. It is a hybrid store or regular push. (Hybrid store target push uses repush where isTargetRegionPush == false)
   *    b. If target region push w/o deferred swap is enabled and job to push data to all regions have reached terminal status
   *    c. If it is a target region push with deferred swap and a majority of regions have reached terminal status
   * 2. Update the parent version status to either ONLINE or PUSHED if currentReturnStatus is COMPLETED for non target region pushes w/ deferred swap.
   *    a. PUSHED is set if only the target region in a target region push is complete and serving traffic
   *    b. ONLINE is set if all regions have completed their push and are serving traffic
   * @param clusterName
   * @param kafkaTopic
   * @param incrementalPushVersion
   * @param targetedRegions
   * @param parentStore
   * @param version
   * @param currentReturnStatus
   * @param currentReturnStatusDetails
   * @param repository
   */
  private void handleTerminalJobStatus(
      String clusterName,
      String kafkaTopic,
      Optional<String> incrementalPushVersion,
      String targetedRegions,
      Store parentStore,
      Version version,
      int versionNum,
      ExecutionStatus currentReturnStatus,
      StringBuilder currentReturnStatusDetails,
      ReadWriteStoreRepository repository) {
    Version storeVersion = parentStore.getVersion(versionNum);
    boolean isPushCompleteInAllRegionsForTargetRegionPush =
        storeVersion != null && storeVersion.getStatus().equals(PUSHED);
    boolean isHybridStore = storeVersion != null && storeVersion.getHybridStoreConfig() != null;

    boolean isTargetRegionPush = !StringUtils.isEmpty(targetedRegions);

    if (!isTargetRegionPush // Push is complete for normal batchpush w/o target region push
        || isPushCompleteInAllRegionsForTargetRegionPush // Push is complete in all regions for a target region push w/o
                                                         // deferred swap
        || isHybridStore // Push is to a hybrid store
    ) {
      LOGGER.info("Truncating parent VT {} after push status {}", kafkaTopic, currentReturnStatus.getRootStatus());
      truncateTopicsOptionally(
          clusterName,
          kafkaTopic,
          incrementalPushVersion,
          currentReturnStatus,
          currentReturnStatusDetails);
    }

    // Update the parent version status for all pushes except for target region push w/ deferred swap as it's handled
    // separately
    // in DeferredVersionSwapService
    if (currentReturnStatus.equals(ExecutionStatus.COMPLETED)) {
      if (storeVersion != null && storeVersion.getStatus().equals(ONLINE)) {
        LOGGER.info("Parent store version {} status is already ONLINE, no need to update it.", kafkaTopic);
        return;
      }
      if (isTargetRegionPush && !isPushCompleteInAllRegionsForTargetRegionPush) {
        parentStore.updateVersionStatus(versionNum, PUSHED); // Push is complete in the target regions & only target
                                                             // regions are serving traffic
        repository.updateStore(parentStore);
        LOGGER.info("Updating parent store version {} status to {}", kafkaTopic, PUSHED);
      } else {
        parentStore.updateVersionStatus(versionNum, ONLINE); // Push is complete in all regions & is serving reads
        parentStore.setCurrentVersion(versionNum);
        repository.updateStore(parentStore);
        LOGGER.info("Updating parent store version {} status to {}", kafkaTopic, ONLINE);
      }
    }
  }

  /**
   * Based on the control configs and push information to decide whether to truncate the Kafka topic or not.
   * @param clusterName
   * @param kafkaTopic， the kafka topic in the parent region
   * @param incrementalPushVersion
   * @param currentReturnStatus
   * @param currentReturnStatusDetails
   */
  private void truncateTopicsOptionally(
      String clusterName,
      String kafkaTopic,
      Optional<String> incrementalPushVersion,
      ExecutionStatus currentReturnStatus,
      StringBuilder currentReturnStatusDetails) {
    // TODO: Set parent controller's version status based on currentReturnStatus
    // COMPLETED -> ONLINE
    // ERROR -> ERROR
    // TODO: remove this if statement since it was only for debugging purpose
    if (maxErroredTopicNumToKeep > 0 && currentReturnStatus.isError()) {
      currentReturnStatusDetails.append("Parent Kafka topic won't be truncated");
      LOGGER.info(
          "The errored kafka topic {} won't be truncated since it will be used to investigate some Kafka related issue",
          kafkaTopic);
    } else {
      /**
       * truncate the topic if either
       * 1. the store is not incremental push enabled and the push completed (no ERROR)
       * 2. this is a failed batch push
       * 3. the store is incremental push enabled and same incPushToRT and batch push finished
       * 4. it is a target region push with deferred swap (targetRegions != null and deferVersionSwap == true)
       */
      Store store = getVeniceHelixAdmin().getStore(clusterName, Version.parseStoreFromKafkaTopicName(kafkaTopic));
      boolean failedBatchPush = !incrementalPushVersion.isPresent() && currentReturnStatus.isError();
      Version version = store.getVersion(Version.parseVersionFromKafkaTopicName(kafkaTopic));

      boolean incPushEnabledBatchPushSuccess = !incrementalPushVersion.isPresent() && store.isIncrementalPushEnabled();
      boolean nonIncPushBatchSuccess = !store.isIncrementalPushEnabled() && !currentReturnStatus.isError();
      boolean isDeferredVersionSwap = version != null && version.isVersionSwapDeferred();
      boolean isTargetRegionPushWithDeferredSwap =
          isDeferredVersionSwap && !StringUtils.isEmpty(version.getTargetSwapRegion());

      if ((failedBatchPush || nonIncPushBatchSuccess && !isDeferredVersionSwap || incPushEnabledBatchPushSuccess
          || isTargetRegionPushWithDeferredSwap)
          && !getMultiClusterConfigs().getCommonConfig().disableParentTopicTruncationUponCompletion()) {
        if (version != null && version.getPushType().isStreamReprocessing()) {
          String streamReprocessingTopic = Version.composeStreamReprocessingTopic(store.getName(), version.getNumber());
          LOGGER.info("Truncating kafka topic: {} with job status: {}", streamReprocessingTopic, currentReturnStatus);
          truncateKafkaTopic(streamReprocessingTopic);
          currentReturnStatusDetails.append("Stream reprocessing topic truncated");
        }
      }
    }
  }

  /**
   * @see VeniceHelixAdmin#getKafkaBootstrapServers(boolean)
   */
  @Override
  public String getKafkaBootstrapServers(boolean isSSL) {
    return getVeniceHelixAdmin().getKafkaBootstrapServers(isSSL);
  }

  @Override
  public String getRegionName() {
    return getVeniceHelixAdmin().getRegionName();
  }

  /**
   * @see VeniceHelixAdmin#getPubSubBootstrapServersForRegion(String)
   */
  @Override
  public String getPubSubBootstrapServersForRegion(String sourceFabric) {
    return getVeniceHelixAdmin().getPubSubBootstrapServersForRegion(sourceFabric);
  }

  /**
   * @see VeniceHelixAdmin#getNativeReplicationSourceFabric(String, Store, Optional, Optional, String)
   */
  @Override
  public String getNativeReplicationSourceFabric(
      String clusterName,
      Store store,
      Optional<String> sourceGridFabric,
      Optional<String> emergencySourceRegion,
      String targetedRegions) {
    return getVeniceHelixAdmin()
        .getNativeReplicationSourceFabric(clusterName, store, sourceGridFabric, emergencySourceRegion, targetedRegions);
  }

  /**
   * @see VeniceHelixAdmin#isSSLEnabledForPush(String, String)
   */
  @Override
  public boolean isSSLEnabledForPush(String clusterName, String storeName) {
    return getVeniceHelixAdmin().isSSLEnabledForPush(clusterName, storeName);
  }

  /**
   * @see VeniceHelixAdmin#isSslToKafka()
   */
  @Override
  public boolean isSslToKafka() {
    return getVeniceHelixAdmin().isSslToKafka();
  }

  /**
   * @see VeniceHelixAdmin#getTopicManager()
   */
  @Override
  public TopicManager getTopicManager() {
    return getVeniceHelixAdmin().getTopicManager();
  }

  /**
   * @see VeniceHelixAdmin#getTopicManager(String)
   */
  @Override
  public TopicManager getTopicManager(String pubSubServerAddress) {
    return getVeniceHelixAdmin().getTopicManager(pubSubServerAddress);
  }

  @Override
  public InstanceRemovableStatuses getAggregatedHealthStatus(
      String cluster,
      List<String> instances,
      List<String> toBeStoppedInstances,
      boolean isSSLEnabled) {
    throw new VeniceUnsupportedOperationException("getAggregatedHealthStatus");
  }

  @Override
  public boolean isRTTopicDeletionPermittedByAllControllers(String clusterName, String rtTopicName) {
    String storeName = Version.parseStoreFromRealTimeTopic(rtTopicName);
    Optional<StoreConfig> storeConfig = getStoreConfigRepo().getStoreConfig(storeName);
    if (!storeConfig.isPresent() || !storeConfig.get().isDeleting()
        || !clusterName.equals(storeConfig.get().getCluster())) {
      return false;
    }
    // The store-cluster leader sets the deleting flag only after deletion preconditions pass, and truncates the RT
    // only after removing all versions. Store deletion waits for RT removal before dropping StoreConfig, so permit
    // cleanup while that tombstone exists, subject to the cross-fabric hybrid-version safety checks.
    return getVeniceHelixAdmin().isRTTopicDeletionPermittedByAllControllers(clusterName, rtTopicName);
  }

  /**
   * @see VeniceHelixAdmin#isLeaderControllerFor(String)
   */
  @Override
  public boolean isLeaderControllerFor(String clusterName) {
    return getVeniceHelixAdmin().isLeaderControllerFor(clusterName);
  }

  /**
   * @see Admin#calculateNumberOfPartitions(String, String)
   */
  @Override
  public int calculateNumberOfPartitions(String clusterName, String storeName) {
    return getVeniceHelixAdmin().calculateNumberOfPartitions(clusterName, storeName);
  }

  /**
   * @see VeniceHelixAdmin#getReplicationFactor(String, String)
   */
  @Override
  public int getReplicationFactor(String clusterName, String storeName) {
    return getVeniceHelixAdmin().getReplicationFactor(clusterName, storeName);
  }

  /**
   * @see VeniceHelixAdmin#getDatacenterCount(String)
   */
  @Override
  public int getDatacenterCount(String clusterName) {
    return getMultiClusterConfigs().getControllerConfig(clusterName).getChildDataCenterControllerUrlMap().size();
  }

  /**
   * @see VeniceHelixAdmin#getReplicas(String, String)
   */
  @Override
  public List<Replica> getReplicas(String clusterName, String kafkaTopic) {
    throw new VeniceException("getReplicas is not supported!");
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public List<Replica> getReplicasOfStorageNode(String clusterName, String instanceId) {
    throw new VeniceException("getReplicasOfStorageNode is not supported!");
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public NodeRemovableResult isInstanceRemovable(String clusterName, String instanceId, List<String> lockedNodes) {
    throw new VeniceException("isInstanceRemovable is not supported!");
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public Pair<NodeReplicasReadinessState, List<Replica>> nodeReplicaReadiness(String cluster, String helixNodeId) {
    throw new VeniceUnsupportedOperationException("nodeReplicaReadiness is not supported");
  }

  private StoreInfo getStoreInChildRegion(String regionName, String clusterName, String storeName) {
    ControllerClient childControllerClient = getFabricBuildoutControllerClient(clusterName, regionName);
    StoreResponse storeResponse = childControllerClient.getStore(storeName);
    if (storeResponse.isError()) {
      throw new VeniceException(
          "Error when getting store " + storeName + " from region " + regionName + ": " + storeResponse.getError());
    }
    return storeResponse.getStore();
  }

  private boolean whetherToCreateNewDataRecoveryVersion(
      String destFabric,
      String clusterName,
      StoreInfo destStore,
      int versionNumber) {
    /**
     * Creating a new data recovery version on the destination colo when satisfying:
     * 1. New version data recovery is only supported for batch-only store.
     * 2. For the existing destination data center, a new version is needed if
     *    2.1. srcVersionNumber equals to the current version in dest colo, as current version is serving read requests.
     *    2.2. srcVersionNumber is less than the current version in dest colo, because Venice normally assumes that a
     *         new version always have a larger version number than previous ones
     *         e.g. {@link StoreBackupVersionCleanupService#cleanupBackupVersion(Store, String)}.
     */
    return destStore.getHybridStoreConfig() == null && versionNumber <= destStore.getCurrentVersion()
        && multiClusterConfigs.getControllerConfig(clusterName).getChildDatacenters().contains(destFabric);
  }

  /**
   * @see Admin#initiateDataRecovery(String, String, int, String, String, boolean, Optional)
   */
  @Override
  public void initiateDataRecovery(
      String clusterName,
      String storeName,
      int version,
      String sourceFabric,
      String destinationFabric,
      boolean copyAllVersionConfigs,
      Optional<Version> ignored) {
    if (Objects.equals(sourceFabric, destinationFabric)) {
      throw new VeniceException(
          String.format(
              "Source ({}) and destination ({}) cannot be the same data center",
              sourceFabric,
              destinationFabric));
    }
    StoreInfo srcStore = getStoreInChildRegion(sourceFabric, clusterName, storeName);
    if (version == VERSION_ID_UNSET) {
      version = srcStore.getCurrentVersion();
    }
    Optional<Version> srcVersion = srcStore.getVersion(version);
    if (!srcVersion.isPresent()) {
      throw new VeniceException(
          "Version " + version + " does not exist in source fabric " + sourceFabric + " store " + storeName);
    }
    StoreInfo destStore = getStoreInChildRegion(destinationFabric, clusterName, storeName);
    if (whetherToCreateNewDataRecoveryVersion(destinationFabric, clusterName, destStore, version)) {
      getVeniceHelixAdmin().checkPreConditionForUpdateStoreMetadata(clusterName, storeName);
      HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
      try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreWriteLock(storeName)) {
        ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
        Store parentStore = repository.getStore(storeName);
        int newVersion = parentStore.peekNextVersionNumber();
        parentStore.setLargestUsedVersionNumber(newVersion);
        repository.updateStore(parentStore);
        LOGGER.info(
            "version {} is less or equal to in the current version of {} in {}. Copying data to a new version {}.",
            version,
            storeName,
            destinationFabric,
            newVersion);
        version = newVersion;
      }
    }
    ControllerClient destFabricChildControllerClient =
        getFabricBuildoutControllerClient(clusterName, destinationFabric);
    ControllerResponse destinationFabricResponse = destFabricChildControllerClient
        .dataRecovery(sourceFabric, destinationFabric, storeName, version, true, copyAllVersionConfigs, srcVersion);
    if (destinationFabricResponse.isError()) {
      throw new VeniceException(
          "Failed to initiate data recovery in destination fabric, error: " + destinationFabricResponse.getError());
    }
  }

  /**
   * @see Admin#prepareDataRecovery(String, String, int, String, String, Optional)
   */
  @Override
  public void prepareDataRecovery(
      String clusterName,
      String storeName,
      int version,
      String sourceFabric,
      String destinationFabric,
      Optional<Integer> ignored) {
    if (Objects.equals(sourceFabric, destinationFabric)) {
      throw new VeniceException(
          String.format(
              "Source (%s) and destination (%s) cannot be the same data center",
              sourceFabric,
              destinationFabric));
    }
    StoreInfo srcStore = getStoreInChildRegion(sourceFabric, clusterName, storeName);
    if (version == VERSION_ID_UNSET) {
      version = srcStore.getCurrentVersion();
    }
    StoreInfo destStore = getStoreInChildRegion(destinationFabric, clusterName, storeName);
    if (whetherToCreateNewDataRecoveryVersion(destinationFabric, clusterName, destStore, version)) {
      LOGGER.info("Skip cleanup for store: {}, version:{} in {}", storeName, version, destinationFabric);
      return;
    }
    int amplificationFactor = srcStore.getPartitionerConfig().getAmplificationFactor();
    ControllerClient destFabricChildControllerClient =
        getFabricBuildoutControllerClient(clusterName, destinationFabric);
    ControllerResponse destFabricResponse = destFabricChildControllerClient
        .prepareDataRecovery(sourceFabric, destinationFabric, storeName, version, Optional.of(amplificationFactor));
    if (destFabricResponse.isError()) {
      throw new VeniceException(
          "Error when preparing data recovery for store " + storeName + " in destination fabric " + destinationFabric
              + ": " + destFabricResponse.getError());
    }
  }

  /**
   * @see Admin#isStoreVersionReadyForDataRecovery(String, String, int, String, String, Optional)
   */
  @Override
  public Pair<Boolean, String> isStoreVersionReadyForDataRecovery(
      String clusterName,
      String storeName,
      int version,
      String sourceFabric,
      String destinationFabric,
      Optional<Integer> ignored) {
    try {
      ControllerClient srcFabricChildControllerClient = getFabricBuildoutControllerClient(clusterName, sourceFabric);
      ControllerClient destFabricChildControllerClient =
          getFabricBuildoutControllerClient(clusterName, destinationFabric);
      StoreInfo sourceStoreInfo = srcFabricChildControllerClient.getStore(storeName).getStore();
      int amplificationFactor = sourceStoreInfo.getPartitionerConfig().getAmplificationFactor();
      ReadyForDataRecoveryResponse destinationFabricResponse =
          destFabricChildControllerClient.isStoreVersionReadyForDataRecovery(
              sourceFabric,
              destinationFabric,
              storeName,
              version,
              Optional.of(amplificationFactor));
      return new Pair<>(destinationFabricResponse.isReady(), destinationFabricResponse.getReason());
    } catch (Exception e) {
      return new Pair<>(false, e.getMessage());
    }
  }

  /**
   * @see Admin#getLeaderController(String)
   */
  @Override
  public Instance getLeaderController(String clusterName) {
    return getVeniceHelixAdmin().getLeaderController(clusterName);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public void addInstanceToAllowlist(String clusterName, String helixNodeId) {
    throw new VeniceException("addInstanceToAllowlist is not supported!");
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public void removeInstanceFromAllowList(String clusterName, String helixNodeId) {
    throw new VeniceException("removeInstanceFromAllowList is not supported!");
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public Set<String> getAllowlist(String clusterName) {
    throw new VeniceException("getAllowlist is not supported!");
  }

  /**
   * @see Admin#killOfflinePush(String, String, boolean)
   */
  @Override
  public void killOfflinePush(String clusterName, String kafkaTopic, boolean isForcedKill) {
    String storeName = Version.parseStoreFromKafkaTopicName(kafkaTopic);
    if (getStore(clusterName, storeName) == null) {
      throw new VeniceNoStoreException(storeName, clusterName);
    }
    acquireAdminMessageLock(clusterName, storeName);
    try {
      getVeniceHelixAdmin().checkPreConditionForKillOfflinePush(clusterName, kafkaTopic);
      LOGGER.info("Killing offline push job for topic: {} in cluster: {}", kafkaTopic, clusterName);
      /**
       * When parent controller wants to keep some errored topics, this function won't remove topic,
       * but relying on the next push to clean up this topic if it hasn't been removed by {@link #getOffLineJobStatus}.
       *
       * The reason is that every errored push will call this function.
       */
      if (maxErroredTopicNumToKeep == 0) {
        PubSubTopic correspondingStreamReprocessingTopic =
            pubSubTopicRepository.getTopic(Version.composeStreamReprocessingTopicFromVersionTopic(kafkaTopic));
        if (getTopicManager().containsTopic(correspondingStreamReprocessingTopic)) {
          truncateKafkaTopic(correspondingStreamReprocessingTopic.getName());
        }
      }

      HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
      try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreWriteLock(storeName)) {
        ReadWriteStoreRepository repository = resources.getStoreMetadataRepository();
        Store parentStore = repository.getStore(storeName);
        int version = Version.parseVersionFromKafkaTopicName(kafkaTopic);
        if (ONLINE.equals(parentStore.getVersionStatus(version))) {
          // The version is already ONLINE (i.e. push completed successfully and the version was promoted before this
          // kill arrived). This can happen in targeted-region pushes: the child controller promotes the version to
          // ONLINE once the target region finishes, and the parent controller later sends a cleanup kill after all
          // colos report COMPLETED. Overwriting ONLINE → KILLED here would corrupt the version status metadata and
          // cause the VPJ to report KILLED even though the push fully succeeded.
          LOGGER.info(
              "Skipping KILLED status update for store {} version {} because it is already ONLINE."
                  + " This is expected for targeted-region pushes after all colos complete.",
              storeName,
              version);
        } else {
          parentStore.updateVersionStatus(version, VersionStatus.KILLED);
          repository.updateStore(parentStore);
          LOGGER.info("Updated store {} version {} status to KILLED", storeName, version);
        }
      }

      KillOfflinePushJob killJob = (KillOfflinePushJob) AdminMessageType.KILL_OFFLINE_PUSH_JOB.getNewInstance();
      killJob.clusterName = clusterName;
      killJob.kafkaTopic = kafkaTopic;
      AdminOperation message = new AdminOperation();
      message.operationType = AdminMessageType.KILL_OFFLINE_PUSH_JOB.getValue();
      message.payloadUnion = killJob;

      sendAdminMessageAndWaitForConsumed(clusterName, storeName, message);
    } finally {
      releaseAdminMessageLock(clusterName, storeName);
    }
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public StorageNodeStatus getStorageNodesStatus(String clusterName, String instanceId) {
    throw new VeniceUnsupportedOperationException("getStorageNodesStatus");
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public boolean isStorageNodeNewerOrEqualTo(String clusterName, String instanceId, StorageNodeStatus oldServerStatus) {
    throw new VeniceUnsupportedOperationException("isStorageNodeNewerOrEqualTo");
  }

  /**
   * @see Admin#setAdminConsumerService(String, AdminConsumerService)
   */
  @Override
  public void setAdminConsumerService(String clusterName, AdminConsumerService service) {
    getVeniceHelixAdmin().setAdminConsumerService(clusterName, service);
  }

  @Override
  public AdminConsumerService getAdminConsumerService(String clusterName) {
    return getVeniceHelixAdmin().getAdminConsumerService(clusterName);
  }

  /**
   * @see Admin#skipAdminMessage(String, String, boolean, long)
   */
  @Override
  public void skipAdminMessage(
      String clusterName,
      String typeIdAndBase64PositionBytes,
      boolean skipDIV,
      long executionId) {
    getVeniceHelixAdmin().skipAdminMessage(clusterName, typeIdAndBase64PositionBytes, skipDIV, executionId);
  }

  /**
   * @see Admin#getLastSucceedExecutionId(String)
   */
  @Override
  public Long getLastSucceedExecutionId(String clustername) {
    return getVeniceHelixAdmin().getLastSucceedExecutionId(clustername);
  }

  private Time getTimer() {
    return timer;
  }

  // Visible for testing
  void setTimer(Time timer) {
    this.timer = timer;
  }

  /**
   * @see Admin#getAdminCommandExecutionTracker(String)
   */
  @Override
  public Optional<AdminCommandExecutionTracker> getAdminCommandExecutionTracker(String clusterName) {
    if (adminCommandExecutionTrackers.containsKey(clusterName)) {
      return Optional.of(adminCommandExecutionTrackers.get(clusterName));
    } else {
      return Optional.empty();
    }
  }

  /**
   * Get AdminTopicMetadata from parent controller
   */
  @Override
  public AdminMetadata getAdminTopicMetadata(String clusterName, Optional<String> storeName) {
    return getVeniceHelixAdmin().getAdminTopicMetadata(clusterName, storeName);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public void updateAdminTopicMetadata(
      String clusterName,
      long executionId,
      Optional<String> storeName,
      Optional<PubSubPositionGrpcWireFormat> position,
      Optional<PubSubPositionGrpcWireFormat> upstreamPosition) {
    throw new VeniceUnsupportedOperationException("updateAdminTopicMetadata");
  }

  /**
   * Update AdminOperationProtocolVersion in metadata
   */
  @Override
  public void updateAdminOperationProtocolVersion(String clusterName, Long adminOperationProtocolVersion) {
    getVeniceHelixAdmin().updateAdminOperationProtocolVersion(clusterName, adminOperationProtocolVersion);
  }

  @Override
  public Map<String, Long> getAdminOperationVersionFromControllers(String clusterName) {
    return getVeniceHelixAdmin().getAdminOperationVersionFromControllers(clusterName);
  }

  @Override
  public long getLocalAdminOperationProtocolVersion() {
    return getVeniceHelixAdmin().getLocalAdminOperationProtocolVersion();
  }

  @Override
  public String getControllerName() {
    return getVeniceHelixAdmin().getControllerName();
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public RoutersClusterConfig getRoutersClusterConfig(String clusterName) {
    throw new VeniceUnsupportedOperationException("getRoutersClusterConfig");
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public void updateRoutersClusterConfig(
      String clusterName,
      Optional<Boolean> isThrottlingEnable,
      Optional<Boolean> isQuotaRebalancedEnable,
      Optional<Boolean> isMaxCapacityProtectionEnabled,
      Optional<Integer> expectedRouterCount) {
    throw new VeniceUnsupportedOperationException("updateRoutersClusterConfig");
  }

  /**
   * @return all push-strategies defined in the ZK path {@link MigrationPushStrategyZKAccessor#MIGRATION_PUSH_STRATEGY_PATH}
   */
  @Override
  public Map<String, String> getAllStorePushStrategyForMigration() {
    return pushStrategyZKAccessor.getAllPushStrategies();
  }

  /**
   * Set a push-strategy in the ZK path {@link MigrationPushStrategyZKAccessor#MIGRATION_PUSH_STRATEGY_PATH}.
   */
  @Override
  public void setStorePushStrategyForMigration(String voldemortStoreName, String strategy) {
    pushStrategyZKAccessor.setPushStrategy(voldemortStoreName, strategy);
  }

  /**
   * @see Admin#discoverCluster(String)
   */
  @Override
  public String discoverCluster(String storeName) {
    return getVeniceHelixAdmin().discoverCluster(storeName);
  }

  /**
   * @see Admin#getRouterD2Service(String)
   */
  @Override
  public String getRouterD2Service(String clusterName) {
    return getVeniceHelixAdmin().getRouterD2Service(clusterName);
  }

  /**
   * @see Admin#getServerD2Service(String)
   */
  @Override
  public String getServerD2Service(String clusterName) {
    return getVeniceHelixAdmin().getServerD2Service(clusterName);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public Map<String, String> findAllBootstrappingVersions(String clusterName) {
    throw new VeniceUnsupportedOperationException("findAllBootstrappingVersions");
  }

  /**
   * @return a <code>VeniceWriterFactory</code> object used by the Venice controller to create the venice writer.
   */
  @Override
  public VeniceWriterFactory getVeniceWriterFactory() {
    return getVeniceHelixAdmin().getVeniceWriterFactory();
  }

  @Override
  public VeniceProperties getPubSubSSLProperties(String pubSubBrokerAddress) {
    return getVeniceHelixAdmin().getPubSubSSLProperties(pubSubBrokerAddress);
  }

  /**
   * @see Admin#stop(String)
   */
  @Override
  public synchronized void stop(String clusterName) {
    getVeniceHelixAdmin().stop(clusterName);
    // Close the admin producer for this cluster
    VeniceWriter<byte[], byte[], byte[]> veniceWriter = veniceWriterMap.get(clusterName);
    if (veniceWriter != null) {
      veniceWriter.close();
    }
    asyncSetupEnabledMap.put(clusterName, false);
  }

  /**
   * @see Admin#stopVeniceController()
   */
  @Override
  public void stopVeniceController() {
    getVeniceHelixAdmin().stopVeniceController();
  }

  /**
   * Cause {@link VeniceParentHelixAdmin} and its associated services to stop executing.
   */
  @Override
  public synchronized void close() {
    veniceWriterMap.keySet().forEach(this::stop);
    if (degradedModeRecoveryService != null) {
      degradedModeRecoveryService.close();
    }

    getVeniceHelixAdmin().close();
    terminalStateTopicChecker.close();
    if (systemStoreAclSynchronizationTask != null) {
      systemStoreAclSynchronizationTask.close();
    }
    topicCheckerExecutor.shutdownNow();
    asyncSetupExecutor.shutdownNow();
    if (systemStoreAclSynchronizationExecutor != null) {
      systemStoreAclSynchronizationExecutor.shutdownNow();
    }
    try {
      topicCheckerExecutor.awaitTermination(30, TimeUnit.SECONDS);
      asyncSetupExecutor.awaitTermination(30, TimeUnit.SECONDS);
      if (systemStoreAclSynchronizationExecutor != null) {
        systemStoreAclSynchronizationExecutor.awaitTermination(30, TimeUnit.SECONDS);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    // The fabric controller client maps are owned and closed by the shared FabricControllerClientProvider in
    // VeniceHelixAdmin, so there is nothing to close here.
  }

  /**
   * @see VeniceHelixAdmin#isLeaderControllerOfControllerCluster()
   */
  @Override
  public boolean isLeaderControllerOfControllerCluster() {
    return getVeniceHelixAdmin().isLeaderControllerOfControllerCluster();
  }

  /**
   * @see VeniceHelixAdmin#isTopicTruncated(String)
   */
  @Override
  public boolean isTopicTruncated(String kafkaTopicName) {
    return getVeniceHelixAdmin().isTopicTruncated(kafkaTopicName);
  }

  /**
   * @see VeniceHelixAdmin#isTopicTruncatedBasedOnRetention(long)
   */
  @Override
  public boolean isTopicTruncatedBasedOnRetention(long retention) {
    return getVeniceHelixAdmin().isTopicTruncatedBasedOnRetention(retention);
  }

  @Override
  public boolean isTopicTruncatedBasedOnRetention(String kafkaTopicName, long retentionTime) {
    return getVeniceHelixAdmin().isTopicTruncatedBasedOnRetention(kafkaTopicName, retentionTime);
  }

  /**
   * @see VeniceHelixAdmin#getMinNumberOfUnusedKafkaTopicsToPreserve()
   */
  @Override
  public int getMinNumberOfUnusedKafkaTopicsToPreserve() {
    return getVeniceHelixAdmin().getMinNumberOfUnusedKafkaTopicsToPreserve();
  }

  /**
   * @see VeniceHelixAdmin#truncateKafkaTopic(String)
   */
  @Override
  public boolean truncateKafkaTopic(String kafkaTopicName) {
    return getVeniceHelixAdmin().truncateKafkaTopic(kafkaTopicName);
  }

  /**
   * @see Admin#truncateKafkaTopic(String, long)
   */
  @Override
  public boolean truncateKafkaTopic(String kafkaTopicName, long retentionTime) {
    return getVeniceHelixAdmin().truncateKafkaTopic(kafkaTopicName, retentionTime);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public boolean isResourceStillAlive(String resourceName) {
    throw new VeniceException("VeniceParentHelixAdmin#isResourceStillAlive is not supported!");
  }

  // Used by test only.
  void setOfflinePushAccessor(ParentHelixOfflinePushAccessor offlinePushAccessor) {
    this.offlinePushAccessor = offlinePushAccessor;
  }

  /**
   * @see Admin#updateClusterDiscovery(String, String, String, String)
   */
  @Override
  public void updateClusterDiscovery(String storeName, String oldCluster, String newCluster, String initiatingCluster) {
    getVeniceHelixAdmin().updateClusterDiscovery(storeName, oldCluster, newCluster, initiatingCluster);
  }

  /**
   * @see VeniceHelixAdmin#sendPushJobDetails(PushJobStatusRecordKey, PushJobDetails)
   */
  @Override
  public void sendPushJobDetails(PushJobStatusRecordKey key, PushJobDetails value) {
    getVeniceHelixAdmin().sendPushJobDetails(key, value);
  }

  /**
   * @see VeniceHelixAdmin#getPushJobDetails(PushJobStatusRecordKey)
   */
  @Override
  public PushJobDetails getPushJobDetails(PushJobStatusRecordKey key) {
    return getVeniceHelixAdmin().getPushJobDetails(key);
  }

  /**
   * @see VeniceHelixAdmin#getBatchJobHeartbeatValue(BatchJobHeartbeatKey)
   */
  @Override
  public BatchJobHeartbeatValue getBatchJobHeartbeatValue(BatchJobHeartbeatKey batchJobHeartbeatKey) {
    return getVeniceHelixAdmin().getBatchJobHeartbeatValue(batchJobHeartbeatKey);
  }

  /**
   * @see VeniceHelixAdmin#writeEndOfPush(String, String, int, boolean)
   */
  @Override
  public void writeEndOfPush(String clusterName, String storeName, int versionNumber, boolean alsoWriteStartOfPush) {
    if (VeniceSystemStoreType.getSystemStoreType(storeName) != VeniceSystemStoreType.META_STORE) {
      getVeniceHelixAdmin().writeEndOfPush(clusterName, storeName, versionNumber, alsoWriteStartOfPush);
      return;
    }
    writeEndOfPush(clusterName, storeName, versionNumber, alsoWriteStartOfPush, Collections.emptyMap());
  }

  @Override
  public void writeEndOfPush(
      String clusterName,
      String storeName,
      int versionNumber,
      boolean alsoWriteStartOfPush,
      Map<Integer, Long> partitionRecordCounts) {
    boolean metadataStore = VeniceSystemStoreType.getSystemStoreType(storeName) == VeniceSystemStoreType.META_STORE;
    if (metadataStore) {
      acquireAdminMessageLock(clusterName, storeName);
    }
    try {
      if (metadataStore) {
        checkMetaSystemStoreNotExplicitlyDisabled(clusterName, storeName);
        Store metadata = getStore(clusterName, storeName);
        Version version = metadata == null ? null : metadata.getVersion(versionNumber);
        if (version == null) {
          throw new VeniceException(
              "Metadata version is unavailable for end-of-push: " + storeName + "/" + versionNumber);
        }
        checkMetaSystemStoreVersionSource(clusterName, storeName, version);
      }
      getVeniceHelixAdmin()
          .writeEndOfPush(clusterName, storeName, versionNumber, alsoWriteStartOfPush, partitionRecordCounts);
    } finally {
      if (metadataStore) {
        releaseAdminMessageLock(clusterName, storeName);
      }
    }
  }

  @Override
  public boolean whetherEnableBatchPushFromAdmin(String clusterName, String storeName) {
    /**
     * Batch push to Parent Cluster is always enabled.
     */
    return true;
  }

  /** Check the immutable push source before writing SOP/EOP to it. */
  private void checkMetaSystemStoreVersionSource(String clusterName, String storeName, Version version) {
    String sourceRegion = version.getNativeReplicationSourceFabric();
    ControllerClient source = getVeniceHelixAdmin().getControllerClientMap(clusterName).get(sourceRegion);
    if (source == null) {
      throw new VeniceException("Unknown metadata push source region: " + sourceRegion);
    }
    Map<String, ControllerClient> sourceClient = Collections.singletonMap(sourceRegion, source);
    if (getEnabledMetadataSourcesAfterAdminOperations(clusterName, storeName, sourceClient, Optional.of(sourceRegion))
        .isEmpty()) {
      throw new MetaSystemStoreDisabledException(storeName);
    }
  }

  /**
   * @see VeniceHelixAdmin#isStoreMigrationAllowed(String)
   */
  @Override
  public boolean isStoreMigrationAllowed(String clusterName) {
    return getVeniceHelixAdmin().isStoreMigrationAllowed(clusterName);
  }

  /**
   * Migrate a store from its source cluster to a new destination cluster by sending a
   * {@link AdminMessageType#MIGRATE_STORE MIGRATE_STORE} admin message.
   *
   */
  @Override
  public void migrateStore(String srcClusterName, String destClusterName, String storeName) {
    if (srcClusterName.equals(destClusterName)) {
      throw new VeniceException("Source cluster and destination cluster cannot be the same!");
    }

    StoreMigrationHelper.validateEncryptionClusterMigration(
        getControllerConfig(srcClusterName).isEncryptionCluster(),
        getControllerConfig(destClusterName).isEncryptionCluster(),
        srcClusterName,
        destClusterName,
        storeName);

    MigrateStore migrateStore = (MigrateStore) AdminMessageType.MIGRATE_STORE.getNewInstance();
    migrateStore.srcClusterName = srcClusterName;
    migrateStore.destClusterName = destClusterName;
    migrateStore.storeName = storeName;

    // Set src store migration flag
    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setStoreMigration(true);
    this.updateStore(srcClusterName, storeName, params);

    // Update migration src and dest cluster in storeConfig
    getVeniceHelixAdmin().setStoreConfigForMigration(storeName, srcClusterName, destClusterName);

    // Trigger store migration operation
    AdminOperation message = new AdminOperation();
    message.operationType = AdminMessageType.MIGRATE_STORE.getValue();
    message.payloadUnion = migrateStore;
    sendAdminMessageAndWaitForConsumed(srcClusterName, storeName, message);
  }

  /**
   * @see VeniceHelixAdmin#updateClusterDiscovery(String, String, String, String)
   */
  @Override
  public void completeMigration(String srcClusterName, String destClusterName, String storeName) {
    getVeniceHelixAdmin().updateClusterDiscovery(storeName, srcClusterName, destClusterName, srcClusterName);
  }

  /**
   * Abort store migration by sending a {@link AdminMessageType#ABORT_MIGRATION ABORT_MIGRATION} admin message.
   */
  @Override
  public void abortMigration(String srcClusterName, String destClusterName, String storeName) {
    if (srcClusterName.equals(destClusterName)) {
      throw new VeniceException("Source cluster and destination cluster cannot be the same!");
    }

    AbortMigration abortMigration = (AbortMigration) AdminMessageType.ABORT_MIGRATION.getNewInstance();
    abortMigration.srcClusterName = srcClusterName;
    abortMigration.destClusterName = destClusterName;
    abortMigration.storeName = storeName;

    // Trigger store migration operation
    AdminOperation message = new AdminOperation();
    message.operationType = AdminMessageType.ABORT_MIGRATION.getValue();
    message.payloadUnion = abortMigration;
    sendAdminMessageAndWaitForConsumed(srcClusterName, storeName, message);
  }

  @Override
  public StoreMetaValue getMetaStoreValue(StoreMetaKey metaKey, String storeName) {
    throw new VeniceException("Not implemented in parent");
  }

  public ETLStoreConfigRecord mergeNewSettingIntoOldETLStoreConfig(Store store, UpdateStoreQueryParams params) {
    Optional<Boolean> regularVersionETLEnabled = params.getRegularVersionETLEnabled();
    Optional<Boolean> futureVersionETLEnabled = params.getFutureVersionETLEnabled();
    Optional<String> etledUserProxyAccount = params.getETLedProxyUserAccount();
    Optional<VeniceETLStrategy> etlStrategy = params.getETLStrategy();
    Optional<List<String>> etlActiveFabrics = params.getEtlActiveFabrics();
    ETLStoreConfig etlStoreConfig = store.getEtlStoreConfig();
    /**
     * If etl enabled is true (either current version or future version), then account name must be specified in the command
     * and it's not empty, or the store metadata already contains a non-empty account name.
     */
    if (regularVersionETLEnabled.orElse(false) || futureVersionETLEnabled.orElse(false)) {
      if ((!etledUserProxyAccount.isPresent() || etledUserProxyAccount.get().isEmpty())
          && (etlStoreConfig.getEtledUserProxyAccount() == null
              || etlStoreConfig.getEtledUserProxyAccount().isEmpty())) {
        throw new VeniceException("Cannot enable ETL for this store because etled user proxy account is not set");
      }
    }
    if (etlActiveFabrics.isPresent() && etlActiveFabrics.get().isEmpty()) {
      throw new VeniceException(
          "etlActiveFabrics cannot be set to an empty list. To enable ETL in every fabric, omit the "
              + "parameter. To disable ETL across all fabrics, set regularVersionETLEnabled and "
              + "futureVersionETLEnabled to false instead.");
    }
    ETLStoreConfigRecord etlStoreConfigRecord = new ETLStoreConfigRecord();
    etlStoreConfigRecord.etledUserProxyAccount =
        etledUserProxyAccount.orElseGet(etlStoreConfig::getEtledUserProxyAccount);
    etlStoreConfigRecord.regularVersionETLEnabled =
        regularVersionETLEnabled.orElseGet(etlStoreConfig::isRegularVersionETLEnabled);
    etlStoreConfigRecord.futureVersionETLEnabled =
        futureVersionETLEnabled.orElseGet(etlStoreConfig::isFutureVersionETLEnabled);
    etlStoreConfigRecord.etlStrategy = etlStrategy.orElseGet(etlStoreConfig::getETLStrategy).getValue();
    List<String> resolvedFabrics = etlActiveFabrics.orElseGet(etlStoreConfig::getEtlActiveFabrics);
    etlStoreConfigRecord.etlActiveFabrics = resolvedFabrics != null ? new ArrayList<>(resolvedFabrics) : null;
    // The initial onboarding values are nullable, so an explicit clear (null) has to replace the current value.
    etlStoreConfigRecord.initialSlaTier =
        params.isEtlInitialSlaTierSpecified() ? params.getEtlInitialSlaTier() : etlStoreConfig.getInitialSlaTier();
    List<String> initialGrantAclUsers = params.isEtlInitialGrantAclUsersSpecified()
        ? params.getEtlInitialGrantAclUsers()
        : etlStoreConfig.getInitialGrantAclUsers();
    etlStoreConfigRecord.initialGrantAclUsers =
        initialGrantAclUsers != null ? new ArrayList<>(initialGrantAclUsers) : null;
    etlStoreConfigRecord.initialWorkloadType = params.isEtlInitialWorkloadTypeSpecified()
        ? params.getEtlInitialWorkloadType()
        : etlStoreConfig.getInitialWorkloadType();
    return etlStoreConfigRecord;
  }

  /**
   * This parses the input accessPermission string to create ACL's and provision them using the authorizerService interface.
   *
   * The json interface to acl API always accepts a list of "principal" which are "ALLOWED" to perform "method"
   * "read" or "write" on the "resource". We assume a failclose implementation here where only explicitly listed
   * "principals" are "ALLOWED" to perform "method" on "resource".
   * So we always pass acls with "ALLOW" permission to underlying implementation.
   *
   * @param storeName store being provisioned.
   * @param accessPermissions json string respresenting the accesspermissions.
   * @param enabledVeniceSystemStores list of enabled Venice system stores for the given store.
   */
  private void provisionAclsForStore(
      String storeName,
      Optional<String> accessPermissions,
      List<VeniceSystemStoreType> enabledVeniceSystemStores) {
    // provision the ACL's needed to read/write venice store and kafka topic
    if (authorizerService.isPresent() && accessPermissions.isPresent()) {
      Resource resource = new Resource(storeName);
      Iterator<JsonNode> readPermissions = null;
      Iterator<JsonNode> writePermissions = null;
      ObjectMapper mapper = ObjectMapperFactory.getInstance();
      try {
        JsonNode root = mapper.readTree(accessPermissions.get());
        JsonNode perms = root.path("AccessPermissions");
        if (perms.has("Read")) {
          readPermissions = perms.path("Read").elements();
        }
        if (perms.has("Write")) {
          writePermissions = perms.path("Write").elements();
        }
      } catch (Exception e) {
        LOGGER.error("ACLProvisioning: invalid accessPermission schema for store: {}", storeName, e);
        throw new VeniceException(e);
      }

      try {
        AclBinding aclBinding = new AclBinding(resource);
        if (readPermissions != null) {
          while (readPermissions.hasNext()) {
            String readPerm = readPermissions.next().textValue();
            Principal principal = new Principal(readPerm);
            AceEntry readAceEntry = new AceEntry(principal, Method.Read, Permission.ALLOW);
            aclBinding.addAceEntry(readAceEntry);
          }
        }
        if (writePermissions != null) {
          while (writePermissions.hasNext()) {
            String writePerm = writePermissions.next().textValue();
            Principal principal = new Principal(writePerm);
            AceEntry writeAceEntry = new AceEntry(principal, Method.Write, Permission.ALLOW);
            aclBinding.addAceEntry(writeAceEntry);
          }
        }
        authorizerService.get().setAcls(aclBinding);
        // Provision the ACL's needed to read/write corresponding venice system stores if any are specified.
        for (VeniceSystemStoreType veniceSystemStoreType: enabledVeniceSystemStores) {
          AclBinding systemStoreAclBinding = veniceSystemStoreType.generateSystemStoreAclBinding(aclBinding);
          authorizerService.get().setAcls(systemStoreAclBinding);
        }
      } catch (Exception e) {
        LOGGER.error("ACLProvisioning: failure when setting ACL's for store: {}", storeName, e);
        throw new VeniceException(e);
      }
    }
  }

  /**
   * This fetches currently provisioned ACL's using authorizerService interface and converts them to output json.
   *
   * The json interface to acl API always return a list of "principal" which are "ALLOWED" to perform "method"
   * "read" or "write" on the "resource". We assume a failclose implementation here where only explicitly listed
   * "principals" are "ALLOWED" to perform "method" on "resource"
   * So even if the underlying implementation return "DENY" acls, filter them out here.
   *
   * @param storeName store name
   * @return a json string represnting currently provisioned ACL's or empty string if co ACL's are present currently.
   */
  private String fetchAclsForStore(String storeName) {
    String result = "";
    try {
      Resource resource = new Resource(storeName);
      AclBinding aclBinding = authorizerService.get().describeAcls(resource);
      if (aclBinding == null) {
        LOGGER.error("ACLProvisioning: null ACL returned for store: {}", storeName);
        return result;
      }

      // return empty string in case there is no ACL's present currently.
      if (aclBinding.countAceEntries() == 0) {
        return "";
      }

      JsonNodeFactory factory = JsonNodeFactory.instance;
      ObjectMapper mapper = ObjectMapperFactory.getInstance();
      ObjectNode root = factory.objectNode();
      ObjectNode perms = factory.objectNode();
      ArrayNode readP = factory.arrayNode();
      ArrayNode writeP = factory.arrayNode();
      for (AceEntry aceEntry: aclBinding.getAceEntries()) {
        if (aceEntry.getPermission() != Permission.ALLOW) {
          continue;
        }
        if (aceEntry.getMethod() == Method.Read) {
          readP.add(aceEntry.getPrincipal().getName());
        } else if (aceEntry.getMethod() == Method.Write) {
          writeP.add(aceEntry.getPrincipal().getName());
        }
      }
      perms.replace("Read", readP);
      perms.replace("Write", writeP);
      root.replace("AccessPermissions", perms);
      result = mapper.writeValueAsString(root);
      return result;
    } catch (Exception e) {
      LOGGER.error("ACLProvisioning: failure in getting ACL's for store: {}", storeName, e);
      throw new VeniceException(e);
    }
  }

  /**
   * @see Admin#updateAclForStore(String, String, String)
   */
  @Override
  public void updateAclForStore(String clusterName, String storeName, String accessPermissions) {
    HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
    try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreWriteLock(storeName)) {
      LOGGER.info("ACLProvisioning: UpdateAcl for store: {} in cluster: {}", storeName, clusterName);
      if (!authorizerService.isPresent()) {
        throw new VeniceUnsupportedOperationException("updateAclForStore is not supported yet!");
      }
      Store store = getVeniceHelixAdmin().checkPreConditionForAclOp(clusterName, storeName);
      provisionAclsForStore(
          storeName,
          Optional.of(accessPermissions),
          VeniceSystemStoreType.getEnabledSystemStoreTypes(store));
    }
  }

  /**
   * Set the AceEntries in provided AclBinding object to be the current set of ACL's for the resource.
   */
  public void updateSystemStoreAclForStore(
      String clusterName,
      String regularStoreName,
      AclBinding systemStoreAclBinding) {
    HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
    try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreWriteLock(regularStoreName)) {
      if (!authorizerService.isPresent()) {
        throw new VeniceUnsupportedOperationException("updateAclForStore is not supported yet!");
      }
      getVeniceHelixAdmin().checkPreConditionForAclOp(clusterName, regularStoreName);
      authorizerService.get().setAcls(systemStoreAclBinding);
    }
  }

  /**
   * @see Admin#getAclForStore(String, String)
   */
  @Override
  public String getAclForStore(String clusterName, String storeName) {
    HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
    try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreReadLock(storeName)) {
      LOGGER.info("ACLProvisioning: GetAcl for store: {} in cluster: {}", storeName, clusterName);
      if (!authorizerService.isPresent()) {
        throw new VeniceUnsupportedOperationException("getAclForStore is not supported yet!");
      }
      getVeniceHelixAdmin().checkPreConditionForAclOp(clusterName, storeName);
      String accessPerms = fetchAclsForStore(storeName);
      return accessPerms;
    }
  }

  /**
   * @see Admin#deleteAclForStore(String, String)
   */
  @Override
  public void deleteAclForStore(String clusterName, String storeName) {
    HelixVeniceClusterResources resources = getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName);
    try (AutoCloseableLock ignore = resources.getClusterLockManager().createStoreWriteLock(storeName)) {
      LOGGER.info("ACLProvisioning: DeleteAcl for store: {} in cluster: {}", storeName, clusterName);
      if (!authorizerService.isPresent()) {
        throw new VeniceUnsupportedOperationException("deleteAclForStore is not supported yet!");
      }
      getVeniceHelixAdmin().cleanupAclsForStore(
          getVeniceHelixAdmin().checkPreConditionForAclOp(clusterName, storeName),
          storeName,
          clusterName);
    }
  }

  /**
   * This function will iterate over all of Helix Parent Admin's child controllers,
   * in order to ask about stale stores.
   */
  @Override
  public Map<String, StoreDataAudit> getClusterStaleStores(String clusterName) {
    Map<String, StoreDataAudit> dataMap = new HashMap<>();
    Map<String, StoreDataAudit> retMap = new HashMap<>();
    try {
      Map<String, ControllerClient> childControllers = getVeniceHelixAdmin().getControllerClientMap(clusterName);

      // iterate through child controllers
      for (Map.Entry<String, ControllerClient> controller: childControllers.entrySet()) {
        MultiStoreInfoResponse response = controller.getValue().getClusterStores(clusterName); // get all stores from
                                                                                               // child
        response.getStoreInfoList().forEach((storeInfo) -> {
          dataMap.putIfAbsent(storeInfo.getName(), new StoreDataAudit());
          dataMap.get(storeInfo.getName()).setStoreName(storeInfo.getName());
          dataMap.get(storeInfo.getName()).insert(controller.getKey(), storeInfo); // StoreDataAudit.insert manages
                                                                                   // version, and healthy/stale region
                                                                                   // delineation
        });
      }
      // filter out
      for (Map.Entry<String, StoreDataAudit> store: dataMap.entrySet()) {
        StoreDataAudit audit = store.getValue();
        Optional<String> currentPushJobTopic =
            getTopicForCurrentPushJob(clusterName, store.getValue().getStoreName(), false, false);
        if (!audit.getStaleRegions().isEmpty() && !currentPushJobTopic.isPresent()) {
          retMap.put(store.getKey(), audit);
        }
      }
    } catch (Exception e) {
      throw new VeniceException("Something went wrong trying to fetch stale stores.", e);
    }
    return retMap;
  }

  /**
   * see {@link Admin#getStoresForCompaction}
   */
  @Override
  public List<StoreInfo> getStoresForCompaction(String clusterName) {
    return veniceHelixAdmin.getStoresForCompaction(clusterName);
  }

  /**
   * This is the entry/exit common point for manual and scheduled repush codepaths.
   * This being the common point allows streamlined logging for the repushStore endpoint.
   *
   * This function triggers repush store downstream.
   * see {@link Admin#repushStore}
   */
  @Override
  public RepushJobResponse repushStore(RepushJobRequest repushJobRequest) throws Exception {
    // TODO:
    // Repush implementation today with no parameter adjustments does a repush to all colo's. There's some discussion
    // about if this should instead be federated out and if this should be done in parent at all. Considering today
    // we don't offer parameter adjustments to the compaction call, it makes sense to have the parent controller
    // be able to invoke an 'all colo's now push' style of repush, and child colos do single region pushes.
    // But when that day comes that we implement that kind of behavior dichotomy, we should code here that either honors
    // what's been passed in (parent getting a request for a repush in a child colo should forward that along) OR the
    // parent should just abort the request and return an error.
    return veniceHelixAdmin.repushStore(repushJobRequest);
  }

  @Override
  public CompactionManager getCompactionManager() {
    throw new UnsupportedOperationException("This function is implemented in VeniceHelixAdmin.");
  }

  /**
   * Cause {@link Admin#getDeadStores(String, String, Map)}
   */
  @Override
  public List<StoreInfo> getDeadStores(String clusterName, String storeName, Map<String, String> params) {
    return getVeniceHelixAdmin().getDeadStores(clusterName, storeName, params);
  }

  @Override
  public int getLargestUsedVersionFromStoreGraveyard(String clusterName, String storeName) {
    return parentVersionOrchestrator.getLargestUsedVersionFromStoreGraveyard(clusterName, storeName);
  }

  @Override
  public int getLargestUsedVersion(String clusterName, String storeName) {
    return parentVersionOrchestrator.getLargestUsedVersion(clusterName, storeName);
  }

  /**
   * Unsupported operation in the parent controller.
   */
  public ArrayList<StoreInfo> getClusterStores(String clusterName) {
    throw new UnsupportedOperationException("This function has no implementation.");
  }

  /**
   * Unsupported operation in the parent controller.
   */
  @Override
  public RegionPushDetails getRegionPushDetails(String clusterName, String storeName, boolean isPartitionDetailAdded) {
    throw new UnsupportedOperationException("This function has no implementation.");
  }

  /**
   * This function will look for a single store, given a name and cluster name, and return information about the current
   * push jobs for that store across all regions.
   */
  @Override
  public Map<String, RegionPushDetails> listStorePushInfo(
      String clusterName,
      String storeName,
      boolean isPartitionDetailEnabled) {
    Map<String, RegionPushDetails> retMap = new HashMap<>();
    try {
      Map<String, ControllerClient> controllerClientMap = getVeniceHelixAdmin().getControllerClientMap(clusterName);
      for (Map.Entry<String, ControllerClient> entry: controllerClientMap.entrySet()) {
        RegionPushDetailsResponse detailsResp =
            entry.getValue().getRegionPushDetails(storeName, isPartitionDetailEnabled);
        if (detailsResp != null && detailsResp.getRegionPushDetails() != null) {
          detailsResp.getRegionPushDetails().setRegionName(entry.getKey());
          retMap.put(entry.getKey(), detailsResp.getRegionPushDetails());
        }
      }

    } catch (Exception e) {
      throw new VeniceException("Something went wrong trying to get store push info. ", e);
    }
    return retMap;
  }

  /**
   * @see Admin#getStorageModePerRegion(String, String)
   *
   * <p>Fans out to every child region's controller and reads each region's store-level storage mode. The
   * store-level value (rather than the new version's value) is read so the result is available even before a
   * just-created version has propagated to child regions via the admin channel. Any region that fails to
   * answer fails the whole call so VPJ never dual-writes to a partially-resolved region set.
   */
  @Override
  public Map<String, StorageMode> getStorageModePerRegion(String clusterName, String storeName) {
    Map<String, StorageMode> retMap = new HashMap<>();
    Map<String, ControllerClient> controllerClientMap = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    for (Map.Entry<String, ControllerClient> entry: controllerClientMap.entrySet()) {
      String region = entry.getKey();
      StoreResponse storeResponse;
      try {
        storeResponse = entry.getValue().getStore(storeName);
      } catch (Exception e) {
        throw new VeniceException(
            "Failed to fetch store " + storeName + " from region " + region + " to resolve its storage mode",
            e);
      }
      if (storeResponse.isError() || storeResponse.getStore() == null) {
        throw new VeniceException(
            "Failed to fetch store " + storeName + " from region " + region + " to resolve its storage mode: "
                + (storeResponse.isError() ? storeResponse.getError() : "store payload was null"));
      }
      retMap.put(region, storeResponse.getStore().getStorageMode());
    }
    return retMap;
  }

  /**
   * This function will check whether there are still resources left for the requested store in the requested
   * cluster.
   * This function will check both parent colo and all prod colos.
   */
  @Override
  public void checkResourceCleanupBeforeStoreCreation(String clusterName, String storeName) {
    try {
      // Check local parent colo first
      getVeniceHelixAdmin().checkResourceCleanupBeforeStoreCreation(clusterName, storeName, false);
      // Check all the prod colos to see whether there are still resources left from the previous store.
      Map<String, ControllerClient> controllerClientMap = getVeniceHelixAdmin().getControllerClientMap(clusterName);
      controllerClientMap.forEach((coloName, cc) -> {
        ControllerResponse controllerResponse = cc.checkResourceCleanupForStoreCreation(storeName);
        if (controllerResponse.isError()) {
          throw new VeniceException(controllerResponse.getError() + " in colo: " + coloName);
        }
      });
    } catch (VeniceException e) {
      throw new VeniceException(
          "Encountered the following error during re-creation check, please try to recreate" + " your store later: "
              + e.getMessage());
    }
  }

  /**
   * @see Admin#isParent()
   */
  @Override
  public boolean isParent() {
    return getVeniceHelixAdmin().isParent();
  }

  /**
   * @see Admin#getParentControllerRegionState()
   */
  @Override
  public ParentControllerRegionState getParentControllerRegionState() {
    return getVeniceHelixAdmin().getParentControllerRegionState();
  }

  /**
   * @see Admin#getChildDataCenterControllerUrlMap(String)
   */
  @Override
  public Map<String, String> getChildDataCenterControllerUrlMap(String clusterName) {
    return getVeniceHelixAdmin().getChildDataCenterControllerUrlMap(clusterName);
  }

  /**
   * @see Admin#getChildDataCenterControllerD2Map(String)
   */
  @Override
  public Map<String, String> getChildDataCenterControllerD2Map(String clusterName) {
    return getVeniceHelixAdmin().getChildDataCenterControllerD2Map(clusterName);
  }

  /**
   * @see Admin#getChildControllerD2ServiceName(String)
   */
  @Override
  public String getChildControllerD2ServiceName(String clusterName) {
    return getVeniceHelixAdmin().getChildControllerD2ServiceName(clusterName);
  }

  /**
   * @see Admin#getStoreConfigRepo()
   */
  @Override
  public HelixReadOnlyStoreConfigRepository getStoreConfigRepo() {
    return getVeniceHelixAdmin().getStoreConfigRepo();
  }

  /**
   * @see Admin#getReadOnlyZKSharedSystemStoreRepository()
   */
  @Override
  public HelixReadOnlyZKSharedSystemStoreRepository getReadOnlyZKSharedSystemStoreRepository() {
    return getVeniceHelixAdmin().getReadOnlyZKSharedSystemStoreRepository();
  }

  /**
   * @see Admin#getReadOnlyZKSharedSystemStoreRepository()
   */
  @Override
  public HelixReadOnlyZKSharedSchemaRepository getReadOnlyZKSharedSchemaRepository() {
    return getVeniceHelixAdmin().getReadOnlyZKSharedSchemaRepository();
  }

  /**
   * @see Admin#getMetaStoreWriter()
   */
  @Override
  public MetaStoreWriter getMetaStoreWriter() {
    return getVeniceHelixAdmin().getMetaStoreWriter();
  }

  @Override
  public MetaStoreReader getMetaStoreReader() {
    return getVeniceHelixAdmin().getMetaStoreReader();
  }

  /**
   * @see Admin#getEmergencySourceRegion(String)
   */
  @Override
  public Optional<String> getEmergencySourceRegion(@Nonnull String clusterName) {
    String emergencySourceRegion = multiClusterConfigs.getEmergencySourceRegion(clusterName);
    if (StringUtils.isNotEmpty(emergencySourceRegion)) {
      return Optional.of(emergencySourceRegion);
    } else {
      return Optional.empty();
    }
  }

  /**
   * @see Admin#getAggregateRealTimeTopicSource(String)
   */
  @Override
  public Optional<String> getAggregateRealTimeTopicSource(String clusterName) {
    return getVeniceHelixAdmin().getAggregateRealTimeTopicSource(clusterName);
  }

  /**
   * @see Admin#getClustersLeaderOf()
   */
  @Override
  public List<String> getClustersLeaderOf() {
    return getVeniceHelixAdmin().getClustersLeaderOf();
  }

  public VeniceHelixAdmin getVeniceHelixAdmin() {
    return veniceHelixAdmin;
  }

  public <T> Function<T, T> addToUpdatedConfigList(List<CharSequence> updatedConfigList, String config) {
    return (configValue) -> {
      updatedConfigList.add(config);
      return configValue;
    };
  }

  public static <T> Function<T, T> addToUpdatedConfigList(
      List<CharSequence> updatedConfigList,
      String config,
      String legacyConfigName) {
    return (configValue) -> {
      updatedConfigList.add(config);
      updatedConfigList.add(legacyConfigName);
      return configValue;
    };
  }

  /**
   * @see Admin#getBackupVersionDefaultRetentionMs()
   */
  @Override
  public long getBackupVersionDefaultRetentionMs() {
    return getVeniceHelixAdmin().getBackupVersionDefaultRetentionMs();
  }

  /** @see Admin#getDefaultMaxRecordSizeBytes(String) */
  @Override
  public int getDefaultMaxRecordSizeBytes(String clusterName) {
    return getVeniceHelixAdmin().getDefaultMaxRecordSizeBytes(clusterName);
  }

  /**
   * Delete stores from the cluster by sending a {@link ControllerClient#wipeCluster(String, Optional, Optional)} request.
   */
  @Override
  public void wipeCluster(String clusterName, String fabric, Optional<String> storeName, Optional<Integer> versionNum) {
    ControllerClient childControllerClient = getFabricBuildoutControllerClient(clusterName, fabric);
    ControllerResponse response = childControllerClient.wipeCluster(fabric, storeName, versionNum);
    if (response.isError()) {
      throw new VeniceException(
          "Could not wipe cluster " + clusterName + " in colo: " + fabric + ". " + response.getError());
    }
  }

  /**
   * @see Admin#compareStore(String, String, String, String)
   */
  @Override
  public StoreComparisonInfo compareStore(String clusterName, String storeName, String fabricA, String fabricB)
      throws IOException {
    ControllerClient controllerClientA = getFabricBuildoutControllerClient(clusterName, fabricA);
    ControllerClient controllerClientB = getFabricBuildoutControllerClient(clusterName, fabricB);

    StoreComparisonInfo result = new StoreComparisonInfo();
    compareStoreProperties(storeName, fabricA, fabricB, controllerClientA, controllerClientB, result);
    compareStoreSchemas(storeName, fabricA, fabricB, controllerClientA, controllerClientB, result);
    compareStoreVersions(storeName, fabricA, fabricB, controllerClientA, controllerClientB, result);

    return result;
  }

  private static void compareStoreProperties(
      String storeName,
      String fabricA,
      String fabricB,
      ControllerClient controllerClientA,
      ControllerClient controllerClientB,
      StoreComparisonInfo result) {
    StoreInfo storeA = checkControllerResponse(controllerClientA.getStore(storeName), fabricA).getStore();
    StoreInfo storeB = checkControllerResponse(controllerClientB.getStore(storeName), fabricB).getStore();
    ObjectMapper mapper = ObjectMapperFactory.getInstance();
    Map<String, Object> storePropertiesA = mapper.convertValue(storeA, Map.class);
    Map<String, Object> storePropertiesB = mapper.convertValue(storeB, Map.class);

    for (Map.Entry<String, Object> entry: storePropertiesA.entrySet()) {
      // Filter out non-store-level configs
      if (entry.getKey().equals("coloToCurrentVersions") || entry.getKey().equals("versions")
          || entry.getKey().equals("kafkaBrokerUrl")) {
        continue;
      }
      if (!Objects.equals(entry.getValue(), storePropertiesB.get(entry.getKey()))) {
        result.addPropertyDiff(
            fabricA,
            fabricB,
            entry.getKey(),
            entry.getValue().toString(),
            storePropertiesB.get(entry.getKey()).toString());
      }
    }
  }

  private static void compareStoreSchemas(
      String storeName,
      String fabricA,
      String fabricB,
      ControllerClient controllerClientA,
      ControllerClient controllerClientB,
      StoreComparisonInfo result) {
    String keySchemaA = checkControllerResponse(controllerClientA.getKeySchema(storeName), fabricA).getSchemaStr();
    String keySchemaB = checkControllerResponse(controllerClientB.getKeySchema(storeName), fabricB).getSchemaStr();

    if (!Objects.equals(keySchemaA, keySchemaB)) {
      result.addSchemaDiff(fabricA, fabricB, "key-schema", keySchemaA, keySchemaB);
    }
    populateSchemaDiff(
        fabricA,
        fabricB,
        checkControllerResponse(controllerClientA.getAllValueAndDerivedSchema(storeName), fabricA).getSchemas(),
        checkControllerResponse(controllerClientB.getAllValueAndDerivedSchema(storeName), fabricB).getSchemas(),
        "derived-schema",
        result);
    populateSchemaDiff(
        fabricA,
        fabricB,
        checkControllerResponse(controllerClientA.getAllReplicationMetadataSchemas(storeName), fabricA).getSchemas(),
        checkControllerResponse(controllerClientB.getAllReplicationMetadataSchemas(storeName), fabricB).getSchemas(),
        "timestamp-metadata-schema",
        result);
  }

  private static void compareStoreVersions(
      String storeName,
      String fabricA,
      String fabricB,
      ControllerClient controllerClientA,
      ControllerClient controllerClientB,
      StoreComparisonInfo result) {
    StoreInfo storeA = checkControllerResponse(controllerClientA.getStore(storeName), fabricA).getStore();
    StoreInfo storeB = checkControllerResponse(controllerClientB.getStore(storeName), fabricB).getStore();
    List<Version> versionsB = storeB.getVersions();

    for (Version version: storeA.getVersions()) {
      int versionNum = version.getNumber();
      Optional<Version> versionB = storeB.getVersion(versionNum);
      if (versionB.isPresent()) {
        if (!version.getStatus().equals(versionB.get().getStatus())) {
          result.addVersionStateDiff(fabricA, fabricB, versionNum, version.getStatus(), versionB.get().getStatus());
        }
        versionsB.remove(versionB.get());
      } else {
        if (storeB.getLargestUsedVersionNumber() >= versionNum) {
          // Version was added but then deleted due to errors
          result.addVersionStateDiff(fabricA, fabricB, versionNum, version.getStatus(), ERROR);
        } else {
          result.addVersionStateDiff(fabricA, fabricB, versionNum, version.getStatus(), VersionStatus.NOT_CREATED);
        }
      }
    }
    for (Version version: versionsB) {
      if (storeA.getLargestUsedVersionNumber() >= version.getNumber()) {
        result.addVersionStateDiff(fabricA, fabricB, version.getNumber(), ERROR, version.getStatus());
      } else {
        result
            .addVersionStateDiff(fabricA, fabricB, version.getNumber(), VersionStatus.NOT_CREATED, version.getStatus());
      }
    }
  }

  private static <T extends ControllerResponse> T checkControllerResponse(T controllerResponse, String fabric) {
    if (controllerResponse.isError()) {
      throw new VeniceException("ControllerResponse from fabric " + fabric + " has error " + controllerResponse);
    }
    return controllerResponse;
  }

  private static void populateSchemaDiff(
      String fabricA,
      String fabricB,
      MultiSchemaResponse.Schema[] schemasA,
      MultiSchemaResponse.Schema[] schemasB,
      String derivedSchemaName,
      StoreComparisonInfo storeComparisonInfo) {
    Map<String, String> schemaMapB = new HashMap<>();
    for (MultiSchemaResponse.Schema schema: schemasB) {
      String key = schema.getDerivedSchemaId() == -1
          ? "value-schema-" + schema.getId()
          : derivedSchemaName + "-" + schema.getId() + "-" + schema.getDerivedSchemaId();
      schemaMapB.put(key, schema.getSchemaStr());
    }
    for (MultiSchemaResponse.Schema schema: schemasA) {
      String key = schema.getDerivedSchemaId() == -1
          ? "value-schema-" + schema.getId()
          : derivedSchemaName + "-" + schema.getId() + "-" + schema.getDerivedSchemaId();
      if (schemaMapB.containsKey(key)) {
        if (!schema.getSchemaStr().equals(schemaMapB.get(key))) {
          storeComparisonInfo.addSchemaDiff(fabricA, fabricB, key, schema.getSchemaStr(), schemaMapB.get(key));
        }
        schemaMapB.remove(key);
      } else {
        storeComparisonInfo.addSchemaDiff(fabricA, fabricB, key, schema.getSchemaStr(), "N/A");
      }
    }
    for (Map.Entry<String, String> entry: schemaMapB.entrySet()) {
      storeComparisonInfo.addSchemaDiff(fabricA, fabricB, entry.getKey(), "N/A", entry.getValue());
    }
  }

  /**
   * @see Admin#copyOverStoreSchemasAndConfigs(String, String, String, String)
   */
  @Override
  public StoreInfo copyOverStoreSchemasAndConfigs(
      String clusterName,
      String srcFabric,
      String destFabric,
      String storeName) {
    try {
      ControllerClient srcFabricChildControllerClient = getFabricBuildoutControllerClient(clusterName, srcFabric);
      ControllerClient destFabricChildControllerClient = getFabricBuildoutControllerClient(clusterName, destFabric);
      long storeExecutionId;
      StoreInfo storeInfo;
      String keySchema;
      MultiSchemaResponse.Schema[] valueAndDerivedSchemas;
      // Acquire a lock to guarantee parent controller cannot send new admin messages for the store during metadata dump
      acquireAdminMessageLock(clusterName, storeName);
      try {
        // Src fabric local controller dumps out the store's execution id, configs and schemas
        storeExecutionId =
            srcFabricChildControllerClient.getAdminTopicMetadata(Optional.of(storeName)).getExecutionId();
        storeInfo = srcFabricChildControllerClient.getStore(storeName).getStore();
        keySchema = srcFabricChildControllerClient.getKeySchema(storeName).getSchemaStr();
        valueAndDerivedSchemas = srcFabricChildControllerClient.getAllValueAndDerivedSchema(storeName).getSchemas();
      } catch (Exception e) {
        throw new VeniceException(
            "Error when getting store " + storeName + " metadata from source fabric " + srcFabric + " Exception: "
                + e.getMessage());
      } finally {
        releaseAdminMessageLock(clusterName, storeName);
      }

      // sort schemas with sorted value schemas first, and then sorted derived schemas.
      Arrays.sort(valueAndDerivedSchemas, new Comparator<MultiSchemaResponse.Schema>() {
        @Override
        public int compare(MultiSchemaResponse.Schema o1, MultiSchemaResponse.Schema o2) {
          int distance = o1.getDerivedSchemaId() - o2.getDerivedSchemaId();
          if (distance == 0) {
            return o1.getId() - o2.getId();
          }
          return distance;
        }
      });

      // Dest fabric controller creates the stores and copies over value schemas and configs
      destFabricChildControllerClient.createNewStore(
          storeInfo.getName(),
          storeInfo.getOwner(),
          keySchema,
          valueAndDerivedSchemas[0].getSchemaStr());
      for (int i = 1; i < valueAndDerivedSchemas.length; i++) {
        MultiSchemaResponse.Schema schema = valueAndDerivedSchemas[i];
        if (schema.getDerivedSchemaId() == -1) {
          destFabricChildControllerClient.addValueSchema(storeInfo.getName(), schema.getSchemaStr(), schema.getId());
        } else {
          destFabricChildControllerClient.addDerivedSchema(
              storeInfo.getName(),
              schema.getId(),
              schema.getSchemaStr(),
              schema.getDerivedSchemaId());
        }
      }
      UpdateStoreQueryParams params = new UpdateStoreQueryParams(storeInfo, false);
      ControllerResponse response = destFabricChildControllerClient.updateStore(storeInfo.getName(), params);
      if (response.isError()) {
        throw new VeniceException("Failed to update store " + response.getError());
      }

      response = destFabricChildControllerClient
          .updateAdminTopicMetadata(storeExecutionId, Optional.of(storeName), Optional.empty(), Optional.empty());
      if (response.isError()) {
        throw new VeniceException("Failed to update store's execution id " + response.getError());
      }

      return storeInfo;
    } catch (Exception e) {
      throw new VeniceException("Error copying src fabric's metadata to dest fabric.", e.getCause());
    }
  }

  // Allow overriding in tests
  LingeringStoreVersionChecker getLingeringStoreVersionChecker() {
    return lingeringStoreVersionChecker;
  }

  @VisibleForTesting
  VeniceControllerMultiClusterConfig getMultiClusterConfigs() {
    return multiClusterConfigs;
  }

  UserSystemStoreLifeCycleHelper getSystemStoreLifeCycleHelper() {
    return systemStoreLifeCycleHelper;
  }

  private ControllerClient getFabricBuildoutControllerClient(String clusterName, String fabric) {
    return getVeniceHelixAdmin().getFabricControllerClientProvider()
        .getFabricBuildoutControllerClient(clusterName, fabric);
  }

  /**
   * Creates a new persona with the given parameters.
   * @see StoragePersonaRepository#addPersona(String, long, Set, Set)
   */
  @Override
  public void createStoragePersona(
      String clusterName,
      String name,
      long quotaNumber,
      Set<String> storesToEnforce,
      Set<String> owners) {
    getVeniceHelixAdmin().checkControllerLeadershipFor(clusterName);

    CreateStoragePersona createStoragePersona =
        (CreateStoragePersona) AdminMessageType.CREATE_STORAGE_PERSONA.getNewInstance();
    createStoragePersona.setClusterName(clusterName);
    createStoragePersona.setName(name);
    createStoragePersona.setQuotaNumber(quotaNumber);
    createStoragePersona.setStoresToEnforce(new ArrayList<>(storesToEnforce));
    createStoragePersona.setOwners(new ArrayList<>(owners));

    AdminOperation message = new AdminOperation();
    message.operationType = AdminMessageType.CREATE_STORAGE_PERSONA.getValue();
    message.payloadUnion = createStoragePersona;

    StoragePersonaRepository repository =
        getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName).getStoragePersonaRepository();
    if (repository.hasPersona(name)) {
      throw new VeniceException("Persona with name " + name + " already exists");
    }
    repository.validatePersona(name, quotaNumber, storesToEnforce, owners);
    sendAdminMessageAndWaitForConsumed(clusterName, null, message);
  }

  /**
   * @see VeniceHelixAdmin#getStoragePersona(String, String)
   */
  @Override
  public StoragePersona getStoragePersona(String clusterName, String name) {
    return getVeniceHelixAdmin().getStoragePersona(clusterName, name);
  }

  /**
   * Deletes the persona with the given name. If no persona is found, this method does nothing.
   */
  @Override
  public void deleteStoragePersona(String clusterName, String name) {
    getVeniceHelixAdmin().checkControllerLeadershipFor(clusterName);
    DeleteStoragePersona deleteStoragePersona =
        (DeleteStoragePersona) AdminMessageType.DELETE_STORAGE_PERSONA.getNewInstance();
    deleteStoragePersona.setClusterName(clusterName);
    deleteStoragePersona.setName(name);

    AdminOperation message = new AdminOperation();
    message.operationType = AdminMessageType.DELETE_STORAGE_PERSONA.getValue();
    message.payloadUnion = deleteStoragePersona;

    sendAdminMessageAndWaitForConsumed(clusterName, null, message);
  }

  /**
   * Updates a persona with the given parameters by sending a
   * {@link AdminMessageType#UPDATE_STORAGE_PERSONA UPDATE_STORAGE_PERSONA} admin message.
   */
  @Override
  public void updateStoragePersona(String clusterName, String name, UpdateStoragePersonaQueryParams queryParams) {
    getVeniceHelixAdmin().checkControllerLeadershipFor(clusterName);
    UpdateStoragePersona updateStoragePersona =
        (UpdateStoragePersona) AdminMessageType.UPDATE_STORAGE_PERSONA.getNewInstance();
    updateStoragePersona.setClusterName(clusterName);
    updateStoragePersona.setName(name);
    updateStoragePersona.setQuotaNumber(queryParams.getQuota().orElse(null));
    updateStoragePersona.setStoresToEnforce(queryParams.getStoresToEnforceAsList().orElse(null));
    updateStoragePersona.setOwners(queryParams.getOwnersAsList().orElse(null));
    AdminOperation message = new AdminOperation();
    message.operationType = AdminMessageType.UPDATE_STORAGE_PERSONA.getValue();
    message.payloadUnion = updateStoragePersona;

    StoragePersonaRepository repository =
        getVeniceHelixAdmin().getHelixVeniceClusterResources(clusterName).getStoragePersonaRepository();
    repository.validatePersonaUpdate(name, queryParams);
    sendAdminMessageAndWaitForConsumed(clusterName, null, message);
  }

  /**
   * @see VeniceHelixAdmin#getPersonaAssociatedWithStore(String, String)
   */
  @Override
  public StoragePersona getPersonaAssociatedWithStore(String clusterName, String storeName) {
    return getVeniceHelixAdmin().getPersonaAssociatedWithStore(clusterName, storeName);
  }

  /**
   * @see VeniceHelixAdmin#getClusterStoragePersonas(String)
   */
  @Override
  public List<StoragePersona> getClusterStoragePersonas(String clusterName) {
    return getVeniceHelixAdmin().getClusterStoragePersonas(clusterName);
  }

  @Override
  public List<String> cleanupInstanceCustomizedStates(String clusterName) {
    throw new VeniceUnsupportedOperationException("cleanupInstanceCustomizedStates");
  }

  @Override
  public StoreGraveyard getStoreGraveyard() {
    return getVeniceHelixAdmin().getStoreGraveyard();
  }

  @Override
  public void removeStoreFromGraveyard(String clusterName, String storeName) {
    // Check parent data center to make sure store could be removed from graveyard.
    getVeniceHelixAdmin().checkKafkaTopicAndHelixResource(clusterName, storeName, true, false, false);
    // Check all child data centers to make sure store is removed from graveyard there.
    Map<String, ControllerClient> controllerClientMap = getVeniceHelixAdmin().getControllerClientMap(clusterName);
    controllerClientMap.forEach((coloName, cc) -> {
      ControllerResponse response = cc.removeStoreFromGraveyard(storeName);
      if (response.isError()) {
        if (ErrorType.RESOURCE_STILL_EXISTS.equals(response.getErrorType())) {
          throw new ResourceStillExistsException(
              "Store graveyard " + storeName + " is not ready for removal in colo: " + coloName);
        }
        throw new VeniceException(
            "Error when removing store graveyard " + storeName + " in colo: " + coloName + ". " + response.getError());
      }
    });
    getStoreGraveyard().removeStoreFromGraveyard(clusterName, storeName);
  }

  @Override
  public PushStatusStoreReader getPushStatusStoreReader() {
    throw new VeniceUnsupportedOperationException("Parent controller does not have Da Vinci push status store reader");
  }

  @Override
  public PushStatusStoreWriter getPushStatusStoreWriter() {
    return getVeniceHelixAdmin().getPushStatusStoreWriter();
  }

  @Override
  public void sendHeartbeatToSystemStore(String clusterName, String systemStoreName, long heartbeatTimestamp) {
    throw new VeniceUnsupportedOperationException("sendHeartbeatToSystemStore");
  }

  @Override
  public long getHeartbeatFromSystemStore(String clusterName, String storeName) {
    throw new VeniceUnsupportedOperationException("getHeartbeatFromSystemStore");
  }

  @Override
  public HelixVeniceClusterResources getHelixVeniceClusterResources(String cluster) {
    return getVeniceHelixAdmin().getHelixVeniceClusterResources(cluster);
  }

  @Override
  public PubSubTopicRepository getPubSubTopicRepository() {
    return pubSubTopicRepository;
  }

  @Override
  public LogContext getLogContext() {
    return getVeniceHelixAdmin().getLogContext();
  }

  @Override
  public VeniceControllerClusterConfig getControllerConfig(String clusterName) {
    return multiClusterConfigs.getControllerConfig(clusterName);
  }

  /**
   * Validates that a store has been completely deleted from all venice clusters cross-regionally
   * @see Admin#validateStoreDeleted(String, String)
   */
  @Override
  public StoreDeletedValidation validateStoreDeleted(String clusterName, String storeName) {
    Map<String, ControllerClient> controllerClientMap = getVeniceHelixAdmin().getControllerClientMap(clusterName);

    // Collect validation results from all child data centers
    List<String> errors = new ArrayList<>(controllerClientMap.size());
    List<String> notDeletedDetails = new ArrayList<>(controllerClientMap.size());

    for (Map.Entry<String, ControllerClient> entry: controllerClientMap.entrySet()) {
      String regionName = entry.getKey();
      ControllerClient controllerClient = entry.getValue();
      try {
        // Make the API call to the child controller
        StoreDeletedValidationResponse response = controllerClient.validateStoreDeleted(storeName);
        if (response.isError()) {
          errors.add("Failed to validate store deletion in region " + regionName + ": " + response.getError());
        } else {
          if (!response.isStoreDeleted()) {
            notDeletedDetails.add(regionName + ": " + response.getReason());
          }
        }
      } catch (Exception e) {
        errors.add("Exception while validating store deletion in region " + regionName + ": " + e.getMessage());
      }
    }

    // If there were errors communicating with child controllers, throw exception
    if (!errors.isEmpty()) {
      throw new VeniceException(
          "Failed to validate store deletion in some child data centers: " + String.join("; ", errors));
    }

    // Create result based on child validations
    StoreDeletedValidation result = new StoreDeletedValidation(clusterName, storeName);
    if (!notDeletedDetails.isEmpty()) {
      result.setStoreNotDeleted(String.join("; ", notDeletedDetails));
    }

    return result;
  }

  @Override
  public boolean isDeferredVersionSwapForEmptyPushEnabled(String storeName) {
    String cluster = discoverCluster(storeName);
    return multiClusterConfigs.getControllerConfig(cluster).isDeferredVersionSwapForEmptyPushEnabled();
  }

  @Override
  public String getDeferredVersionSwapRegionRollforwardOrder(String storeName) {
    String cluster = discoverCluster(storeName);
    String order = multiClusterConfigs.getControllerConfig(cluster).getDeferredVersionSwapRegionRollforwardOrder();
    return RegionUtils.parseRegionRolloutOrderList(order).get(0);
  }

  @VisibleForTesting
  public AdminOperationSerializer getAdminOperationSerializer() {
    return adminOperationSerializer;
  }

  @VisibleForTesting
  void setAdminTopicMetadataAccessor(AdminTopicMetadataAccessor accessor) {
    this.adminTopicMetadataAccessor = accessor;
  }
}
