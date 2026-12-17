package com.linkedin.davinci.stats.ingestion;

import static com.linkedin.davinci.stats.ServerMetricEntity.SERVER_METRIC_ENTITIES;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.ACTIVE_KEY_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.BATCH_PROCESSING_REQUEST_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.BATCH_PROCESSING_REQUEST_ERROR_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.BATCH_PROCESSING_REQUEST_RECORD_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.BATCH_PROCESSING_REQUEST_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.BATCH_PUSH_RECORD_COUNT_MATCH_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.BATCH_PUSH_RECORD_COUNT_MISMATCH_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.BYTES_CONSUMED_AS_UNCOMPRESSED_SIZE;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.CHECKSUM_VERIFICATION_FAILURE_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.CONSUMER_ACTION_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.CONSUMER_QUEUE_PUT_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.DCR_EVENT_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.DCR_LOOKUP_CACHE_HIT_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.DCR_LOOKUP_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.DCR_MERGE_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.DCR_TOTAL_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.DISK_QUOTA_USED;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.DUPLICATE_KEY_UPDATE_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.GLOBAL_RT_DIV_ERROR_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.GLOBAL_RT_DIV_LOAD_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.GLOBAL_RT_DIV_PERSIST_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.GLOBAL_RT_DIV_SEND_SIZE;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.GLOBAL_RT_DIV_SHUTDOWN_CHECKPOINT_AGE;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_BYTES_CONSUMED;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_BYTES_PRODUCED;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_FAILURE_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_PREPROCESSING_INTERNAL_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_PREPROCESSING_LEADER_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_PRODUCER_CALLBACK_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_PRODUCER_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_RECORDS_CONSUMED;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_RECORDS_PRODUCED;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_SUBSCRIBE_PREP_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_TASK_ERROR_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.INGESTION_TIME_BETWEEN_COMPONENTS;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.LONG_RUNNING_TASK_CHECK_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.PARTIAL_UPDATE_CACHE_HIT_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.PARTIAL_UPDATE_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.PRODUCER_COMPRESS_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.PRODUCER_ENQUEUE_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.PRODUCER_SYNCHRONIZE_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.RECORD_ASSEMBLED_SIZE;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.RECORD_ASSEMBLED_SIZE_RATIO;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.RECORD_COUNT_MISMATCH_FAILURE_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.RECORD_KEY_SIZE;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.RECORD_VALUE_SIZE;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.RESUBSCRIPTION_FAILURE_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.RT_BYTES_CONSUMED;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.RT_RECORDS_CONSUMED;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.STORAGE_ENGINE_DELETE_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.STORAGE_ENGINE_PUT_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.STORE_METADATA_INCONSISTENT_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.UNEXPECTED_MESSAGE_COUNT;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.VIEW_WRITER_ACK_TIME;
import static com.linkedin.davinci.stats.ingestion.IngestionOtelMetricEntity.VIEW_WRITER_PRODUCE_TIME;
import static com.linkedin.venice.meta.Store.NON_EXISTING_VERSION;
import static com.linkedin.venice.stats.VeniceOpenTelemetryMetricsRepository.DEFAULT_METRIC_PREFIX;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_DCR_EVENT;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_DCR_OPERATION;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_DESTINATION_REGION;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_GLOBAL_RT_DIV_ERROR_TYPE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_GLOBAL_RT_DIV_LOAD_OUTCOME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_INGESTION_DESTINATION_COMPONENT;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_INGESTION_FAILURE_REASON;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_INGESTION_SOURCE_COMPONENT;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_PARTIAL_UPDATE_OPERATION_PHASE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_RECORD_TYPE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REGION_LOCALITY;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_REPLICA_TYPE;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_SOURCE_REGION;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STORE_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_VERSION_ROLE;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateExponentialHistogramPointData;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateHistogramPointData;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateLongPointDataFromCounter;
import static com.linkedin.venice.utils.OpenTelemetryDataTestUtils.validateObservableCounterValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import com.linkedin.davinci.kafka.consumer.StorageUtilizationManager;
import com.linkedin.davinci.kafka.consumer.StoreIngestionTask;
import com.linkedin.davinci.stats.OtelVersionedStatsUtils;
import com.linkedin.venice.common.VeniceSystemStoreUtils;
import com.linkedin.venice.server.VersionRole;
import com.linkedin.venice.stats.VeniceMetricsConfig;
import com.linkedin.venice.stats.VeniceMetricsRepository;
import com.linkedin.venice.stats.dimensions.ReplicaType;
import com.linkedin.venice.stats.dimensions.VeniceDCREvent;
import com.linkedin.venice.stats.dimensions.VeniceDCROperation;
import com.linkedin.venice.stats.dimensions.VeniceDimensionInterface;
import com.linkedin.venice.stats.dimensions.VeniceGlobalRtDivErrorType;
import com.linkedin.venice.stats.dimensions.VeniceGlobalRtDivLoadOutcome;
import com.linkedin.venice.stats.dimensions.VeniceIngestionDestinationComponent;
import com.linkedin.venice.stats.dimensions.VeniceIngestionFailureReason;
import com.linkedin.venice.stats.dimensions.VeniceIngestionSourceComponent;
import com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions;
import com.linkedin.venice.stats.dimensions.VenicePartialUpdateOperation;
import com.linkedin.venice.stats.dimensions.VeniceRecordType;
import com.linkedin.venice.stats.dimensions.VeniceRegionLocality;
import com.linkedin.venice.utils.OpenTelemetryDataTestUtils;
import com.linkedin.venice.utils.metrics.MetricsRepositoryUtils;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.tehuti.metrics.MetricsRepository;
import java.lang.reflect.Field;
import java.util.Collection;
import java.util.Map;
import java.util.function.BiConsumer;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class IngestionOtelStatsTest {
  private static final String STORE_NAME = "test_store";
  private static final String CLUSTER_NAME = "test_cluster";
  private static final int BACKUP_VERSION = 1;
  private static final int CURRENT_VERSION = 2;
  private static final int FUTURE_VERSION = 3;
  private static final String TEST_PREFIX = "test_prefix";
  private static final String LOCAL_REGION = "dc-1";
  private static final String REMOTE_REGION = "dc-2";

  private InMemoryMetricReader inMemoryMetricReader;
  private VeniceMetricsRepository metricsRepository;
  private IngestionOtelStats ingestionOtelStats;

  private static VeniceMetricsRepository createOtelEnabledRepo(InMemoryMetricReader reader) {
    return createOtelEnabledRepo(reader, true);
  }

  private static VeniceMetricsRepository createOtelEnabledRepo(
      InMemoryMetricReader reader,
      boolean emitMetaStoreMetrics) {
    return new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setMetricEntities(SERVER_METRIC_ENTITIES)
            .setMetricPrefix(TEST_PREFIX)
            .setEmitOtelMetrics(true)
            .setEmitMetaStoreMetrics(emitMetaStoreMetrics)
            .setTehutiMetricConfig(MetricsRepositoryUtils.createDefaultSingleThreadedMetricConfig())
            .setOtelAdditionalMetricsReader(reader)
            .build());
  }

  private static IngestionOtelStats createStats(VeniceMetricsRepository repo) {
    return new IngestionOtelStats(repo, STORE_NAME, CLUSTER_NAME, LOCAL_REGION, true, true, true);
  }

  @BeforeMethod
  public void setUp() {
    inMemoryMetricReader = InMemoryMetricReader.create();
    metricsRepository = createOtelEnabledRepo(inMemoryMetricReader);
    ingestionOtelStats = createStats(metricsRepository);
  }

  @AfterMethod
  public void tearDown() {
    if (metricsRepository != null) {
      metricsRepository.close();
    }
  }

  @Test
  public void testConstructorWithOtelEnabled() {
    assertTrue(ingestionOtelStats.emitOtelMetrics(), "OTel metrics should be enabled");
  }

  @Test
  public void testMetaStoreOptOutKeepsDiskQuotaGauge() {
    String metaStore = VeniceSystemStoreUtils.getMetaStoreName(STORE_NAME);
    double quotaUsed = 0.75;
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (VeniceMetricsRepository repository = createOtelEnabledRepo(reader, false)) {
      IngestionOtelStats stats =
          new IngestionOtelStats(repository, metaStore, CLUSTER_NAME, LOCAL_REGION, true, true, true);
      StorageUtilizationManager storageManager = mock(StorageUtilizationManager.class);
      StoreIngestionTask task = mock(StoreIngestionTask.class);
      when(task.isRunning()).thenReturn(true);
      when(task.getStorageUtilizationManager()).thenReturn(storageManager);
      when(storageManager.getDiskQuotaUsage()).thenReturn(quotaUsed);
      stats.updateVersionInfo(CURRENT_VERSION, NON_EXISTING_VERSION);
      stats.setIngestionTask(CURRENT_VERSION, task);

      Attributes current = buildAttributesWithVersionRole(VersionRole.CURRENT).toBuilder()
          .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), metaStore)
          .build();
      OpenTelemetryDataTestUtils.validateDoublePointDataFromGauge(
          reader,
          quotaUsed,
          0.0,
          current,
          DISK_QUOTA_USED.getMetricEntity().getMetricName(),
          TEST_PREFIX);
      assertNull(
          OpenTelemetryDataTestUtils.getLongPointDataFromGaugeIfPresent(
              reader.collectAllMetrics(),
              INGESTION_TASK_ERROR_COUNT.getMetricEntity().getMetricName(),
              TEST_PREFIX,
              current));
    }
  }

  @Test
  public void testActiveKeyCountMetricsNotRegisteredWhenDisabled() {
    InMemoryMetricReader localReader = InMemoryMetricReader.create();
    try (VeniceMetricsRepository localRepo = new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setMetricEntities(SERVER_METRIC_ENTITIES)
            .setMetricPrefix(TEST_PREFIX)
            .setEmitOtelMetrics(true)
            .setOtelAdditionalMetricsReader(localReader)
            .build())) {
      IngestionOtelStats statsDisabled =
          new IngestionOtelStats(localRepo, STORE_NAME, CLUSTER_NAME, LOCAL_REGION, true, true, false);
      statsDisabled.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
      /*
       * Register a task with a non-trivial active-key-count so that, if the ASYNC_GAUGE were
       * mistakenly still registered, its callback would emit a point. Without this, the absence
       * assertion below would also pass when no task is registered (false negative).
       */
      StoreIngestionTask probeTask = mock(StoreIngestionTask.class);
      when(probeTask.getActiveKeyCount(any(ReplicaType.class))).thenReturn(42L);
      statsDisabled.setIngestionTask(CURRENT_VERSION, probeTask);
      // Recorder must be a safe no-op so producers can call it without checking the flag.
      statsDisabled.recordActiveKeyCountInvalidation(CURRENT_VERSION);

      Collection<MetricData> metrics = localReader.collectAllMetrics();
      assertFalse(
          metrics.stream().anyMatch(md -> md.getName().equals(activeKeyCountFullName())),
          "active_count gauge should not be registered when activeKeyCountEnabled=false");
      assertFalse(
          metrics.stream().anyMatch(md -> md.getName().equals(activeKeyCountInvalidationFullName())),
          "active_count_invalidation counter should not be registered when activeKeyCountEnabled=false");
    }
  }

  private static String activeKeyCountFullName() {
    return DEFAULT_METRIC_PREFIX + TEST_PREFIX + "." + ACTIVE_KEY_COUNT.getMetricEntity().getMetricName();
  }

  private static String activeKeyCountInvalidationFullName() {
    return DEFAULT_METRIC_PREFIX + TEST_PREFIX + "."
        + IngestionOtelMetricEntity.ACTIVE_KEY_COUNT_INVALIDATION.getMetricEntity().getMetricName();
  }

  @Test
  public void testConstructorWithGlobalOtelDisabled() {
    try (VeniceMetricsRepository disabledMetricsRepository = new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setMetricEntities(SERVER_METRIC_ENTITIES)
            .setEmitOtelMetrics(false)
            .setOtelAdditionalMetricsReader(inMemoryMetricReader)
            .build())) {
      IngestionOtelStats stats =
          new IngestionOtelStats(disabledMetricsRepository, STORE_NAME, CLUSTER_NAME, LOCAL_REGION, true, true, true);
      assertFalse(stats.emitOtelMetrics(), "OTel metrics should be disabled when global OTel is off");
    }
  }

  @Test
  public void testConstructorWithIngestionOtelOverrideDisabled() {
    try (VeniceMetricsRepository enabledMetricsRepository = new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setMetricEntities(SERVER_METRIC_ENTITIES)
            .setMetricPrefix(TEST_PREFIX)
            .setEmitOtelMetrics(true)
            .setOtelAdditionalMetricsReader(inMemoryMetricReader)
            .build())) {
      IngestionOtelStats stats =
          new IngestionOtelStats(enabledMetricsRepository, STORE_NAME, CLUSTER_NAME, LOCAL_REGION, false, true, true);
      assertFalse(stats.emitOtelMetrics(), "OTel metrics should be disabled when ingestion override is off");
    }
  }

  @Test
  public void testConstructorWithNonVeniceMetricsRepository() {
    MetricsRepository regularRepository = new MetricsRepository();
    IngestionOtelStats stats =
        new IngestionOtelStats(regularRepository, STORE_NAME, CLUSTER_NAME, LOCAL_REGION, true, true, true);
    assertFalse(stats.emitOtelMetrics(), "OTel metrics should be disabled for non-Venice repository");

    // RT recording methods should not throw when baseDimensionsMap is null
    stats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    stats.recordRtRecordsConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 5);
    stats.recordRtBytesConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 1024);
  }

  @Test
  public void testUpdateVersionInfo() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    assertEquals(ingestionOtelStats.getVersionInfo().getCurrentVersion(), CURRENT_VERSION);
    assertEquals(ingestionOtelStats.getVersionInfo().getFutureVersion(), FUTURE_VERSION);
  }

  @DataProvider(name = "versionRoleProvider")
  public Object[][] versionRoleProvider() {
    return new Object[][] { { VersionRole.CURRENT, CURRENT_VERSION }, { VersionRole.FUTURE, FUTURE_VERSION },
        { VersionRole.BACKUP, BACKUP_VERSION } };
  }

  @Test(dataProvider = "versionRoleProvider")
  public void testClassifyVersion(VersionRole expectedRole, int version) {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    assertSame(IngestionOtelStats.classifyVersion(version, ingestionOtelStats.getVersionInfo()), expectedRole);
  }

  @Test
  public void testClassifyVersionWhenCurrentEqualsFuture() {
    // Edge case: when currentVersion == futureVersion, the version should be classified as CURRENT
    // since the CURRENT check happens first in OtelVersionedStatsUtils.classifyVersion
    int sameVersion = 5;
    ingestionOtelStats.updateVersionInfo(sameVersion, sameVersion);
    assertSame(
        IngestionOtelStats.classifyVersion(sameVersion, ingestionOtelStats.getVersionInfo()),
        VersionRole.CURRENT);
    // Other versions should still be BACKUP
    assertSame(IngestionOtelStats.classifyVersion(1, ingestionOtelStats.getVersionInfo()), VersionRole.BACKUP);
  }

  @Test
  public void testClassifyVersionWithNonExistingVersion() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    assertSame(
        IngestionOtelStats.classifyVersion(NON_EXISTING_VERSION, ingestionOtelStats.getVersionInfo()),
        VersionRole.BACKUP);
  }

  // Counter metrics with ReplicaType

  @Test
  public void testRecordRecordsConsumed() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordRecordsConsumed(CURRENT_VERSION, ReplicaType.LEADER, 10);
    validateObservableCounterValue(
        inMemoryMetricReader,
        10,
        buildAttributesWithVersionRoleAndReplicaType(VersionRole.CURRENT, ReplicaType.LEADER),
        INGESTION_RECORDS_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordBytesConsumed() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordBytesConsumed(CURRENT_VERSION, ReplicaType.FOLLOWER, 1024);
    validateObservableCounterValue(
        inMemoryMetricReader,
        1024,
        buildAttributesWithVersionRoleAndReplicaType(VersionRole.CURRENT, ReplicaType.FOLLOWER),
        INGESTION_BYTES_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordRecordsProduced() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordRecordsProduced(FUTURE_VERSION, ReplicaType.LEADER, 5);
    validateObservableCounterValue(
        inMemoryMetricReader,
        5,
        buildAttributesWithVersionRoleAndReplicaType(VersionRole.FUTURE, ReplicaType.LEADER),
        INGESTION_RECORDS_PRODUCED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordBytesProduced() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordBytesProduced(BACKUP_VERSION, ReplicaType.LEADER, 2048);
    validateObservableCounterValue(
        inMemoryMetricReader,
        2048,
        buildAttributesWithVersionRoleAndReplicaType(VersionRole.BACKUP, ReplicaType.LEADER),
        INGESTION_BYTES_PRODUCED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  // Histogram metrics

  @Test
  public void testRecordSubscribePrepTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordSubscribePrepTime(CURRENT_VERSION, 100.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        100.0,
        100.0,
        1,
        100.0,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        INGESTION_SUBSCRIBE_PREP_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordIngestionTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordIngestionTime(CURRENT_VERSION, 50.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        50.0,
        50.0,
        1,
        50.0,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        INGESTION_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordProducerCallbackTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordProducerCallbackTime(CURRENT_VERSION, ReplicaType.LEADER, 25.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        25.0,
        25.0,
        1,
        25.0,
        buildAttributesWithVersionRoleAndReplicaType(VersionRole.CURRENT, ReplicaType.LEADER),
        INGESTION_PRODUCER_CALLBACK_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordPreprocessingLeaderTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordPreprocessingLeaderTime(CURRENT_VERSION, 30.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        30.0,
        30.0,
        1,
        30.0,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        INGESTION_PREPROCESSING_LEADER_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordPreprocessingInternalTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordPreprocessingInternalTime(CURRENT_VERSION, 20.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        20.0,
        20.0,
        1,
        20.0,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        INGESTION_PREPROCESSING_INTERNAL_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordProducerTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordProducerTime(CURRENT_VERSION, 40.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        40.0,
        40.0,
        1,
        40.0,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        INGESTION_PRODUCER_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  // DCR metrics

  @Test
  public void testRecordDcrEventCount() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordDcrEventCount(CURRENT_VERSION, VeniceDCREvent.UPDATE_IGNORED, 1);
    validateObservableCounterValue(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRoleAndDcrEvent(VersionRole.CURRENT, VeniceDCREvent.UPDATE_IGNORED),
        DCR_EVENT_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @DataProvider(name = "dcrEventProvider")
  public Object[][] dcrEventProvider() {
    return new Object[][] { { VeniceDCREvent.UPDATE_IGNORED }, { VeniceDCREvent.TOMBSTONE_CREATION },
        { VeniceDCREvent.TIMESTAMP_REGRESSION_ERROR }, { VeniceDCREvent.OFFSET_REGRESSION_ERROR } };
  }

  @Test(dataProvider = "dcrEventProvider")
  public void testAllDcrEvents(VeniceDCREvent event) {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordDcrEventCount(CURRENT_VERSION, event, 1);
    validateObservableCounterValue(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRoleAndDcrEvent(VersionRole.CURRENT, event),
        DCR_EVENT_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordDcrTotalCount() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordDcrTotalCount(CURRENT_VERSION, 1);
    validateObservableCounterValue(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        DCR_TOTAL_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordDuplicateKeyUpdateCount() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordDuplicateKeyUpdateCount(CURRENT_VERSION, 1);
    validateObservableCounterValue(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        DUPLICATE_KEY_UPDATE_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  // Batch processing metrics

  @Test
  public void testRecordBatchProcessingRequestCount() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordBatchProcessingRequestCount(CURRENT_VERSION, 1);
    validateObservableCounterValue(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        BATCH_PROCESSING_REQUEST_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordBatchProcessingRequestRecordCount() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordBatchProcessingRequestRecordCount(CURRENT_VERSION, 100);
    validateObservableCounterValue(
        inMemoryMetricReader,
        100,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        BATCH_PROCESSING_REQUEST_RECORD_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordBatchProcessingRequestErrorCount() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordBatchProcessingRequestErrorCount(CURRENT_VERSION, 1);
    validateObservableCounterValue(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        BATCH_PROCESSING_REQUEST_ERROR_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  // Global RT DIV metrics

  @Test
  public void testRecordGlobalRtDivSendSize() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordGlobalRtDivSendSize(CURRENT_VERSION, 256);
    ingestionOtelStats.recordGlobalRtDivSendSize(CURRENT_VERSION, 1024);
    validateHistogramPointData(
        inMemoryMetricReader,
        256,
        1024,
        2,
        1280,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        GLOBAL_RT_DIV_SEND_SIZE.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordGlobalRtDivShutdownCheckpointAge() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordGlobalRtDivShutdownCheckpointAge(FUTURE_VERSION, 30_000);
    ingestionOtelStats.recordGlobalRtDivShutdownCheckpointAge(FUTURE_VERSION, 360_000);
    validateExponentialHistogramPointData(
        inMemoryMetricReader,
        30_000,
        360_000,
        2,
        390_000,
        buildAttributesWithVersionRole(VersionRole.FUTURE),
        GLOBAL_RT_DIV_SHUTDOWN_CHECKPOINT_AGE.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordGlobalRtDivPersisted() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordGlobalRtDivPersisted(CURRENT_VERSION, ReplicaType.LEADER);
    ingestionOtelStats.recordGlobalRtDivPersisted(CURRENT_VERSION, ReplicaType.FOLLOWER);
    ingestionOtelStats.recordGlobalRtDivPersisted(CURRENT_VERSION, ReplicaType.FOLLOWER);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRoleAndReplicaType(VersionRole.CURRENT, ReplicaType.LEADER),
        GLOBAL_RT_DIV_PERSIST_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        2,
        buildAttributesWithVersionRoleAndReplicaType(VersionRole.CURRENT, ReplicaType.FOLLOWER),
        GLOBAL_RT_DIV_PERSIST_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @DataProvider(name = "globalRtDivErrorTypeProvider")
  public Object[][] globalRtDivErrorTypeProvider() {
    return new Object[][] { { VeniceGlobalRtDivErrorType.SEND }, { VeniceGlobalRtDivErrorType.PERSIST },
        { VeniceGlobalRtDivErrorType.VT_SYNC }, { VeniceGlobalRtDivErrorType.DELETE },
        { VeniceGlobalRtDivErrorType.LOAD } };
  }

  @Test(dataProvider = "globalRtDivErrorTypeProvider")
  public void testAllGlobalRtDivErrorTypes(VeniceGlobalRtDivErrorType errorType) {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordGlobalRtDivError(CURRENT_VERSION, errorType);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRoleAndSecondEnum(VersionRole.CURRENT, VENICE_GLOBAL_RT_DIV_ERROR_TYPE, errorType),
        GLOBAL_RT_DIV_ERROR_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordGlobalRtDivLoadOutcomesSeparately() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    for (VeniceGlobalRtDivLoadOutcome outcome: VeniceGlobalRtDivLoadOutcome.values()) {
      ingestionOtelStats.recordGlobalRtDivLoadOutcome(CURRENT_VERSION, outcome);
      validateLongPointDataFromCounter(
          inMemoryMetricReader,
          1,
          buildAttributesWithVersionRoleAndSecondEnum(VersionRole.CURRENT, VENICE_GLOBAL_RT_DIV_LOAD_OUTCOME, outcome),
          GLOBAL_RT_DIV_LOAD_COUNT.getMetricEntity().getMetricName(),
          TEST_PREFIX);
    }
  }

  @Test
  public void testRecordBatchProcessingRequestTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordBatchProcessingRequestTime(CURRENT_VERSION, 150.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        150.0,
        150.0,
        1,
        150.0,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        BATCH_PROCESSING_REQUEST_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  // Time between components

  @Test
  public void testRecordTimeBetweenComponents() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordTimeBetweenComponents(
        CURRENT_VERSION,
        VeniceIngestionSourceComponent.PRODUCER,
        VeniceIngestionDestinationComponent.SOURCE_BROKER,
        50.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        50.0,
        50.0,
        1,
        50.0,
        buildAttributesWithComponents(
            VersionRole.CURRENT,
            VeniceIngestionSourceComponent.PRODUCER,
            VeniceIngestionDestinationComponent.SOURCE_BROKER),
        INGESTION_TIME_BETWEEN_COMPONENTS.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordTimeBetweenComponentsMultipleCombinations() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordTimeBetweenComponents(
        CURRENT_VERSION,
        VeniceIngestionSourceComponent.PRODUCER,
        VeniceIngestionDestinationComponent.SOURCE_BROKER,
        50.0);
    ingestionOtelStats.recordTimeBetweenComponents(
        CURRENT_VERSION,
        VeniceIngestionSourceComponent.SOURCE_BROKER,
        VeniceIngestionDestinationComponent.LEADER_CONSUMER,
        30.0);

    validateHistogramPointData(
        inMemoryMetricReader,
        50.0,
        50.0,
        1,
        50.0,
        buildAttributesWithComponents(
            VersionRole.CURRENT,
            VeniceIngestionSourceComponent.PRODUCER,
            VeniceIngestionDestinationComponent.SOURCE_BROKER),
        INGESTION_TIME_BETWEEN_COMPONENTS.getMetricEntity().getMetricName(),
        TEST_PREFIX);
    validateHistogramPointData(
        inMemoryMetricReader,
        30.0,
        30.0,
        1,
        30.0,
        buildAttributesWithComponents(
            VersionRole.CURRENT,
            VeniceIngestionSourceComponent.SOURCE_BROKER,
            VeniceIngestionDestinationComponent.LEADER_CONSUMER),
        INGESTION_TIME_BETWEEN_COMPONENTS.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  // HostLevelIngestionStats OTel metrics tests

  @Test
  public void testRecordConsumerQueuePutTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordConsumerQueuePutTime(CURRENT_VERSION, 15.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        15.0,
        15.0,
        1,
        15.0,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        CONSUMER_QUEUE_PUT_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordStorageEnginePutTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordStorageEnginePutTime(CURRENT_VERSION, 8.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        8.0,
        8.0,
        1,
        8.0,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        STORAGE_ENGINE_PUT_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordPartialUpdateTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordPartialUpdateTime(CURRENT_VERSION, VenicePartialUpdateOperation.QUERY, 12.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        12.0,
        12.0,
        1,
        12.0,
        buildAttributesWithVersionRoleAndSecondEnum(
            VersionRole.CURRENT,
            VENICE_PARTIAL_UPDATE_OPERATION_PHASE,
            VenicePartialUpdateOperation.QUERY),
        PARTIAL_UPDATE_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordUnexpectedMessageCount() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordUnexpectedMessageCount(CURRENT_VERSION, 1);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        UNEXPECTED_MESSAGE_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordIngestionFailureCount() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordIngestionFailureCount(CURRENT_VERSION, VeniceIngestionFailureReason.GENERAL, 1);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRoleAndSecondEnum(
            VersionRole.CURRENT,
            VENICE_INGESTION_FAILURE_REASON,
            VeniceIngestionFailureReason.GENERAL),
        INGESTION_FAILURE_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordKeySize() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordKeySize(CURRENT_VERSION, 256);
    validateHistogramPointData(
        inMemoryMetricReader,
        256.0,
        256.0,
        1,
        256.0,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        RECORD_KEY_SIZE.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordAssembledSizeConsolidated() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordAssembledSize(CURRENT_VERSION, VeniceRecordType.DATA, 1024);
    ingestionOtelStats.recordAssembledSize(CURRENT_VERSION, VeniceRecordType.REPLICATION_METADATA, 512);
    validateHistogramPointData(
        inMemoryMetricReader,
        1024.0,
        1024.0,
        1,
        1024.0,
        buildAttributesWithVersionRoleAndSecondEnum(VersionRole.CURRENT, VENICE_RECORD_TYPE, VeniceRecordType.DATA),
        RECORD_ASSEMBLED_SIZE.getMetricEntity().getMetricName(),
        TEST_PREFIX);
    validateHistogramPointData(
        inMemoryMetricReader,
        512.0,
        512.0,
        1,
        512.0,
        buildAttributesWithVersionRoleAndSecondEnum(
            VersionRole.CURRENT,
            VENICE_RECORD_TYPE,
            VeniceRecordType.REPLICATION_METADATA),
        RECORD_ASSEMBLED_SIZE.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @DataProvider(name = "simpleHistogramMetrics", parallel = true)
  public static Object[][] simpleHistogramMetrics() {
    return new Object[][] {
        { (BiConsumer<IngestionOtelStats, Double>) (s, v) -> s.recordStorageEngineDeleteTime(CURRENT_VERSION, v), 5.0,
            STORAGE_ENGINE_DELETE_TIME },
        { (BiConsumer<IngestionOtelStats, Double>) (s, v) -> s.recordConsumerActionTime(CURRENT_VERSION, v), 20.0,
            CONSUMER_ACTION_TIME },
        { (BiConsumer<IngestionOtelStats, Double>) (s, v) -> s.recordLongRunningTaskCheckTime(CURRENT_VERSION, v), 7.0,
            LONG_RUNNING_TASK_CHECK_TIME },
        { (BiConsumer<IngestionOtelStats, Double>) (s, v) -> s.recordViewWriterProduceTime(CURRENT_VERSION, v), 18.0,
            VIEW_WRITER_PRODUCE_TIME },
        { (BiConsumer<IngestionOtelStats, Double>) (s, v) -> s.recordViewWriterAckTime(CURRENT_VERSION, v), 25.0,
            VIEW_WRITER_ACK_TIME },
        { (BiConsumer<IngestionOtelStats, Double>) (s, v) -> s.recordProducerEnqueueTime(CURRENT_VERSION, v), 3.0,
            PRODUCER_ENQUEUE_TIME },
        { (BiConsumer<IngestionOtelStats, Double>) (s, v) -> s.recordProducerCompressTime(CURRENT_VERSION, v), 6.0,
            PRODUCER_COMPRESS_TIME },
        { (BiConsumer<IngestionOtelStats, Double>) (s, v) -> s.recordProducerSynchronizeTime(CURRENT_VERSION, v), 14.0,
            PRODUCER_SYNCHRONIZE_TIME }, };
  }

  @Test(dataProvider = "simpleHistogramMetrics")
  public void testSimpleHistogramMetric(
      BiConsumer<IngestionOtelStats, Double> recorder,
      double value,
      IngestionOtelMetricEntity entity) {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (VeniceMetricsRepository localRepo = createOtelEnabledRepo(reader)) {
      IngestionOtelStats stats = createStats(localRepo);
      stats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
      recorder.accept(stats, value);
      validateHistogramPointData(
          reader,
          value,
          value,
          1,
          value,
          buildAttributesWithVersionRole(VersionRole.CURRENT),
          entity.getMetricEntity().getMetricName(),
          TEST_PREFIX);
    }
  }

  @Test
  public void testRecordDcrLookupTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordDcrLookupTime(CURRENT_VERSION, VeniceRecordType.DATA, 9.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        9.0,
        9.0,
        1,
        9.0,
        buildAttributesWithVersionRoleAndSecondEnum(VersionRole.CURRENT, VENICE_RECORD_TYPE, VeniceRecordType.DATA),
        DCR_LOOKUP_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordDcrMergeTime() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordDcrMergeTime(CURRENT_VERSION, VeniceDCROperation.PUT, 11.0);
    validateHistogramPointData(
        inMemoryMetricReader,
        11.0,
        11.0,
        1,
        11.0,
        buildAttributesWithVersionRoleAndSecondEnum(VersionRole.CURRENT, VENICE_DCR_OPERATION, VeniceDCROperation.PUT),
        DCR_MERGE_TIME.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @DataProvider(name = "simpleCounterMetrics", parallel = true)
  public static Object[][] simpleCounterMetrics() {
    return new Object[][] { {
        (BiConsumer<IngestionOtelStats, Integer>) (s, v) -> s.recordStoreMetadataInconsistentCount(CURRENT_VERSION, v),
        1, STORE_METADATA_INCONSISTENT_COUNT },
        { (BiConsumer<IngestionOtelStats, Integer>) (s, v) -> s.recordResubscriptionFailureCount(CURRENT_VERSION, v), 1,
            RESUBSCRIPTION_FAILURE_COUNT },
        { (BiConsumer<IngestionOtelStats, Integer>) (s, v) -> s.recordPartialUpdateCacheHitCount(CURRENT_VERSION, v), 1,
            PARTIAL_UPDATE_CACHE_HIT_COUNT },
        { (BiConsumer<IngestionOtelStats, Integer>) (s, v) -> s
            .recordChecksumVerificationFailureCount(CURRENT_VERSION, v), 1, CHECKSUM_VERIFICATION_FAILURE_COUNT },
        { (BiConsumer<IngestionOtelStats, Integer>) (s, v) -> s.recordBatchPushRecordCountMatch(CURRENT_VERSION, v), 1,
            BATCH_PUSH_RECORD_COUNT_MATCH_COUNT },
        { (BiConsumer<IngestionOtelStats, Integer>) (s, v) -> s.recordBatchPushRecordCountMismatch(CURRENT_VERSION, v),
            1, BATCH_PUSH_RECORD_COUNT_MISMATCH_COUNT },
        { (BiConsumer<IngestionOtelStats, Integer>) (s, v) -> s.recordRecordCountMismatchFailure(CURRENT_VERSION, v), 1,
            RECORD_COUNT_MISMATCH_FAILURE_COUNT } };
  }

  @Test(dataProvider = "simpleCounterMetrics")
  public void testSimpleCounterMetric(
      BiConsumer<IngestionOtelStats, Integer> recorder,
      int value,
      IngestionOtelMetricEntity entity) {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (VeniceMetricsRepository localRepo = createOtelEnabledRepo(reader)) {
      IngestionOtelStats stats = createStats(localRepo);
      stats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
      recorder.accept(stats, value);
      validateLongPointDataFromCounter(
          reader,
          value,
          buildAttributesWithVersionRole(VersionRole.CURRENT),
          entity.getMetricEntity().getMetricName(),
          TEST_PREFIX);
    }
  }

  @Test
  public void testRecordDcrLookupCacheHitCount() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordDcrLookupCacheHitCount(CURRENT_VERSION, VeniceRecordType.REPLICATION_METADATA, 1);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1,
        buildAttributesWithVersionRoleAndSecondEnum(
            VersionRole.CURRENT,
            VENICE_RECORD_TYPE,
            VeniceRecordType.REPLICATION_METADATA),
        DCR_LOOKUP_CACHE_HIT_COUNT.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordBytesConsumedAsUncompressedSize() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordBytesConsumedAsUncompressedSize(CURRENT_VERSION, 2048);
    validateObservableCounterValue(
        inMemoryMetricReader,
        2048,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        BYTES_CONSUMED_AS_UNCOMPRESSED_SIZE.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordValueSize() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordValueSize(CURRENT_VERSION, 512);
    validateHistogramPointData(
        inMemoryMetricReader,
        512.0,
        512.0,
        1,
        512.0,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        RECORD_VALUE_SIZE.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordAssembledSizeRatio() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordAssembledSizeRatio(CURRENT_VERSION, 0.75);
    validateHistogramPointData(
        inMemoryMetricReader,
        0.75,
        0.75,
        1,
        0.75,
        buildAttributesWithVersionRole(VersionRole.CURRENT),
        RECORD_ASSEMBLED_SIZE_RATIO.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testGetTaskCountForRoleCallback() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    String metric = IngestionOtelMetricEntity.INGESTION_TASK_COUNT.getMetricEntity().getMetricName();

    // No tasks registered — liveStateResolver returns null for every role -> no data point emitted.
    assertNoGaugeDataPoint(metric, VersionRole.CURRENT);
    assertNoGaugeDataPoint(metric, VersionRole.FUTURE);
    assertNoGaugeDataPoint(metric, VersionRole.BACKUP);

    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    assertGaugeValue(metric, VersionRole.CURRENT, 1L);
    assertNoGaugeDataPoint(metric, VersionRole.FUTURE);

    ingestionOtelStats.setIngestionTask(FUTURE_VERSION, mockTask);
    assertGaugeValue(metric, VersionRole.FUTURE, 1L);

    ingestionOtelStats.setIngestionTask(BACKUP_VERSION, mockTask);
    assertGaugeValue(metric, VersionRole.BACKUP, 1L);

    ingestionOtelStats.removeIngestionTask(CURRENT_VERSION);
    assertNoGaugeDataPoint(metric, VersionRole.CURRENT);

    ingestionOtelStats.removeIngestionTask(FUTURE_VERSION);
    ingestionOtelStats.removeIngestionTask(BACKUP_VERSION);
    assertNoGaugeDataPoint(metric, VersionRole.FUTURE);
    assertNoGaugeDataPoint(metric, VersionRole.BACKUP);
  }

  // Active-key-count ASYNC_GAUGE: gauge-level wiring tests.
  // The aggregation logic itself lives on StoreIngestionTask.getActiveKeyCount(ReplicaType) and is
  // exercised by ActiveKeyCountTest; tests here mock that method directly and verify the gauge
  // forwards the correct (role, replicaType) and emits its return value.

  @Test
  public void testActiveKeyCountGaugeEmitsViaOtel() {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    when(mockTask.getActiveKeyCount(ReplicaType.LEADER)).thenReturn(150L);
    when(mockTask.getActiveKeyCount(ReplicaType.FOLLOWER)).thenReturn(250L);

    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);

    String metric = ACTIVE_KEY_COUNT.getMetricEntity().getMetricName();
    assertGaugeValueWithReplica(metric, VersionRole.CURRENT, ReplicaType.LEADER, 150L);
    assertGaugeValueWithReplica(metric, VersionRole.CURRENT, ReplicaType.FOLLOWER, 250L);
  }

  @Test
  public void testActiveKeyCountGaugeLiveValueUpdate() {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    when(mockTask.getActiveKeyCount(ReplicaType.LEADER)).thenReturn(100L);

    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);

    String metric = ACTIVE_KEY_COUNT.getMetricEntity().getMetricName();
    assertGaugeValueWithReplica(metric, VersionRole.CURRENT, ReplicaType.LEADER, 100L);

    // Live update: subsequent collection cycles should reflect the new value.
    when(mockTask.getActiveKeyCount(ReplicaType.LEADER)).thenReturn(500L);
    assertGaugeValueWithReplica(metric, VersionRole.CURRENT, ReplicaType.LEADER, 500L);
  }

  @Test
  public void testActiveKeyCountGaugeNegativeOneWhenNoTask() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    String metric = ACTIVE_KEY_COUNT.getMetricEntity().getMetricName();
    // No task for any role — skip-dormant liveness means no data points emitted.
    assertNoGaugeDataPointWithReplica(metric, VersionRole.CURRENT, ReplicaType.LEADER);
    assertNoGaugeDataPointWithReplica(metric, VersionRole.CURRENT, ReplicaType.FOLLOWER);
    assertNoGaugeDataPointWithReplica(metric, VersionRole.FUTURE, ReplicaType.LEADER);
    assertNoGaugeDataPointWithReplica(metric, VersionRole.FUTURE, ReplicaType.FOLLOWER);
    assertNoGaugeDataPointWithReplica(metric, VersionRole.BACKUP, ReplicaType.LEADER);
    assertNoGaugeDataPointWithReplica(metric, VersionRole.BACKUP, ReplicaType.FOLLOWER);
  }

  @Test
  public void testActiveKeyCountGaugeEmitsNegativeOneSentinel() {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    when(mockTask.getActiveKeyCount(any())).thenReturn(-1L);

    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);

    // Task is present but its aggregation reports the "not tracked" sentinel — gauge propagates it.
    String metric = ACTIVE_KEY_COUNT.getMetricEntity().getMetricName();
    assertGaugeValueWithReplica(metric, VersionRole.CURRENT, ReplicaType.LEADER, -1L);
    assertGaugeValueWithReplica(metric, VersionRole.CURRENT, ReplicaType.FOLLOWER, -1L);
  }

  // HLL unique ingested key count ASYNC_GAUGE: gauge-level wiring tests.
  // Aggregation lives on StoreIngestionTask.getEstimatedUniqueIngestedKeyCount(ReplicaType).

  @Test
  public void testGetUniqueIngestedKeyCountForRoleCallback() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    String metric = IngestionOtelMetricEntity.UNIQUE_INGESTED_KEY_COUNT.getMetricEntity().getMetricName();

    // No tasks registered -> no data points emitted.
    assertNoGaugeDataPointWithReplica(metric, VersionRole.CURRENT, ReplicaType.LEADER);
    assertNoGaugeDataPointWithReplica(metric, VersionRole.FUTURE, ReplicaType.LEADER);
    assertNoGaugeDataPointWithReplica(metric, VersionRole.BACKUP, ReplicaType.LEADER);

    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    when(mockTask.getEstimatedUniqueIngestedKeyCount(ReplicaType.LEADER)).thenReturn(30_000L);
    when(mockTask.getEstimatedUniqueIngestedKeyCount(ReplicaType.FOLLOWER)).thenReturn(12_000L);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);

    assertGaugeValueWithReplica(metric, VersionRole.CURRENT, ReplicaType.LEADER, 30_000L);
    assertGaugeValueWithReplica(metric, VersionRole.CURRENT, ReplicaType.FOLLOWER, 12_000L);
    assertNoGaugeDataPointWithReplica(metric, VersionRole.FUTURE, ReplicaType.LEADER);

    ingestionOtelStats.removeIngestionTask(CURRENT_VERSION);
    assertNoGaugeDataPointWithReplica(metric, VersionRole.CURRENT, ReplicaType.LEADER);
  }

  // OTel disabled

  @Test
  public void testNoMetricsRecordedWhenOtelDisabled() {
    InMemoryMetricReader disabledMetricReader = InMemoryMetricReader.create();
    try (VeniceMetricsRepository disabledMetricsRepository = new VeniceMetricsRepository(
        new VeniceMetricsConfig.Builder().setMetricEntities(SERVER_METRIC_ENTITIES)
            .setEmitOtelMetrics(false)
            .setOtelAdditionalMetricsReader(disabledMetricReader)
            .build())) {
      IngestionOtelStats stats =
          new IngestionOtelStats(disabledMetricsRepository, STORE_NAME, CLUSTER_NAME, LOCAL_REGION, true, true, true);
      stats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
      stats.recordRecordsConsumed(CURRENT_VERSION, ReplicaType.LEADER, 10);
      stats.recordIngestionTime(CURRENT_VERSION, 50.0);
      stats.recordRtRecordsConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 5);
      stats.recordRtBytesConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 1024);
      // New metrics should also not record when disabled
      stats.recordConsumerQueuePutTime(CURRENT_VERSION, 10.0);
      stats.recordUnexpectedMessageCount(CURRENT_VERSION, 1);
      stats.recordKeySize(CURRENT_VERSION, 100);
      assertEquals(disabledMetricReader.collectAllMetrics().size(), 0, "No metrics when OTel disabled");
    }
  }

  // ASYNC_GAUGE state management

  @Test
  public void testSetAndRemoveIngestionTask() {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    ingestionOtelStats.removeIngestionTask(CURRENT_VERSION);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, null); // null ignored, no exception
  }

  @Test
  public void testSetIngestionTaskForMultipleVersions() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mock(StoreIngestionTask.class));
    ingestionOtelStats.setIngestionTask(FUTURE_VERSION, mock(StoreIngestionTask.class));
    ingestionOtelStats.setIngestionTask(BACKUP_VERSION, mock(StoreIngestionTask.class));
    ingestionOtelStats.removeIngestionTask(BACKUP_VERSION);
    ingestionOtelStats.removeIngestionTask(CURRENT_VERSION);
    ingestionOtelStats.removeIngestionTask(FUTURE_VERSION);
  }

  @Test
  public void testPushTimeoutGaugeStateManagement() {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    // Production lifecycle: setIngestionTask precedes any setIngestionTaskPushTimeoutGauge.
    // The race-guard in setIngestionTaskPushTimeoutGauge silently no-ops when no task is registered.
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    ingestionOtelStats.setIngestionTask(FUTURE_VERSION, mockTask);
    ingestionOtelStats.setIngestionTaskPushTimeoutGauge(CURRENT_VERSION, 1);
    ingestionOtelStats.setIngestionTaskPushTimeoutGauge(CURRENT_VERSION, 0);
    ingestionOtelStats.setIngestionTaskPushTimeoutGauge(FUTURE_VERSION, 1);
    ingestionOtelStats.removeIngestionTask(FUTURE_VERSION);
  }

  @Test
  public void testIdleTimeStateManagement() {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    // Production lifecycle: setIngestionTask precedes any recordIdleTime.
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    ingestionOtelStats.setIngestionTask(FUTURE_VERSION, mockTask);
    ingestionOtelStats.recordIdleTime(CURRENT_VERSION, 5000);
    ingestionOtelStats.recordIdleTime(CURRENT_VERSION, 10000);
    ingestionOtelStats.recordIdleTime(FUTURE_VERSION, 3000);
    ingestionOtelStats.removeIngestionTask(CURRENT_VERSION);
  }

  @Test
  public void testRemoveIngestionTaskCleansUpAllState() {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    ingestionOtelStats.setIngestionTaskPushTimeoutGauge(CURRENT_VERSION, 1);
    ingestionOtelStats.recordIdleTime(CURRENT_VERSION, 5000);
    ingestionOtelStats.removeIngestionTask(CURRENT_VERSION);
    // Can re-add state after removal
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    ingestionOtelStats.setIngestionTaskPushTimeoutGauge(CURRENT_VERSION, 0);
    ingestionOtelStats.recordIdleTime(CURRENT_VERSION, 0);
  }

  @Test
  public void testVersionRoleClassificationForAsyncGauges() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    assertEquals(
        IngestionOtelStats.classifyVersion(CURRENT_VERSION, ingestionOtelStats.getVersionInfo()),
        VersionRole.CURRENT);
    assertEquals(
        IngestionOtelStats.classifyVersion(FUTURE_VERSION, ingestionOtelStats.getVersionInfo()),
        VersionRole.FUTURE);
    assertEquals(
        IngestionOtelStats.classifyVersion(BACKUP_VERSION, ingestionOtelStats.getVersionInfo()),
        VersionRole.BACKUP);
    assertEquals(
        IngestionOtelStats.classifyVersion(NON_EXISTING_VERSION, ingestionOtelStats.getVersionInfo()),
        VersionRole.BACKUP);
  }

  @Test
  public void testMultipleIdleTimeUpdates() {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    // Register tasks first to satisfy the race-guard in recordIdleTime.
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    ingestionOtelStats.setIngestionTask(FUTURE_VERSION, mockTask);
    ingestionOtelStats.setIngestionTask(BACKUP_VERSION, mockTask);
    for (int i = 1; i <= 10; i++) {
      ingestionOtelStats.recordIdleTime(CURRENT_VERSION, i * 1000L);
    }
    ingestionOtelStats.recordIdleTime(CURRENT_VERSION, 15000);
    ingestionOtelStats.recordIdleTime(FUTURE_VERSION, 8000);
    ingestionOtelStats.recordIdleTime(BACKUP_VERSION, 12000);
  }

  @Test
  public void testPushTimeoutGaugeToggle() {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    for (int i = 0; i < 5; i++) {
      ingestionOtelStats.setIngestionTaskPushTimeoutGauge(CURRENT_VERSION, 1);
      ingestionOtelStats.setIngestionTaskPushTimeoutGauge(CURRENT_VERSION, 0);
    }
  }

  @Test
  public void testCloseMethod() throws Exception {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    ingestionOtelStats.setIngestionTask(FUTURE_VERSION, mockTask);
    ingestionOtelStats.setIngestionTaskPushTimeoutGauge(CURRENT_VERSION, 1);
    ingestionOtelStats.recordIdleTime(CURRENT_VERSION, 5000);
    ingestionOtelStats.recordRtRecordsConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 5);
    ingestionOtelStats.recordRtBytesConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 512);

    assertTrue(getIngestionTasksByVersion(ingestionOtelStats).containsKey(CURRENT_VERSION));
    assertTrue(getPushTimeoutByVersion(ingestionOtelStats).containsKey(CURRENT_VERSION));
    assertTrue(getIdleTimeByVersion(ingestionOtelStats).containsKey(CURRENT_VERSION));
    assertFalse(getRtRecordsConsumedByRegion(ingestionOtelStats).isEmpty());
    assertFalse(getRtBytesConsumedByRegion(ingestionOtelStats).isEmpty());

    ingestionOtelStats.close();

    assertTrue(getIngestionTasksByVersion(ingestionOtelStats).isEmpty(), "ingestionTasksByVersion should be cleared");
    assertTrue(getPushTimeoutByVersion(ingestionOtelStats).isEmpty(), "pushTimeoutByVersion should be cleared");
    assertTrue(getIdleTimeByVersion(ingestionOtelStats).isEmpty(), "idleTimeByVersion should be cleared");
    assertTrue(
        getRtRecordsConsumedByRegion(ingestionOtelStats).isEmpty(),
        "rtRecordsConsumedByRegion should be cleared");
    assertTrue(getRtBytesConsumedByRegion(ingestionOtelStats).isEmpty(), "rtBytesConsumedByRegion should be cleared");

    // After close, can set new state
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    ingestionOtelStats.setIngestionTaskPushTimeoutGauge(CURRENT_VERSION, 0);
    ingestionOtelStats.recordIdleTime(CURRENT_VERSION, 0);
  }

  @Test
  public void testDeterministicBackupVersionSelection() throws Exception {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    int currentVersion = 5;
    int futureVersion = 6;
    int[] backupVersions = { 4, 1, 3 };

    ingestionOtelStats.updateVersionInfo(currentVersion, futureVersion);
    ingestionOtelStats.setIngestionTask(currentVersion, mockTask);
    ingestionOtelStats.setIngestionTask(futureVersion, mockTask);
    for (int version: backupVersions) {
      ingestionOtelStats.setIngestionTask(version, mockTask);
    }

    // Access private fields to call the shared static getVersionForRole utility
    Field tasksField = IngestionOtelStats.class.getDeclaredField("ingestionTasksByVersion");
    tasksField.setAccessible(true);
    @SuppressWarnings("unchecked")
    Map<Integer, ?> tasksByVersion = (Map<Integer, ?>) tasksField.get(ingestionOtelStats);

    Field versionInfoField = IngestionOtelStats.class.getDeclaredField("versionInfo");
    versionInfoField.setAccessible(true);

    // Helper to resolve backup version from current volatile state
    ReflectiveResolveBackup resolveBackup = () -> OtelVersionedStatsUtils.getVersionForRole(
        VersionRole.BACKUP,
        (OtelVersionedStatsUtils.VersionInfo) versionInfoField.get(ingestionOtelStats),
        tasksByVersion.keySet());

    assertEquals(resolveBackup.resolve(), 1, "Should return smallest backup (1)");

    ingestionOtelStats.removeIngestionTask(1);
    assertEquals(resolveBackup.resolve(), 3, "After removing 1, should return 3");

    ingestionOtelStats.removeIngestionTask(3);
    assertEquals(resolveBackup.resolve(), 4, "After removing 3, should return 4");

    ingestionOtelStats.removeIngestionTask(4);
    assertEquals(resolveBackup.resolve(), NON_EXISTING_VERSION, "No backups -> NON_EXISTING_VERSION");
  }

  @Test
  public void testGetPushTimeoutCountForRoleCallback() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    String metric = IngestionOtelMetricEntity.INGESTION_TASK_PUSH_TIMEOUT_COUNT.getMetricEntity().getMetricName();

    // No push-timeout entries yet -> liveStateResolver returns null -> no data point emitted.
    assertNoGaugeDataPoint(metric, VersionRole.CURRENT);
    assertNoGaugeDataPoint(metric, VersionRole.FUTURE);
    assertNoGaugeDataPoint(metric, VersionRole.BACKUP);

    // setIngestionTaskPushTimeoutGauge is gated on task-registration (race guard against
    // post-removeIngestionTask re-inserts) — register tasks first to mirror production lifecycle.
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    ingestionOtelStats.setIngestionTask(FUTURE_VERSION, mockTask);

    ingestionOtelStats.setIngestionTaskPushTimeoutGauge(CURRENT_VERSION, 1);
    assertGaugeValue(metric, VersionRole.CURRENT, 1L);
    assertNoGaugeDataPoint(metric, VersionRole.FUTURE);

    ingestionOtelStats.setIngestionTaskPushTimeoutGauge(FUTURE_VERSION, 1);
    assertGaugeValue(metric, VersionRole.FUTURE, 1L);

    // Setting the value to 0 is different from having no entry: the entry is present (value 0)
    // so the gauge emits 0.
    ingestionOtelStats.setIngestionTaskPushTimeoutGauge(CURRENT_VERSION, 0);
    assertGaugeValue(metric, VersionRole.CURRENT, 0L);

    // No backup version in versionInfo -> no data point emitted for BACKUP.
    assertNoGaugeDataPoint(metric, VersionRole.BACKUP);
  }

  @Test
  public void testGetIdleTimeForRoleCallback() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    String metric = IngestionOtelMetricEntity.CONSUMER_IDLE_TIME.getMetricEntity().getMetricName();

    // No idle-time entries yet -> liveStateResolver returns null -> no data point emitted.
    assertNoGaugeDataPoint(metric, VersionRole.CURRENT);

    // recordIdleTime is gated on task-registration (race guard against post-removeIngestionTask
    // re-inserts) — register tasks first to mirror production lifecycle.
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    ingestionOtelStats.setIngestionTask(CURRENT_VERSION, mockTask);
    ingestionOtelStats.setIngestionTask(FUTURE_VERSION, mockTask);

    ingestionOtelStats.recordIdleTime(CURRENT_VERSION, 5000L);
    assertGaugeValue(metric, VersionRole.CURRENT, 5000L);

    ingestionOtelStats.recordIdleTime(CURRENT_VERSION, 10000L);
    assertGaugeValue(metric, VersionRole.CURRENT, 10000L);

    ingestionOtelStats.recordIdleTime(FUTURE_VERSION, 3000L);
    assertGaugeValue(metric, VersionRole.FUTURE, 3000L);

    assertNoGaugeDataPoint(metric, VersionRole.BACKUP);
  }

  @Test
  public void testGetIdleTimeForBackupRole() {
    StoreIngestionTask mockTask = mock(StoreIngestionTask.class);
    int currentVersion = 5;
    int futureVersion = 6;
    int backupVersion = 1;

    ingestionOtelStats.updateVersionInfo(currentVersion, futureVersion);
    ingestionOtelStats.setIngestionTask(backupVersion, mockTask);

    String metric = IngestionOtelMetricEntity.CONSUMER_IDLE_TIME.getMetricEntity().getMetricName();
    assertNoGaugeDataPoint(metric, VersionRole.BACKUP);

    ingestionOtelStats.recordIdleTime(backupVersion, 7000L);
    assertGaugeValue(metric, VersionRole.BACKUP, 7000L);
  }

  // RT region metrics

  @Test
  public void testRecordRtRecordsConsumed() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordRtRecordsConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 10);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        10,
        buildAttributesWithRegion(VersionRole.CURRENT, REMOTE_REGION, LOCAL_REGION, VeniceRegionLocality.REMOTE),
        RT_RECORDS_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRecordRtBytesConsumed() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordRtBytesConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 2048);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        2048,
        buildAttributesWithRegion(VersionRole.CURRENT, REMOTE_REGION, LOCAL_REGION, VeniceRegionLocality.REMOTE),
        RT_BYTES_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRtMetricsMultipleRegionCombinations() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    // Record from local region
    ingestionOtelStats.recordRtRecordsConsumed(CURRENT_VERSION, LOCAL_REGION, VeniceRegionLocality.LOCAL, 5);
    ingestionOtelStats.recordRtBytesConsumed(CURRENT_VERSION, LOCAL_REGION, VeniceRegionLocality.LOCAL, 512);
    // Record from remote region
    ingestionOtelStats.recordRtRecordsConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 3);
    ingestionOtelStats.recordRtBytesConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 1024);

    // Validate local region data points
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        5,
        buildAttributesWithRegion(VersionRole.CURRENT, LOCAL_REGION, LOCAL_REGION, VeniceRegionLocality.LOCAL),
        RT_RECORDS_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        512,
        buildAttributesWithRegion(VersionRole.CURRENT, LOCAL_REGION, LOCAL_REGION, VeniceRegionLocality.LOCAL),
        RT_BYTES_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);

    // Validate remote region data points
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        3,
        buildAttributesWithRegion(VersionRole.CURRENT, REMOTE_REGION, LOCAL_REGION, VeniceRegionLocality.REMOTE),
        RT_RECORDS_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1024,
        buildAttributesWithRegion(VersionRole.CURRENT, REMOTE_REGION, LOCAL_REGION, VeniceRegionLocality.REMOTE),
        RT_BYTES_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRtMetricsNoNpeWhenOtelDisabled() {
    NoOpIngestionOtelStats noOpStats = NoOpIngestionOtelStats.INSTANCE;
    // Should not throw NPE
    noOpStats.recordRtRecordsConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 10);
    noOpStats.recordRtBytesConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 1024);
  }

  @Test
  public void testRtMetricsAccumulation() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    // Record from the same region multiple times — counter should accumulate
    ingestionOtelStats.recordRtRecordsConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 3);
    ingestionOtelStats.recordRtRecordsConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 7);
    ingestionOtelStats.recordRtBytesConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 100);
    ingestionOtelStats.recordRtBytesConsumed(CURRENT_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 200);

    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        10,
        buildAttributesWithRegion(VersionRole.CURRENT, REMOTE_REGION, LOCAL_REGION, VeniceRegionLocality.REMOTE),
        RT_RECORDS_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        300,
        buildAttributesWithRegion(VersionRole.CURRENT, REMOTE_REGION, LOCAL_REGION, VeniceRegionLocality.REMOTE),
        RT_BYTES_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  @Test
  public void testRtMetricsFutureVersionRole() {
    ingestionOtelStats.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
    ingestionOtelStats.recordRtRecordsConsumed(FUTURE_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 5);
    ingestionOtelStats.recordRtBytesConsumed(FUTURE_VERSION, REMOTE_REGION, VeniceRegionLocality.REMOTE, 1024);

    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        5,
        buildAttributesWithRegion(VersionRole.FUTURE, REMOTE_REGION, LOCAL_REGION, VeniceRegionLocality.REMOTE),
        RT_RECORDS_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
    validateLongPointDataFromCounter(
        inMemoryMetricReader,
        1024,
        buildAttributesWithRegion(VersionRole.FUTURE, REMOTE_REGION, LOCAL_REGION, VeniceRegionLocality.REMOTE),
        RT_BYTES_CONSUMED.getMetricEntity().getMetricName(),
        TEST_PREFIX);
  }

  // Async-gauge assertion helpers

  private void assertGaugeValue(String metric, VersionRole role, long expected) {
    LongPointData point = OpenTelemetryDataTestUtils.getLongPointDataFromGaugeIfPresent(
        inMemoryMetricReader.collectAllMetrics(),
        metric,
        TEST_PREFIX,
        buildAttributesWithVersionRole(role));
    assertNotNull(point, metric + " @ " + role + " must emit a data point");
    assertEquals(point.getValue(), expected, metric + " @ " + role);
  }

  private void assertNoGaugeDataPoint(String metric, VersionRole role) {
    LongPointData point = OpenTelemetryDataTestUtils.getLongPointDataFromGaugeIfPresent(
        inMemoryMetricReader.collectAllMetrics(),
        metric,
        TEST_PREFIX,
        buildAttributesWithVersionRole(role));
    assertNull(point, metric + " @ " + role + " must not emit a data point");
  }

  private void assertGaugeValueWithReplica(String metric, VersionRole role, ReplicaType replica, long expected) {
    LongPointData point = OpenTelemetryDataTestUtils.getLongPointDataFromGaugeIfPresent(
        inMemoryMetricReader.collectAllMetrics(),
        metric,
        TEST_PREFIX,
        buildAttributesWithVersionRoleAndReplicaType(role, replica));
    assertNotNull(point, metric + " @ " + role + "/" + replica + " must emit a data point");
    assertEquals(point.getValue(), expected, metric + " @ " + role + "/" + replica);
  }

  private void assertNoGaugeDataPointWithReplica(String metric, VersionRole role, ReplicaType replica) {
    LongPointData point = OpenTelemetryDataTestUtils.getLongPointDataFromGaugeIfPresent(
        inMemoryMetricReader.collectAllMetrics(),
        metric,
        TEST_PREFIX,
        buildAttributesWithVersionRoleAndReplicaType(role, replica));
    assertNull(point, metric + " @ " + role + "/" + replica + " must not emit a data point");
  }

  // Attribute builders

  private Attributes buildAttributesWithVersionRole(VersionRole versionRole) {
    return Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), STORE_NAME)
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), CLUSTER_NAME)
        .put(VENICE_VERSION_ROLE.getDimensionNameInDefaultFormat(), versionRole.getDimensionValue())
        .build();
  }

  private Attributes buildAttributesWithVersionRoleAndReplicaType(VersionRole versionRole, ReplicaType replicaType) {
    return Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), STORE_NAME)
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), CLUSTER_NAME)
        .put(VENICE_VERSION_ROLE.getDimensionNameInDefaultFormat(), versionRole.getDimensionValue())
        .put(VENICE_REPLICA_TYPE.getDimensionNameInDefaultFormat(), replicaType.getDimensionValue())
        .build();
  }

  private Attributes buildAttributesWithVersionRoleAndDcrEvent(VersionRole versionRole, VeniceDCREvent event) {
    return Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), STORE_NAME)
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), CLUSTER_NAME)
        .put(VENICE_VERSION_ROLE.getDimensionNameInDefaultFormat(), versionRole.getDimensionValue())
        .put(VENICE_DCR_EVENT.getDimensionNameInDefaultFormat(), event.getDimensionValue())
        .build();
  }

  private Attributes buildAttributesWithComponents(
      VersionRole versionRole,
      VeniceIngestionSourceComponent sourceComponent,
      VeniceIngestionDestinationComponent destComponent) {
    return Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), STORE_NAME)
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), CLUSTER_NAME)
        .put(VENICE_VERSION_ROLE.getDimensionNameInDefaultFormat(), versionRole.getDimensionValue())
        .put(VENICE_INGESTION_SOURCE_COMPONENT.getDimensionNameInDefaultFormat(), sourceComponent.getDimensionValue())
        .put(
            VENICE_INGESTION_DESTINATION_COMPONENT.getDimensionNameInDefaultFormat(),
            destComponent.getDimensionValue())
        .build();
  }

  private Attributes buildAttributesWithRegion(
      VersionRole versionRole,
      String sourceRegion,
      String destRegion,
      VeniceRegionLocality regionLocality) {
    return Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), STORE_NAME)
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), CLUSTER_NAME)
        .put(VENICE_SOURCE_REGION.getDimensionNameInDefaultFormat(), sourceRegion)
        .put(VENICE_DESTINATION_REGION.getDimensionNameInDefaultFormat(), destRegion)
        .put(VENICE_VERSION_ROLE.getDimensionNameInDefaultFormat(), versionRole.getDimensionValue())
        .put(VENICE_REGION_LOCALITY.getDimensionNameInDefaultFormat(), regionLocality.getDimensionValue())
        .build();
  }

  private Attributes buildAttributesWithVersionRoleAndSecondEnum(
      VersionRole versionRole,
      VeniceMetricsDimensions dimension,
      VeniceDimensionInterface dimensionValue) {
    return Attributes.builder()
        .put(VENICE_STORE_NAME.getDimensionNameInDefaultFormat(), STORE_NAME)
        .put(VENICE_CLUSTER_NAME.getDimensionNameInDefaultFormat(), CLUSTER_NAME)
        .put(VENICE_VERSION_ROLE.getDimensionNameInDefaultFormat(), versionRole.getDimensionValue())
        .put(dimension.getDimensionNameInDefaultFormat(), dimensionValue.getDimensionValue())
        .build();
  }

  // Reflection helpers

  @SuppressWarnings("unchecked")
  private Map<Integer, StoreIngestionTask> getIngestionTasksByVersion(IngestionOtelStats stats) throws Exception {
    Field field = IngestionOtelStats.class.getDeclaredField("ingestionTasksByVersion");
    field.setAccessible(true);
    return (Map<Integer, StoreIngestionTask>) field.get(stats);
  }

  @SuppressWarnings("unchecked")
  private Map<Integer, Integer> getPushTimeoutByVersion(IngestionOtelStats stats) throws Exception {
    Field field = IngestionOtelStats.class.getDeclaredField("pushTimeoutByVersion");
    field.setAccessible(true);
    return (Map<Integer, Integer>) field.get(stats);
  }

  @SuppressWarnings("unchecked")
  private Map<Integer, ?> getIdleTimeByVersion(IngestionOtelStats stats) throws Exception {
    Field field = IngestionOtelStats.class.getDeclaredField("idleTimeByVersion");
    field.setAccessible(true);
    return (Map<Integer, ?>) field.get(stats);
  }

  @SuppressWarnings("unchecked")
  private Map<String, ?> getRtRecordsConsumedByRegion(IngestionOtelStats stats) throws Exception {
    Field field = IngestionOtelStats.class.getDeclaredField("rtRecordsConsumedByRegion");
    field.setAccessible(true);
    return (Map<String, ?>) field.get(stats);
  }

  @SuppressWarnings("unchecked")
  private Map<String, ?> getRtBytesConsumedByRegion(IngestionOtelStats stats) throws Exception {
    Field field = IngestionOtelStats.class.getDeclaredField("rtBytesConsumedByRegion");
    field.setAccessible(true);
    return (Map<String, ?>) field.get(stats);
  }

  /** Functional interface for reflective backup version resolution in tests. */
  @FunctionalInterface
  private interface ReflectiveResolveBackup {
    int resolve() throws Exception;
  }

  /**
   * Verifies that ingestion ASYNC_COUNTER_FOR_HIGH_PERF_CASES metrics produce correct data
   * across multiple collection intervals under both DELTA and CUMULATIVE temporality.
   */
  @Test
  public void testRecordsConsumedMultiCollection() {
    OpenTelemetryDataTestUtils.validateAsyncCounterMultiCollection(
        TEST_PREFIX,
        SERVER_METRIC_ENTITIES,
        INGESTION_RECORDS_CONSUMED.getMetricEntity().getMetricName(),
        buildAttributesWithVersionRoleAndReplicaType(VersionRole.CURRENT, ReplicaType.LEADER),
        repo -> {
          IngestionOtelStats s = createStats(repo);
          s.updateVersionInfo(CURRENT_VERSION, FUTURE_VERSION);
          return n -> s.recordRecordsConsumed(CURRENT_VERSION, ReplicaType.LEADER, (int) n);
        },
        new long[] { 500, 100, 800 });
  }
}
