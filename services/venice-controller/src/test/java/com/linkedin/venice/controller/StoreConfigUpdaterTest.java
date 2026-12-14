package com.linkedin.venice.controller;

import static com.linkedin.venice.controllerapi.ControllerApiConstants.ACCESS_CONTROLLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.AUTO_SCHEMA_REGISTER_FOR_PUSHJOB_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.BACKUP_STRATEGY;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.BACKUP_VERSION_RETENTION_MS;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.BATCH_GET_LIMIT;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.BOOTSTRAP_TO_ONLINE_TIMEOUT_IN_HOURS;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.CLIENT_DECOMPRESSION_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.COMPRESSION_STRATEGY;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.DISABLE_META_STORE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.ENABLE_READS;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.ENABLE_WRITES;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.HYBRID_STORE_DISK_QUOTA_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.LARGEST_USED_VERSION_NUMBER;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.MIGRATION_DUPLICATE_STORE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.NATIVE_REPLICATION_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.NATIVE_REPLICATION_SOURCE_FABRIC;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.NUM_VERSIONS_TO_PRESERVE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.OWNER;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.PUB_SUB_ENCRYPTION_KEY_URN;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.PUSH_STREAM_SOURCE_ADDRESS;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.READ_COMPUTATION_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.REPLICATION_FACTOR;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.REPLICATION_METADATA_PROTOCOL_VERSION_ID;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.SEPARATE_REAL_TIME_TOPIC_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.STORAGE_NODE_READ_QUOTA_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.STORAGE_QUOTA_IN_BYTE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.TARGET_REGION_PROMOTED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.TTL_REPUSH_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.VENICE_UNITS;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.WORKLOAD_TYPE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.WRITE_QUOTA_ENABLED;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.compression.CompressionStrategy;
import com.linkedin.venice.controller.kafka.protocol.admin.AdminOperation;
import com.linkedin.venice.controller.kafka.protocol.admin.UpdateStore;
import com.linkedin.venice.controller.storeconfig.StoreConfigUpdater;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceHttpException;
import com.linkedin.venice.helix.StoragePersonaRepository;
import com.linkedin.venice.helix.ZkRoutersClusterManager;
import com.linkedin.venice.hooks.StoreLifecycleHooks;
import com.linkedin.venice.meta.BackupStrategy;
import com.linkedin.venice.meta.ETLStoreConfigImpl;
import com.linkedin.venice.meta.ExternalStorageReadMode;
import com.linkedin.venice.meta.HybridStoreConfigImpl;
import com.linkedin.venice.meta.IngestionPauseMode;
import com.linkedin.venice.meta.LifecycleHooksRecord;
import com.linkedin.venice.meta.LifecycleHooksRecordImpl;
import com.linkedin.venice.meta.StorageMode;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.VeniceETLStrategy;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionImpl;
import com.linkedin.venice.pubsub.PubSubTopicRepository;
import com.linkedin.venice.pubsub.manager.TopicManager;
import com.linkedin.venice.schema.SchemaEntry;
import com.linkedin.venice.utils.ConfigCommonUtils;
import com.linkedin.venice.utils.TestUtils;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.VeniceProperties;
import com.linkedin.venice.utils.locks.ClusterLockManager;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


/**
 * Safety-net coverage for the upcoming dedup of {@link StoreConfigUpdater#applyOnChild} and
 * {@link StoreConfigUpdater#applyOnParent}. The future refactor will collapse the ~24 trivial
 * scalar fields below into a single descriptor table; these tests lock in the parent admin-message
 * round-trip, the child admin-setter call, and the parent/child symmetry for that exact field set
 * so any wiring drift introduced by the dedup fails loudly.
 *
 * <p>Carve-outs (intentionally NOT covered here, because they are asymmetric or guarded by extra
 * logic — kept on existing dedicated tests): hybrid-config merge, partitioner merge + parent
 * class-load probe, read-quota cluster check, partitionCount preCheck, currentVersion (asymmetric
 * onlyParentRegionFilter arg), storeMigration legacy alias, writeComputationEnabled /
 * chunkingEnabled / rmdChunkingEnabled (parent routes through ParentControllerConfigUpdateUtils),
 * activeActiveReplicationEnabled (amp-factor cross-check), latestSupersetSchemaId (parent
 * value-schema validation), min/maxCompactionLagSeconds (parent throws on max<min),
 * ingestionPauseMode/regions, storeViews / viewName family, storagePersona, the ETL block, and
 * every child-only field that routes through {@code storeMetadataUpdate} (compaction*,
 * max*RecordSizeBytes, unusedSchemaDeletionEnabled, blob*, nearlineProducer*, targetSwap*,
 * isDavinciHeartbeatReported, globalRtDivEnabled, ttlRepushEnabled, enumSchemaEvolutionAllowed,
 * flinkVeniceViewsEnabled, previousCurrentVersion, storageMode, externalStorageReadMode,
 * largestUsedRTVersionNumber).
 *
 * <p>Quirks the descriptor table locks in — naming mismatches a naive dedup would silently get
 * wrong, so they live as explicit columns rather than as derived defaults:
 * <ul>
 *   <li><b>{@code autoSchemaRegisterPushJobEnabled} has three different spellings.</b> The
 *       params setter is {@code UpdateStoreQueryParams.setAutoSchemaPushJobEnabled} (no
 *       "Register"), the admin setter is {@code VeniceHelixAdmin.setAutoSchemaRegisterPushJobEnabled},
 *       and the Avro field is {@code UpdateStore.schemaAutoRegisterFromPushJobEnabled}. A
 *       generated descriptor that assumed name parity would fail to resolve any of these.</li>
 *   <li><b>{@code AUTO_SCHEMA_REGISTER_FOR_PUSHJOB_ENABLED} has a typo'd value.</b> The constant
 *       name reads "register_for_pushjob", but the string value is
 *       {@code "auto_auto_register_for_pushjob_enabled"} — the user-facing key has a doubled
 *       "auto_". The constant name doesn't hint at it; only the literal value does. Renaming the
 *       value would be a breaking API change, so the descriptor pins it as-is.</li>
 *   <li><b>{@code compressionStrategy} and {@code backupStrategy} cross an enum→int boundary at
 *       the parent.</b> The params and child-side admin setters both take the enum, but the
 *       parent stores {@code compressionStrategy.getValue()} (a custom int code) and
 *       {@code backupStrategy.ordinal()} (the JVM-assigned int) into the Avro message. So the
 *       descriptor carries different {@code parentExpected} (the int) and {@code childExpectedArg}
 *       (the enum) values for the same logical field.</li>
 *   <li><b>{@code setLargestUsedVersionNumber} (params) ↔ {@code setStoreLargestUsedVersion}
 *       (admin).</b> The params setter has the "Number" suffix; the admin setter drops it and
 *       gains a "Store" prefix. A descriptor that derived one name from the other by stripping a
 *       common prefix/suffix would miss this.</li>
 * </ul>
 */
public class StoreConfigUpdaterTest extends AbstractTestVeniceParentHelixAdmin {
  @Test(dataProvider = "metaStoreControlValues")
  public void testMetaStoreControlPreservesExplicitValueAndRegionInAdminMessage(boolean disable) {
    String storeName = "metadata-control";
    doReturn(TestUtils.createTestStore(storeName, "owner", 1L)).when(internalAdmin).getStore(clusterName, storeName);
    doReturn("parent-region").when(internalAdmin).getRegionName();
    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setDisableMetaStore(disable).setRegionsFilter(regionName));

    UpdateStore message = captureLastUpdateStore();
    assertEquals(message.disableMetaStore, disable);
    assertEquals(message.regionsFilter.toString(), regionName);
    assertTrue(message.updatedConfigsList.stream().anyMatch(DISABLE_META_STORE::contentEquals));
    assertFalse(message.replicateAllConfigs);
    verify(veniceWriter)
        .put(any(), any(), org.mockito.ArgumentMatchers.anyInt(), any(), any(), anyLong(), any(), any(), any(), any());
  }

  @Test
  public void testMetadataEnableRejectsUnknownRegionsAndRequiresDisabledParentInScope() {
    String storeName = "disabled-metadata";
    Store regular = TestUtils.createTestStore(storeName, "owner", 1L);
    regular.setStoreMetaSystemStoreExplicitlyDisabled(true);
    doReturn(regular).when(internalAdmin).getStore(clusterName, storeName);
    doReturn("parent-region").when(internalAdmin).getRegionName();
    parentAdmin.initStorageCluster(clusterName);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setDisableMetaStore(false);
    assertTrue(
        expectThrows(
            VeniceHttpException.class,
            () -> parentAdmin.updateStore(clusterName, storeName, params.setRegionsFilter("unknown-region")))
            .getMessage()
            .contains("Unknown or empty metadata enable regions"));
    assertTrue(
        expectThrows(
            VeniceHttpException.class,
            () -> parentAdmin.updateStore(clusterName, storeName, params.setRegionsFilter(regionName))).getMessage()
            .contains("Include parent region"));
    verify(veniceWriter, never())
        .put(any(), any(), org.mockito.ArgumentMatchers.anyInt(), any(), any(), anyLong(), any(), any(), any(), any());
  }

  @DataProvider(name = "metaStoreControlValues")
  public Object[][] metaStoreControlValues() {
    return new Object[][] { { true }, { false } };
  }

  @Test(dataProvider = "metaStoreControlValues")
  public void testDirectMetadataEnableRequiresAStandaloneController(boolean multiRegion) {
    String name = "standalone-metadata";
    VeniceHelixAdmin admin = newChildAdminMock(name);
    HelixVeniceClusterResources resources = admin.getHelixVeniceClusterResources(clusterName);
    VeniceControllerClusterConfig config = resources.getConfig();
    doReturn(config).when(admin).getControllerConfig(clusterName);
    doReturn(multiRegion).when(config).isMultiRegion();
    doReturn(new ClusterLockManager(clusterName)).when(resources).getClusterLockManager();
    doCallRealMethod().when(admin).updateStore(eq(clusterName), eq(name), any());

    UpdateStoreQueryParams enable = new UpdateStoreQueryParams().setDisableMetaStore(false);
    if (multiRegion) {
      expectThrows(VeniceHttpException.class, () -> admin.updateStore(clusterName, name, enable));
    } else {
      admin.updateStore(clusterName, name, enable);
    }
    verify(admin, times(multiRegion ? 0 : 1)).clearMetaSystemStoreExplicitDisable(clusterName, name);
  }

  @Test(dataProvider = "metaStoreControlValues")
  public void testMetaStoreControlChangesOnlyMatchingRegionAndUnrelatedUpdatePreservesIntent(boolean disable) {
    String storeName = "regional-metadata-control";
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    Store store = admin.getStore(clusterName, storeName);
    store.setStoreMetaSystemStoreExplicitlyDisabled(!disable);
    store.setStoreMetaSystemStoreEnabled(disable);
    VeniceControllerMultiClusterConfig multi = admin.getMultiClusterConfigs();
    doReturn("selected-child").when(multi).getRegionName();
    doAnswer(invocation -> {
      invocation.getArgument(2, VeniceHelixAdmin.StoreMetadataOperation.class).update(store, null);
      return null;
    }).when(admin).storeMetadataUpdate(eq(clusterName), eq(storeName), any());
    doCallRealMethod().when(admin).disableMetaSystemStore(clusterName, storeName);
    doCallRealMethod().when(admin).clearMetaSystemStoreExplicitDisable(clusterName, storeName);
    UpdateStoreQueryParams params =
        new UpdateStoreQueryParams().setDisableMetaStore(disable).setRegionsFilter("other-child");

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);
    assertEquals(store.isStoreMetaSystemStoreExplicitlyDisabled(), !disable);
    params.setRegionsFilter("selected-child");
    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);
    assertEquals(store.isStoreMetaSystemStoreExplicitlyDisabled(), disable);
    assertFalse(store.isStoreMetaSystemStoreEnabled(), "clearing intent must not enable metadata before RT setup");
    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, new UpdateStoreQueryParams().setOwner("new-owner"));
    assertEquals(store.isStoreMetaSystemStoreExplicitlyDisabled(), disable);
  }

  @Test
  public void testMigrationComputeReusesImportedSuperset() {
    String storeName = "migration-compute";
    Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(true).when(internalAdmin).isStoreMigrationDestination(clusterName, storeName);
    SchemaEntry initial = new SchemaEntry(
        274,
        "{\"type\":\"record\",\"name\":\"Value\",\"fields\":[{\"name\":\"a\",\"type\":\"int\",\"default\":0}]}");
    SchemaEntry superset = new SchemaEntry(
        315,
        "{\"type\":\"record\",\"name\":\"Value\",\"fields\":[{\"name\":\"a\",\"type\":\"int\",\"default\":0},"
            + "{\"name\":\"b\",\"type\":\"int\",\"default\":0}]}");
    doReturn(Arrays.asList(new SchemaEntry(1, initial.getSchemaStr()), initial, superset)).when(internalAdmin)
        .getValueSchemas(clusterName, storeName);
    doReturn(superset).when(internalAdmin).getValueSchema(clusterName, storeName, 315);
    parentAdmin.initStorageCluster(clusterName);
    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setReadComputationEnabled(true).setLatestSupersetSchemaId(315));
    assertEquals(captureLastUpdateStore().latestSuperSetValueSchemaId, 315);
    verify(internalAdmin).getValueSchemas(clusterName, storeName);
    verify(veniceWriter)
        .put(any(), any(), org.mockito.ArgumentMatchers.anyInt(), any(), any(), anyLong(), any(), any(), any(), any());
  }

  @Test
  public void testMigrationComputeRejectsMissingSupersetBeforeConfigUpdate() {
    String storeName = "migration-compute-missing";
    Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(true).when(internalAdmin).isStoreMigrationDestination(clusterName, storeName);
    String first =
        "{\"type\":\"record\",\"name\":\"Value\",\"fields\":[{\"name\":\"a\",\"type\":\"int\",\"default\":0}]}";
    doReturn(
        Arrays.asList(
            new SchemaEntry(1, first),
            new SchemaEntry(274, first),
            new SchemaEntry(315, first.replace("\"a\"", "\"b\""))))
        .when(internalAdmin)
        .getValueSchemas(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);
    VeniceException exception = expectThrows(
        VeniceException.class,
        () -> parentAdmin
            .updateStore(clusterName, storeName, new UpdateStoreQueryParams().setReadComputationEnabled(true)));
    assertTrue(exception.getMessage().contains("Required superset schema is missing from imported source schemas"));
    verify(internalAdmin).getValueSchemas(clusterName, storeName);
    verify(veniceWriter, never())
        .put(any(), any(), org.mockito.ArgumentMatchers.anyInt(), any(), any(), anyLong(), any(), any(), any(), any());
  }

  @DataProvider(name = "writeQuotaEnabledValues")
  public Object[][] writeQuotaEnabledValues() {
    return new Object[][] { { true }, { false } };
  }

  @Test(dataProvider = "writeQuotaEnabledValues")
  public void testApplyOnParent_WriteQuotaEnabledRoundTrip(boolean enabled) {
    String storeName = Utils.getUniqueString("write-quota-parent");
    Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    store.setWriteQuotaEnabled(!enabled);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setWriteQuotaEnabled(enabled));

    UpdateStore message = captureLastUpdateStore();
    assertEquals(message.writeQuotaEnabled, enabled);
    assertEquals(
        message.updatedConfigsList.stream().map(CharSequence::toString).collect(Collectors.toSet()),
        Collections.singleton(WRITE_QUOTA_ENABLED));
  }

  @Test
  public void testApplyOnParent_UnrelatedUpdatePreservesWriteQuotaEnabled() {
    String storeName = Utils.getUniqueString("write-quota-unset");
    Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    store.setWriteQuotaEnabled(true);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setOwner(NEW_OWNER));

    UpdateStore message = captureLastUpdateStore();
    assertTrue(message.writeQuotaEnabled);
    assertEquals(
        message.updatedConfigsList.stream().map(CharSequence::toString).collect(Collectors.toSet()),
        Collections.singleton(OWNER));
  }

  @Test
  public void testApplyOnParent_BatchToHybridConversionEnablesWriteQuota() {
    String storeName = Utils.getUniqueString("write-quota-batch-to-hybrid");
    Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    store.setWriteQuotaEnabled(false);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setHybridRewindSeconds(86400L).setHybridOffsetLagThreshold(1000L));

    UpdateStore message = captureLastUpdateStore();
    assertTrue(message.writeQuotaEnabled);
    assertTrue(message.updatedConfigsList.stream().map(CharSequence::toString).anyMatch(WRITE_QUOTA_ENABLED::equals));
  }

  @Test
  public void testApplyOnParent_BatchToHybridConversionPreservesEnabledWriteQuota() {
    String storeName = Utils.getUniqueString("write-quota-already-enabled");
    Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    store.setWriteQuotaEnabled(true);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setHybridRewindSeconds(86400L).setHybridOffsetLagThreshold(1000L));

    UpdateStore message = captureLastUpdateStore();
    assertTrue(message.writeQuotaEnabled);
    assertFalse(message.updatedConfigsList.stream().map(CharSequence::toString).anyMatch(WRITE_QUOTA_ENABLED::equals));
  }

  @Test
  public void testApplyOnParent_NonConversionPreservesDisabledWriteQuota() {
    String storeName = Utils.getUniqueString("write-quota-non-conversion");
    Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    store.setWriteQuotaEnabled(false);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setOwner(NEW_OWNER));

    UpdateStore message = captureLastUpdateStore();
    assertFalse(message.writeQuotaEnabled);
    assertFalse(message.updatedConfigsList.stream().map(CharSequence::toString).anyMatch(WRITE_QUOTA_ENABLED::equals));
  }

  @Test
  public void testApplyOnParent_BatchToHybridConversionHonorsExplicitWriteQuotaDisable() {
    String storeName = Utils.getUniqueString("write-quota-explicit-disable");
    Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    store.setWriteQuotaEnabled(false);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setHybridRewindSeconds(86400L)
            .setHybridOffsetLagThreshold(1000L)
            .setWriteQuotaEnabled(false));

    UpdateStore message = captureLastUpdateStore();
    assertFalse(message.writeQuotaEnabled);
    assertTrue(message.updatedConfigsList.stream().map(CharSequence::toString).anyMatch(WRITE_QUOTA_ENABLED::equals));
  }

  @Test
  public void testApplyOnParent_SystemStoreBatchToHybridConversionPreservesDisabledWriteQuota() {
    String storeName = VeniceSystemStoreType.META_STORE.getSystemStoreName(Utils.getUniqueString("write-quota"));
    Store store = TestUtils.createTestStore(storeName, "owner", 1L);
    store.setWriteQuotaEnabled(false);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    parentAdmin.updateStore(
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setHybridRewindSeconds(86400L).setHybridOffsetLagThreshold(1000L));

    UpdateStore message = captureLastUpdateStore();
    assertFalse(message.writeQuotaEnabled);
    assertFalse(message.updatedConfigsList.stream().map(CharSequence::toString).anyMatch(WRITE_QUOTA_ENABLED::equals));
  }

  @Test(dataProvider = "writeQuotaEnabledValues")
  public void testApplyOnChild_WriteQuotaEnabledPersistsAndSurvivesUnrelatedUpdate(boolean enabled) {
    String storeName = Utils.getUniqueString("write-quota-child");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    Store store = admin.getStore(clusterName, storeName);
    store.setWriteQuotaEnabled(!enabled);
    doAnswer(invocation -> {
      VeniceHelixAdmin.StoreMetadataOperation operation = invocation.getArgument(2);
      operation.update(store, null);
      return null;
    }).when(admin).storeMetadataUpdate(eq(clusterName), eq(storeName), any());

    StoreConfigUpdater
        .applyOnChild(admin, clusterName, storeName, new UpdateStoreQueryParams().setWriteQuotaEnabled(enabled));
    assertEquals(store.isWriteQuotaEnabled(), enabled);
    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, new UpdateStoreQueryParams().setOwner(NEW_OWNER));
    assertEquals(store.isWriteQuotaEnabled(), enabled);
  }

  @Test
  public void testApplyOnChild_BatchToHybridConversionEnablesWriteQuotaUnlessExplicitlyDisabled() {
    String storeName = Utils.getUniqueString("write-quota-child-conversion");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    Store store = admin.getStore(clusterName, storeName);
    store.setWriteQuotaEnabled(false);
    TopicManager topicManager = mock(TopicManager.class);
    doReturn(topicManager).when(admin).getTopicManager();
    doCallRealMethod().when(admin)
        .enableHybridModeOrUpdateSettings(eq(clusterName), eq(storeName), any(), any(), any());
    doAnswer(invocation -> {
      VeniceHelixAdmin.StoreMetadataOperation operation = invocation.getArgument(2);
      operation.update(store, null);
      return null;
    }).when(admin).storeMetadataUpdate(eq(clusterName), eq(storeName), any());

    StoreConfigUpdater
        .applyOnChild(admin, clusterName, storeName, new UpdateStoreQueryParams().setIncrementalPushEnabled(true));
    assertTrue(store.isWriteQuotaEnabled());

    store.setHybridStoreConfig(null);
    store.setWriteQuotaEnabled(false);
    StoreConfigUpdater.applyOnChild(
        admin,
        clusterName,
        storeName,
        new UpdateStoreQueryParams().setHybridRewindSeconds(86400L)
            .setHybridOffsetLagThreshold(1000L)
            .setWriteQuotaEnabled(false));
    assertFalse(store.isWriteQuotaEnabled());
  }

  @DataProvider(name = "childHybridConversionQuotaUpdates")
  public Object[][] childHybridConversionQuotaUpdates() {
    return new Object[][] { { false, false, null, null }, { false, false, 101L, null }, { false, true, null, 202L },
        { false, true, 101L, 202L }, { true, false, null, null }, { true, false, null, 202L },
        { true, true, 101L, null }, { true, true, 101L, 202L } };
  }

  @Test(dataProvider = "childHybridConversionQuotaUpdates")
  public void testApplyOnChild_HybridConversionEnablesWriteQuotaAfterApplyingRequestedLimits(
      boolean incrementalPushConversion,
      boolean parentPropagatedWriteQuota,
      Long throughputQuotaInBytes,
      Long throughputQuotaInRecords) {
    String storeName = Utils.getUniqueString("write-quota-child-snapshot");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    Store store = admin.getStore(clusterName, storeName);
    store.setWriteQuotaEnabled(false);
    store.setThroughputQuotaInBytes(11L);
    store.setThroughputQuotaInRecords(22L);
    TopicManager topicManager = mock(TopicManager.class);
    doReturn(topicManager).when(admin).getTopicManager();
    if (incrementalPushConversion) {
      doCallRealMethod().when(admin)
          .enableHybridModeOrUpdateSettings(eq(clusterName), eq(storeName), any(), any(), any());
    }
    AtomicReference<long[]> firstHybridSnapshot = new AtomicReference<>();
    doAnswer(invocation -> {
      VeniceHelixAdmin.StoreMetadataOperation operation = invocation.getArgument(2);
      operation.update(store, null);
      if (store.isHybrid() && firstHybridSnapshot.get() == null) {
        firstHybridSnapshot.set(
            new long[] { store.isWriteQuotaEnabled() ? 1L : 0L, store.getThroughputQuotaInBytes(),
                store.getThroughputQuotaInRecords() });
      }
      return null;
    }).when(admin).storeMetadataUpdate(eq(clusterName), eq(storeName), any());

    UpdateStoreQueryParams params = incrementalPushConversion
        ? new UpdateStoreQueryParams().setIncrementalPushEnabled(true)
        : new UpdateStoreQueryParams().setHybridRewindSeconds(86400L).setHybridOffsetLagThreshold(1000L);
    if (throughputQuotaInBytes != null) {
      params.setThroughputQuotaInBytes(throughputQuotaInBytes);
    }
    if (throughputQuotaInRecords != null) {
      params.setThroughputQuotaInRecords(throughputQuotaInRecords);
    }
    if (parentPropagatedWriteQuota) {
      Store parentStore = TestUtils.createTestStore(storeName, "owner", 1L);
      parentStore.setWriteQuotaEnabled(false);
      doReturn(parentStore).when(internalAdmin).getStore(clusterName, storeName);
      parentAdmin.initStorageCluster(clusterName);
      if (incrementalPushConversion) {
        params.setNativeReplicationEnabled(true).setActiveActiveReplicationEnabled(true);
      }
      parentAdmin.updateStore(clusterName, storeName, params);
      UpdateStore message = captureLastUpdateStore();
      assertTrue(message.writeQuotaEnabled);
      assertTrue(message.updatedConfigsList.stream().map(CharSequence::toString).anyMatch(WRITE_QUOTA_ENABLED::equals));
      params.setWriteQuotaEnabled(message.writeQuotaEnabled);
    }

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    assertNotNull(firstHybridSnapshot.get());
    assertEquals(
        firstHybridSnapshot.get(),
        new long[] { 1L, throughputQuotaInBytes == null ? 11L : throughputQuotaInBytes,
            throughputQuotaInRecords == null ? 22L : throughputQuotaInRecords });
  }

  @DataProvider(name = "etlOnboardingOutcomes")
  public Object[][] etlOnboardingOutcomes() {
    return new Object[][] { { false, null, null }, { false, 100L, null }, { false, null, 200L }, { false, 100L, 200L },
        { true, null, null }, { true, 100L, null }, { true, null, 200L }, { true, 100L, 200L } };
  }

  @Test(dataProvider = "etlOnboardingOutcomes")
  public void testApplyOnChild_ExplicitDisableAppliesThroughputLimitsAfterETLOnboarding(
      boolean onboardingFails,
      Long throughputQuotaInBytes,
      Long throughputQuotaInRecords) {
    String storeName = Utils.getUniqueString("write-quota-child-explicit-disable");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    Store store = admin.getStore(clusterName, storeName);
    store.setHybridStoreConfig(new HybridStoreConfigImpl(86400L, 1000L, -1L, null));
    store.setWriteQuotaEnabled(true);
    store.setThroughputQuotaInBytes(1000L);
    store.setThroughputQuotaInRecords(2000L);
    store.setEtlStoreConfig(
        new ETLStoreConfigImpl(
            "etl-user",
            false,
            false,
            VeniceETLStrategy.EXTERNAL_SERVICE.getValue(),
            Collections.singletonList("dc-current")));
    AtomicReference<Store> persistedStore = new AtomicReference<>(store.cloneStore());

    doReturn(Optional.of(mock(ExternalETLService.class))).when(admin).getExternalETLService();
    VeniceControllerMultiClusterConfig multiClusterConfig = admin.getMultiClusterConfigs();
    doReturn("dc-current").when(multiClusterConfig).getRegionName();
    VeniceControllerClusterConfig controllerConfig = mock(VeniceControllerClusterConfig.class);
    doReturn(controllerConfig).when(multiClusterConfig).getControllerConfig(clusterName);
    doReturn(true).when(controllerConfig).isSkipHybridStoreRTTopicCompactionPolicyUpdateEnabled();
    doAnswer(invocation -> {
      VeniceHelixAdmin.StoreMetadataOperation operation = invocation.getArgument(2);
      Store updatedStore = operation.update(persistedStore.get().cloneStore(), null);
      persistedStore.set(updatedStore);
      if (updatedStore.getThroughputQuotaInBytes() == 100L || updatedStore.getThroughputQuotaInRecords() == 200L) {
        assertFalse(
            updatedStore.isWriteQuotaEnabled(),
            "New limits must not be published before enforcement is disabled");
      }
      return null;
    }).when(admin).storeMetadataUpdate(eq(clusterName), eq(storeName), any());
    doAnswer(invocation -> {
      assertTrue(persistedStore.get().isWriteQuotaEnabled());
      assertEquals(persistedStore.get().getThroughputQuotaInBytes(), 1000L);
      assertEquals(persistedStore.get().getThroughputQuotaInRecords(), 2000L);
      if (onboardingFails) {
        throw new VeniceException("ETL onboarding failed");
      }
      return null;
    }).when(admin).onboardETLForExistingStoreVersion(any());

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setWriteQuotaEnabled(false)
        .setRegularVersionETLEnabled(true)
        .setETLStrategy(VeniceETLStrategy.EXTERNAL_WITH_VENICE_TRIGGER)
        .setEtlActiveFabrics(Collections.singletonList("dc-current"));
    if (throughputQuotaInBytes != null) {
      params.setThroughputQuotaInBytes(throughputQuotaInBytes);
    }
    if (throughputQuotaInRecords != null) {
      params.setThroughputQuotaInRecords(throughputQuotaInRecords);
    }

    if (onboardingFails) {
      expectThrows(VeniceException.class, () -> StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params));
      assertTrue(persistedStore.get().isWriteQuotaEnabled());
      assertEquals(persistedStore.get().getThroughputQuotaInBytes(), 1000L);
      assertEquals(persistedStore.get().getThroughputQuotaInRecords(), 2000L);
    } else {
      StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);
      assertFalse(persistedStore.get().isWriteQuotaEnabled());
      assertEquals(
          persistedStore.get().getThroughputQuotaInBytes(),
          throughputQuotaInBytes == null ? 1000L : throughputQuotaInBytes.longValue());
      assertEquals(
          persistedStore.get().getThroughputQuotaInRecords(),
          throughputQuotaInRecords == null ? 2000L : throughputQuotaInRecords.longValue());
    }
  }

  @Test
  public void testApplyOnChild_SystemStoreBatchToHybridConversionPreservesDisabledWriteQuota() {
    String storeName = VeniceSystemStoreType.META_STORE.getSystemStoreName(Utils.getUniqueString("write-quota"));
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    Store store = admin.getStore(clusterName, storeName);
    store.setWriteQuotaEnabled(false);
    TopicManager topicManager = mock(TopicManager.class);
    doReturn(topicManager).when(admin).getTopicManager();
    doCallRealMethod().when(admin)
        .enableHybridModeOrUpdateSettings(eq(clusterName), eq(storeName), any(), any(), any());
    doAnswer(invocation -> {
      VeniceHelixAdmin.StoreMetadataOperation operation = invocation.getArgument(2);
      operation.update(store, null);
      return null;
    }).when(admin).storeMetadataUpdate(eq(clusterName), eq(storeName), any());

    StoreConfigUpdater
        .applyOnChild(admin, clusterName, storeName, new UpdateStoreQueryParams().setIncrementalPushEnabled(true));

    assertTrue(store.isHybrid());
    assertFalse(store.isWriteQuotaEnabled());
  }

  private static final String NEW_OWNER = "new-owner-for-trivial-test";
  private static final String NEW_PUSH_SRC = "kafka://broker:9092";
  private static final String NEW_NR_FABRIC = "dc-trivial-test";

  /**
   * Descriptor for one trivial scalar field. All four assertions for that field (parent Avro
   * round-trip, parent updatedConfigsList entry, child admin-setter call, reflective symmetry)
   * are driven from this single record so the future dedup has exactly one source of truth to
   * stay in sync with.
   */
  private static final class TrivialField {
    final String name;
    final String configKey;
    final String avroFieldName;
    final String childSetterName;
    final Class<?> childSetterValueType;
    final Consumer<UpdateStoreQueryParams> setOnParams;
    final Object parentExpected;
    final Object childExpectedArg;

    TrivialField(
        String name,
        String configKey,
        String avroFieldName,
        String childSetterName,
        Class<?> childSetterValueType,
        Consumer<UpdateStoreQueryParams> setOnParams,
        Object parentExpected,
        Object childExpectedArg) {
      this.name = name;
      this.configKey = configKey;
      this.avroFieldName = avroFieldName;
      this.childSetterName = childSetterName;
      this.childSetterValueType = childSetterValueType;
      this.setOnParams = setOnParams;
      this.parentExpected = parentExpected;
      this.childExpectedArg = childExpectedArg;
    }
  }

  private static final List<TrivialField> TRIVIAL_FIELDS = Arrays.asList(
      new TrivialField(
          "owner",
          OWNER,
          "owner",
          "setStoreOwner",
          String.class,
          p -> p.setOwner(NEW_OWNER),
          NEW_OWNER,
          NEW_OWNER),
      new TrivialField(
          "enableReads",
          ENABLE_READS,
          "enableReads",
          "setStoreReadability",
          boolean.class,
          p -> p.setEnableReads(true),
          true,
          true),
      new TrivialField(
          "enableWrites",
          ENABLE_WRITES,
          "enableWrites",
          "setStoreWriteability",
          boolean.class,
          p -> p.setEnableWrites(false),
          false,
          false),
      new TrivialField(
          "storageQuotaInByte",
          STORAGE_QUOTA_IN_BYTE,
          "storageQuotaInByte",
          "setStoreStorageQuota",
          long.class,
          p -> p.setStorageQuotaInByte(12345L),
          12345L,
          12345L),
      new TrivialField(
          // Quirk: params setter is setLargestUsedVersionNumber (with "Number"); admin setter
          // drops the suffix AND gains a "Store" prefix as setStoreLargestUsedVersion. The Avro
          // field also drops "Number" — and is a nullable Integer, not a primitive int, so the
          // parent-expected comparison relies on Number-to-long unboxing in eqUnboxed.
          "largestUsedVersionNumber",
          LARGEST_USED_VERSION_NUMBER,
          "largestUsedVersionNumber",
          "setStoreLargestUsedVersion",
          int.class,
          p -> p.setLargestUsedVersionNumber(7),
          7,
          7),
      new TrivialField(
          "bootstrapToOnlineTimeoutInHours",
          BOOTSTRAP_TO_ONLINE_TIMEOUT_IN_HOURS,
          "bootstrapToOnlineTimeoutInHours",
          "setBootstrapToOnlineTimeoutInHours",
          int.class,
          p -> p.setBootstrapToOnlineTimeoutInHours(48),
          48,
          48),
      new TrivialField(
          "accessControlled",
          ACCESS_CONTROLLED,
          "accessControlled",
          "setAccessControl",
          boolean.class,
          p -> p.setAccessControlled(true),
          true,
          true),
      new TrivialField(
          // Quirk: enum→int boundary at the parent. The child admin setter takes the enum
          // directly, but the parent persists CompressionStrategy.getValue() (a custom int code,
          // NOT the JVM ordinal) into the Avro message. Hence parentExpected is the int and
          // childExpectedArg is the enum.
          "compressionStrategy",
          COMPRESSION_STRATEGY,
          "compressionStrategy",
          "setStoreCompressionStrategy",
          CompressionStrategy.class,
          p -> p.setCompressionStrategy(CompressionStrategy.GZIP),
          CompressionStrategy.GZIP.getValue(),
          CompressionStrategy.GZIP),
      new TrivialField(
          "clientDecompressionEnabled",
          CLIENT_DECOMPRESSION_ENABLED,
          "clientDecompressionEnabled",
          "setClientDecompressionEnabled",
          boolean.class,
          p -> p.setClientDecompressionEnabled(false),
          false,
          false),
      new TrivialField(
          "batchGetLimit",
          BATCH_GET_LIMIT,
          "batchGetLimit",
          "setBatchGetLimit",
          int.class,
          p -> p.setBatchGetLimit(150),
          150,
          150),
      new TrivialField(
          "numVersionsToPreserve",
          NUM_VERSIONS_TO_PRESERVE,
          "numVersionsToPreserve",
          "setNumVersionsToPreserve",
          int.class,
          p -> p.setNumVersionsToPreserve(5),
          5,
          5),
      new TrivialField(
          "separateRealTimeTopicEnabled",
          SEPARATE_REAL_TIME_TOPIC_ENABLED,
          "separateRealTimeTopicEnabled",
          "setSeparateRealTimeTopicEnabled",
          boolean.class,
          p -> p.setSeparateRealTimeTopicEnabled(true),
          true,
          true),
      new TrivialField(
          "replicationFactor",
          REPLICATION_FACTOR,
          "replicationFactor",
          "setReplicationFactor",
          int.class,
          p -> p.setReplicationFactor(3),
          3,
          3),
      new TrivialField(
          "migrationDuplicateStore",
          MIGRATION_DUPLICATE_STORE,
          "migrationDuplicateStore",
          "setMigrationDuplicateStore",
          boolean.class,
          p -> p.setMigrationDuplicateStore(true),
          true,
          true),
      new TrivialField(
          "replicationMetadataVersionID",
          REPLICATION_METADATA_PROTOCOL_VERSION_ID,
          "replicationMetadataVersionID",
          "setReplicationMetadataVersionID",
          int.class,
          p -> p.setReplicationMetadataVersionID(2),
          2,
          2),
      new TrivialField(
          // Set false on a default-batch store: never crosses the false→true edge, so the parent
          // superset-schema dry-run is NOT triggered.
          "readComputationEnabled",
          READ_COMPUTATION_ENABLED,
          "readComputationEnabled",
          "setReadComputationEnabled",
          boolean.class,
          p -> p.setReadComputationEnabled(false),
          false,
          false),
      new TrivialField(
          "nativeReplicationEnabled",
          NATIVE_REPLICATION_ENABLED,
          "nativeReplicationEnabled",
          "setNativeReplicationEnabled",
          boolean.class,
          p -> p.setNativeReplicationEnabled(true),
          true,
          true),
      new TrivialField(
          "pushStreamSourceAddress",
          PUSH_STREAM_SOURCE_ADDRESS,
          "pushStreamSourceAddress",
          "setPushStreamSourceAddress",
          String.class,
          p -> p.setPushStreamSourceAddress(NEW_PUSH_SRC),
          NEW_PUSH_SRC,
          NEW_PUSH_SRC),
      new TrivialField(
          // Quirk: same enum→int boundary as compressionStrategy, but here the parent uses
          // BackupStrategy.ordinal() (JVM-assigned, position-sensitive) rather than a getValue()
          // custom code. Reordering the BackupStrategy enum would silently change every existing
          // store's persisted backupStrategy; this row pins that contract.
          "backupStrategy",
          BACKUP_STRATEGY,
          "backupStrategy",
          "setBackupStrategy",
          BackupStrategy.class,
          p -> p.setBackupStrategy(BackupStrategy.KEEP_MIN_VERSIONS),
          BackupStrategy.KEEP_MIN_VERSIONS.ordinal(),
          BackupStrategy.KEEP_MIN_VERSIONS),
      new TrivialField(
          // Quirk: three different spellings for the same logical field — params setter
          // setAutoSchemaPushJobEnabled (no "Register"), admin setter
          // setAutoSchemaRegisterPushJobEnabled (with "Register"), and Avro field
          // schemaAutoRegisterFromPushJobEnabled (reordered, with "From"). Plus the config-key
          // value AUTO_SCHEMA_REGISTER_FOR_PUSHJOB_ENABLED = "auto_auto_register_for_pushjob_enabled"
          // has a doubled "auto_" the constant name doesn't show — renaming the value would be a
          // breaking API change, so the descriptor pins it as-is.
          "autoSchemaRegisterPushJobEnabled",
          AUTO_SCHEMA_REGISTER_FOR_PUSHJOB_ENABLED,
          "schemaAutoRegisterFromPushJobEnabled",
          "setAutoSchemaRegisterPushJobEnabled",
          boolean.class,
          p -> p.setAutoSchemaPushJobEnabled(true),
          true,
          true),
      new TrivialField(
          "hybridStoreDiskQuotaEnabled",
          HYBRID_STORE_DISK_QUOTA_ENABLED,
          "hybridStoreDiskQuotaEnabled",
          "setHybridStoreDiskQuotaEnabled",
          boolean.class,
          p -> p.setHybridStoreDiskQuotaEnabled(true),
          true,
          true),
      new TrivialField(
          "backupVersionRetentionMs",
          BACKUP_VERSION_RETENTION_MS,
          "backupVersionRetentionMs",
          "setBackupVersionRetentionMs",
          long.class,
          p -> p.setBackupVersionRetentionMs(86400000L),
          86400000L,
          86400000L),
      new TrivialField(
          "nativeReplicationSourceFabric",
          NATIVE_REPLICATION_SOURCE_FABRIC,
          "nativeReplicationSourceFabric",
          "setNativeReplicationSourceFabric",
          String.class,
          p -> p.setNativeReplicationSourceFabric(NEW_NR_FABRIC),
          NEW_NR_FABRIC,
          NEW_NR_FABRIC),
      new TrivialField(
          "storageNodeReadQuotaEnabled",
          STORAGE_NODE_READ_QUOTA_ENABLED,
          "storageNodeReadQuotaEnabled",
          "setStorageNodeReadQuotaEnabled",
          boolean.class,
          p -> p.setStorageNodeReadQuotaEnabled(true),
          true,
          true));

  @BeforeMethod
  public void setupTestCase() {
    setupInternalMocks();
    initializeParentAdmin(Optional.empty(), Optional.empty());
  }

  @AfterMethod
  public void cleanupTestCase() {
    super.cleanupTestCase();
  }

  /**
   * Drives every trivial field through {@code parentAdmin.updateStore} in a single call, captures
   * the UPDATE_STORE admin message, and asserts that each field's Avro slot has the supplied value
   * AND that the matching ControllerApiConstants key was added to {@code updatedConfigsList}.
   */
  @Test
  public void testApplyOnParent_TrivialFieldsRoundTrip() {
    String storeName = Utils.getUniqueString("trivial-parent");
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams();
    for (TrivialField f: TRIVIAL_FIELDS) {
      f.setOnParams.accept(params);
    }

    parentAdmin.updateStore(clusterName, storeName, params);

    UpdateStore msg = captureLastUpdateStore();
    Set<String> updatedKeys = msg.updatedConfigsList.stream().map(CharSequence::toString).collect(Collectors.toSet());

    List<String> failures = new ArrayList<>();
    for (TrivialField f: TRIVIAL_FIELDS) {
      Object actual;
      try {
        actual = readAvroField(msg, f.avroFieldName);
      } catch (Exception e) {
        failures.add(f.name + ": cannot read Avro field '" + f.avroFieldName + "': " + e);
        continue;
      }
      if (actual instanceof CharSequence) {
        actual = actual.toString();
      }
      if (!eqUnboxed(actual, f.parentExpected)) {
        failures.add(
            f.name + ": Avro field '" + f.avroFieldName + "' expected <" + f.parentExpected + "> but was <" + actual
                + ">");
      }
      if (!updatedKeys.contains(f.configKey)) {
        failures.add(f.name + ": updatedConfigsList missing config key '" + f.configKey + "'");
      }
    }
    if (!failures.isEmpty()) {
      fail("Parent round-trip failed for " + failures.size() + " field(s):\n  - " + String.join("\n  - ", failures));
    }
  }

  @Test(dataProvider = "ttlRepushEnabledValues")
  public void testApplyOnParentTTLRepushEnabledRoundTrip(boolean ttlRepushEnabled) {
    String storeName = Utils.getUniqueString("ttl-repush-parent");
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setTTLRepushEnabled(ttlRepushEnabled));

    UpdateStore message = captureLastUpdateStore();
    assertEquals(message.ttlRepushEnabled, ttlRepushEnabled);
    assertTrue(message.updatedConfigsList.stream().map(CharSequence::toString).anyMatch(TTL_REPUSH_ENABLED::equals));
  }

  @DataProvider(name = "ttlRepushEnabledValues")
  public Object[][] ttlRepushEnabledValues() {
    return new Object[][] { { true }, { false } };
  }

  @Test
  public void testApplyOnParentPreservesTTLRepushEnabledWhenUnset() {
    String storeName = Utils.getUniqueString("ttl-repush-unset-parent");
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    store.setTTLRepushEnabled(true);
    boolean existingTTLRepushEnabled = store.isTTLRepushEnabled();
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setOwner(NEW_OWNER));

    UpdateStore message = captureLastUpdateStore();
    assertEquals(message.ttlRepushEnabled, existingTTLRepushEnabled);
    assertFalse(message.updatedConfigsList.stream().map(CharSequence::toString).anyMatch(TTL_REPUSH_ENABLED::equals));
  }

  @DataProvider(name = "pubSubEncryptionKeyUrnUpdates")
  public Object[][] pubSubEncryptionKeyUrnUpdates() {
    return new Object[][] { { true, "", "keyUrn:abc", null }, { false, "", "keyUrn:abc", "encryption-enabled store" },
        { true, "", "   ", "non-blank" }, { true, "keyUrn:abc", "keyUrn:abc", null },
        { true, "keyUrn:abc", "keyUrn:xyz", "already configured" } };
  }

  @Test(dataProvider = "pubSubEncryptionKeyUrnUpdates")
  public void testApplyOnParentPubSubEncryptionKeyUrn(
      boolean encryptionEnabled,
      String currentPubSubEncryptionKeyUrn,
      String requestedPubSubEncryptionKeyUrn,
      String expectedError) {
    String storeName = Utils.getUniqueString("encryption-key-parent");
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    store.setEncryptionEnabled(encryptionEnabled);
    store.setPubSubEncryptionKeyUrn(currentPubSubEncryptionKeyUrn);
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    UpdateStoreQueryParams params =
        new UpdateStoreQueryParams().setPubSubEncryptionKeyUrn(requestedPubSubEncryptionKeyUrn);
    if (expectedError != null) {
      VeniceHttpException exception =
          expectThrows(VeniceHttpException.class, () -> parentAdmin.updateStore(clusterName, storeName, params));
      assertTrue(exception.getMessage().contains(expectedError));
      return;
    }

    parentAdmin.updateStore(clusterName, storeName, params);
    UpdateStore message = captureLastUpdateStore();
    assertEquals(message.pubSubEncryptionKeyUrn.toString(), requestedPubSubEncryptionKeyUrn);
    assertTrue(
        message.updatedConfigsList.stream().map(CharSequence::toString).anyMatch(PUB_SUB_ENCRYPTION_KEY_URN::equals));
  }

  @DataProvider(name = "pubSubEncryptionKeyUrnChildRegions")
  public Object[][] pubSubEncryptionKeyUrnChildRegions() {
    return new Object[][] { { true, null }, { false, "encryption-enabled store" } };
  }

  /**
   * {@code encryptionEnabled} is derived per region from {@code cluster.encryption.enabled} and is
   * never replicated, so a child can legitimately see it as false for a store the parent already
   * accepted a key URN for. The child must apply the replicated value rather than reject it, since a
   * rejection here fails the admin message on every retry and stalls the region's admin queue. A
   * single-region controller is itself the originator, so it still enforces the precondition.
   */
  @Test(dataProvider = "pubSubEncryptionKeyUrnChildRegions")
  public void testApplyOnChildPubSubEncryptionKeyUrnEnforcesStoreStateOnlyWhenSingleRegion(
      boolean multiRegion,
      String expectedError) {
    String storeName = Utils.getUniqueString("encryption-key-child");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    VeniceControllerMultiClusterConfig multiClusterConfigs = admin.getMultiClusterConfigs();
    doReturn(multiRegion).when(multiClusterConfigs).isMultiRegion();
    Store store = admin.getStore(clusterName, storeName);
    store.setEncryptionEnabled(false);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setPubSubEncryptionKeyUrn("keyUrn:abc");
    if (expectedError != null) {
      VeniceHttpException exception = expectThrows(
          VeniceHttpException.class,
          () -> StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params));
      assertTrue(exception.getMessage().contains(expectedError));
      return;
    }

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);
  }

  /**
   * Drives every trivial field through {@code StoreConfigUpdater.applyOnChild} and uses Mockito
   * verify to confirm the corresponding {@code VeniceHelixAdmin.setX(...)} method was called with
   * the exact value supplied. Bypasses the public {@code updateStore} wrapper (which acquires a
   * cluster lock that's awkward to mock); the only behavior under test is the dispatcher.
   */
  @Test
  public void testApplyOnChild_TrivialFieldsCallsAdminSetters() {
    String storeName = Utils.getUniqueString("trivial-child");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams();
    for (TrivialField f: TRIVIAL_FIELDS) {
      f.setOnParams.accept(params);
    }

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    List<String> failures = new ArrayList<>();
    for (TrivialField f: TRIVIAL_FIELDS) {
      try {
        invokeVerify(admin, f, storeName);
      } catch (AssertionError e) {
        failures.add(f.name + " (" + f.childSetterName + "): " + e.getMessage());
      } catch (Exception e) {
        failures.add(f.name + " (" + f.childSetterName + "): " + e);
      }
    }
    if (!failures.isEmpty()) {
      fail(
          "Child setter verification failed for " + failures.size() + " field(s):\n  - "
              + String.join("\n  - ", failures));
    }
  }

  /**
   * Two-part symmetry check on the descriptor table itself:
   * <ol>
   *   <li>For each row, the named Avro field, child admin setter, and {@code ControllerApiConstants}
   *       key all actually exist with the declared shape.</li>
   *   <li>Each row, when set in isolation on a fresh {@code UpdateStoreQueryParams}, causes the
   *       parent admin message's {@code updatedConfigsList} to contain exactly {@code [configKey]}
   *       AND triggers exactly one matching child admin setter call (no spillage onto siblings).</li>
   * </ol>
   * Locks in the parent/child correspondence the future descriptor-table dedup depends on.
   */
  @Test
  public void testSymmetry_DescriptorsResolveAndDriveBothSidesIdentically() {
    // ----- Part 1: reflective shape checks -----
    List<String> shapeFailures = new ArrayList<>();
    for (TrivialField f: TRIVIAL_FIELDS) {
      Field avro;
      try {
        avro = UpdateStore.class.getField(f.avroFieldName);
      } catch (NoSuchFieldException e) {
        shapeFailures.add(f.name + ": UpdateStore has no field '" + f.avroFieldName + "'");
        continue;
      }
      assertNotNull(avro, "UpdateStore." + f.avroFieldName);

      Method setter;
      try {
        setter =
            VeniceHelixAdmin.class.getMethod(f.childSetterName, String.class, String.class, f.childSetterValueType);
      } catch (NoSuchMethodException e) {
        shapeFailures.add(
            f.name + ": VeniceHelixAdmin." + f.childSetterName + "(String, String, "
                + f.childSetterValueType.getSimpleName() + ") not found");
        continue;
      }
      assertNotNull(setter);

      if (f.configKey == null || f.configKey.isEmpty()) {
        shapeFailures.add(f.name + ": configKey is null/empty");
      }
    }
    if (!shapeFailures.isEmpty()) {
      fail("Descriptor shape failures (" + shapeFailures.size() + "):\n  - " + String.join("\n  - ", shapeFailures));
    }

    // ----- Part 2: per-field parent/child isolation drive -----
    List<String> driveFailures = new ArrayList<>();
    for (TrivialField f: TRIVIAL_FIELDS) {
      // Fresh fixture per field; the BeforeMethod fixture is already up but we re-seed the store
      // each time and rely on the captor seeing the latest put.
      String storeName = Utils.getUniqueString("symm-" + f.name);
      Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
      doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

      // ---- parent leg ----
      UpdateStoreQueryParams parentParams = new UpdateStoreQueryParams();
      f.setOnParams.accept(parentParams);
      try {
        parentAdmin.initStorageCluster(clusterName);
        parentAdmin.updateStore(clusterName, storeName, parentParams);
      } catch (Throwable t) {
        driveFailures.add(f.name + ": parent updateStore threw: " + t);
        continue;
      }
      UpdateStore msg;
      try {
        msg = captureLastUpdateStore();
      } catch (Throwable t) {
        driveFailures.add(f.name + ": capturing parent admin message failed: " + t);
        continue;
      }
      Set<String> keys = msg.updatedConfigsList.stream().map(CharSequence::toString).collect(Collectors.toSet());
      if (!keys.contains(f.configKey)) {
        driveFailures.add(f.name + ": parent updatedConfigsList missing '" + f.configKey + "' (got " + keys + ")");
      }
      // Sanity: list contains only this key (no spillage onto sibling fields).
      Set<String> extras = new HashSet<>(keys);
      extras.remove(f.configKey);
      if (!extras.isEmpty()) {
        driveFailures.add(f.name + ": parent updatedConfigsList has unexpected extras " + extras);
      }

      // ---- child leg ----
      VeniceHelixAdmin childAdmin = newChildAdminMock(storeName);
      UpdateStoreQueryParams childParams = new UpdateStoreQueryParams();
      f.setOnParams.accept(childParams);
      try {
        StoreConfigUpdater.applyOnChild(childAdmin, clusterName, storeName, childParams);
      } catch (Throwable t) {
        driveFailures.add(f.name + ": child applyOnChild threw: " + t);
        continue;
      }
      try {
        invokeVerify(childAdmin, f, storeName);
      } catch (Throwable t) {
        driveFailures.add(f.name + ": child setter not invoked correctly: " + t.getMessage());
      }
    }
    if (!driveFailures.isEmpty()) {
      fail("Per-field drive failures (" + driveFailures.size() + "):\n  - " + String.join("\n  - ", driveFailures));
    }
  }

  /**
   * Covers the child-only branches that route through {@code admin.storeMetadataUpdate(...)} —
   * the long tail of {@code Optional.ifPresent} calls in {@code applyOnChild} that the
   * trivial-field descriptor table intentionally carves out (compaction*, max*RecordSizeBytes,
   * unusedSchemaDeletion, blob*, nearlineProducer*, targetSwap*, isDavinciHeartbeatReported,
   * globalRtDivEnabled, ttlRepushEnabled, enumSchemaEvolutionAllowed, flinkVeniceViewsEnabled,
   * previousCurrentVersion, storageMode, externalStorageReadMode). Each field is set, then we
   * verify {@code storeMetadataUpdate} was invoked at least as many times as the number of
   * distinct fields we set, which flips every corresponding {@code .ifPresent} branch from
   * absent to present in one pass.
   */
  @Test
  public void testApplyOnChild_ChildOnlyMetadataFields_TriggerStoreMetadataUpdates() {
    String storeName = Utils.getUniqueString("child-meta-sweep");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setStorageMode(StorageMode.INTERNAL)
        .setExternalStorageReadMode(ExternalStorageReadMode.VENICE_ONLY)
        .setCompactionEnabled(true)
        .setCompactionThresholdMilliseconds(3600_000L)
        .setMinCompactionLagSeconds(1L)
        .setMaxCompactionLagSeconds(2L)
        .setMaxRecordSizeBytes(1024)
        .setMaxNearlineRecordSizeBytes(2048)
        .setUnusedSchemaDeletionEnabled(true)
        .setBlobTransferEnabled(true)
        .setBlobTransferInServerEnabled(ConfigCommonUtils.ActivationState.ENABLED)
        .setBlobDbEnabled(ConfigCommonUtils.ActivationState.ENABLED)
        .setNearlineProducerCompressionEnabled(true)
        .setNearlineProducerCountPerWriter(2)
        .setTargetRegionSwap("dc-1")
        .setTargetRegionSwapWaitTime(120)
        .setIsDavinciHeartbeatReported(true)
        .setGlobalRtDivEnabled(true)
        .setTTLRepushEnabled(true)
        .setEnumSchemaEvolutionAllowed(true)
        .setFlinkVeniceViewsEnabled(true)
        .setPreviousCurrentVersion(1)
        .setTargetRegionPromoted(true);

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    // 23 fields are configured above; targetRegionPromoted skips its metadata write because this store has no
    // promotable future version.
    verify(admin, atLeast(22)).storeMetadataUpdate(eq(clusterName), eq(storeName), any());
  }

  /**
   * Covers the child-side persona branch: when {@code personaName} is supplied, the resolved
   * {@link StoragePersonaRepository} from the cluster resources must receive an
   * {@code addStoresToPersona(name, [storeName])} call.
   */
  @Test
  public void testApplyOnChild_PersonaName_AddsStoreToPersona() {
    String storeName = Utils.getUniqueString("child-persona");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    HelixVeniceClusterResources resources = admin.getHelixVeniceClusterResources(clusterName);
    StoragePersonaRepository personaRepo = mock(StoragePersonaRepository.class);
    doReturn(personaRepo).when(resources).getStoragePersonaRepository();

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setStoragePersona("p1");

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    verify(personaRepo, times(1)).addStoresToPersona(eq("p1"), eq(Arrays.asList(storeName)));
  }

  /**
   * Covers the child-side lifecycle-hooks branch, which delegates to
   * {@code StoreLifecycleHooksPolicy.validateLifecycleHooks} and then calls
   * {@code admin.setStoreLifecycleHooks}.
   */
  @Test
  public void testApplyOnChild_StoreLifecycleHooks_InvokesAdminSetter() {
    String storeName = Utils.getUniqueString("child-lifecycle-hooks");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);

    LifecycleHooksRecord hook = new LifecycleHooksRecordImpl("com.example.SomeHooks", Collections.emptyMap());
    UpdateStoreQueryParams params =
        new UpdateStoreQueryParams().setStoreLifecycleHooks(Collections.singletonList(hook));

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    verify(admin, times(1)).setStoreLifecycleHooks(eq(clusterName), eq(storeName), any());
  }

  /**
   * Covers the child-side ingestion-pause branch: when {@code ingestionPauseMode} is set with a
   * regions list, the non-parent path computes {@code appliesToThisRegion} and writes through
   * {@code storeMetadataUpdate}. We don't assert the resolved persisted state here because the
   * inner lambda is not invoked on a mocked admin; the assertion is that the dispatch happened.
   */
  @Test
  public void testApplyOnChild_IngestionPauseModeWithRegions_InvokesStoreMetadataUpdate() {
    String storeName = Utils.getUniqueString("child-pause-regions");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    doReturn("dc-local").when(admin).getRegionName();

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setIngestionPauseMode(IngestionPauseMode.ALL_VERSIONS)
        .setIngestionPausedRegions(Arrays.asList("dc-local", "dc-other"));

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    verify(admin, atLeastOnce()).storeMetadataUpdate(eq(clusterName), eq(storeName), any());
  }

  /**
   * Covers the validation throw at the top of the ingestion-pause block: supplying
   * {@code ingestionPausedRegions} without {@code ingestionPauseMode} must surface as a 400.
   */
  @Test
  public void testApplyOnChild_IngestionPausedRegionsWithoutMode_Throws() {
    String storeName = Utils.getUniqueString("child-pause-no-mode");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setIngestionPausedRegions(Arrays.asList("dc-1"));

    try {
      StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);
      fail("Expected VeniceHttpException because ingestionPausedRegions was set without ingestionPauseMode");
    } catch (VeniceHttpException expected) {
      // expected
    }
  }

  /**
   * Throughput write-quota uses {@code -1} as the "no limit" sentinel; any value below {@code -1}
   * is invalid and {@code applyOnChild} must reject it before applying the update.
   */
  @Test
  public void testApplyOnChild_ThroughputQuotaBelowNegativeOne_Throws() {
    String storeName = Utils.getUniqueString("child-throughput-invalid");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);

    UpdateStoreQueryParams bytesParams = new UpdateStoreQueryParams().setThroughputQuotaInBytes(-2L);
    try {
      StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, bytesParams);
      fail("Expected VeniceException because throughputQuotaInBytes was below -1");
    } catch (VeniceException expected) {
      // expected
    }

    UpdateStoreQueryParams recordsParams = new UpdateStoreQueryParams().setThroughputQuotaInRecords(-100L);
    try {
      StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, recordsParams);
      fail("Expected VeniceException because throughputQuotaInRecords was below -1");
    } catch (VeniceException expected) {
      // expected
    }

    // The invalid updates must not have been applied.
    verify(admin, never()).storeMetadataUpdate(eq(clusterName), eq(storeName), any());
  }

  /**
   * Boundary check: {@code -1} (no limit) is a legal throughput write-quota value and must be
   * applied rather than rejected.
   */
  @Test
  public void testApplyOnChild_ThroughputQuotaNegativeOneAllowed() {
    String storeName = Utils.getUniqueString("child-throughput-no-limit");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);

    UpdateStoreQueryParams params =
        new UpdateStoreQueryParams().setThroughputQuotaInBytes(-1L).setThroughputQuotaInRecords(-1L);

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    verify(admin, atLeastOnce()).storeMetadataUpdate(eq(clusterName), eq(storeName), any());
  }

  /**
   * The same {@code >= -1} validation must guard the parent path so an invalid quota never reaches
   * the UPDATE_STORE admin message.
   */
  @Test
  public void testApplyOnParent_ThroughputQuotaBelowNegativeOne_Throws() {
    String storeName = Utils.getUniqueString("parent-throughput-invalid");
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setThroughputQuotaInBytes(-2L);
    try {
      parentAdmin.updateStore(clusterName, storeName, params);
      fail("Expected VeniceException because throughputQuotaInBytes was below -1");
    } catch (VeniceException expected) {
      // expected
    }
  }

  /**
   * Covers the hybrid block's outer guard: when any hybrid-related field is supplied,
   * {@link com.linkedin.venice.controller.HybridStoreConfigPolicy#mergeNewSettingsIntoOldHybridStoreConfig}
   * is invoked and the resulting non-empty {@code newHybridStoreConfig} drives a
   * {@code storeMetadataUpdate} dispatch (the inner lambda is the rollout to {@code Store}).
   */
  @Test
  public void testApplyOnChild_HybridBatchToHybridConversion_InvokesStoreMetadataUpdate() {
    String storeName = Utils.getUniqueString("child-batch-to-hybrid");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);

    UpdateStoreQueryParams params =
        new UpdateStoreQueryParams().setHybridRewindSeconds(86400L).setHybridOffsetLagThreshold(1000L);

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    verify(admin, atLeastOnce()).storeMetadataUpdate(eq(clusterName), eq(storeName), any());
  }

  /**
   * Covers the regions-filter early-return at the top of {@code applyOnChild}: when the supplied
   * filter does not include the current region, the method must short-circuit before invoking
   * any setter. Drives a no-op by supplying {@code owner} alongside the filter; the assertion is
   * that {@code setStoreOwner} was never called.
   */
  @Test
  public void testApplyOnChild_RegionsFilterExcludesCurrentRegion_NoOps() {
    String storeName = Utils.getUniqueString("child-region-skipped");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    VeniceControllerMultiClusterConfig multi = admin.getMultiClusterConfigs();
    doReturn("dc-current").when(multi).getRegionName();

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setRegionsFilter("dc-other").setOwner("ignored");

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    verify(admin, never()).setStoreOwner(any(), any(), any());
  }

  /**
   * Covers the {@code targetRegionPromoted=false} no-op path in {@code applyOnChild}: the flag is
   * write-only-true, so an explicit {@code false} (e.g. from a replicateAllConfigs snapshot of an
   * un-promoted store) must be treated as a no-op — {@code storeMetadataUpdate} must not be called.
   */
  @Test
  public void testApplyOnChild_TargetRegionPromotedFalse_DoesNotTriggerMetadataUpdate() {
    String storeName = Utils.getUniqueString("child-trp-false");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setTargetRegionPromoted(false);

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    verify(admin, never()).storeMetadataUpdate(any(), any(), any());
  }

  /**
   * Covers the {@code applyOnParent} wiring for {@code targetRegionPromoted}: when the flag is set
   * to {@code true} in params, the parent round-trip must (a) set {@code setStore.targetRegionPromoted=true}
   * in the Avro message and (b) add {@link com.linkedin.venice.controllerapi.ControllerApiConstants#TARGET_REGION_PROMOTED}
   * to {@code updatedConfigsList}.
   */
  @Test
  public void testApplyOnParent_TargetRegionPromoted_AppearsInAvroAndUpdatedConfigsList() {
    String storeName = Utils.getUniqueString("parent-trp");
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setTargetRegionPromoted(true);
    parentAdmin.updateStore(clusterName, storeName, params);

    UpdateStore msg = captureLastUpdateStore();
    assertTrue(msg.targetRegionPromoted, "Avro field targetRegionPromoted must be true");
    Set<String> updatedKeys = msg.updatedConfigsList.stream().map(CharSequence::toString).collect(Collectors.toSet());
    assertTrue(
        updatedKeys.contains(TARGET_REGION_PROMOTED),
        "updatedConfigsList must contain '" + TARGET_REGION_PROMOTED + "' but got: " + updatedKeys);
  }

  @Test
  public void testApplyOnParent_VeniceUnitsAndWorkloadType_SetAndClear() {
    String storeName = Utils.getUniqueString("parent-vu");
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    store.setVeniceUnits(42);
    store.setWorkloadType("LOW_LATENCY");
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    // Not provided: the current store values are carried over and neither config is marked updated.
    parentAdmin.updateStore(clusterName, storeName, new UpdateStoreQueryParams().setBatchGetLimit(100));
    UpdateStore untouched = captureLastUpdateStore();
    assertEquals(untouched.veniceUnits, Integer.valueOf(42));
    assertEquals(untouched.workloadType.toString(), "LOW_LATENCY");
    Set<String> untouchedKeys = updatedConfigKeys(untouched);
    assertFalse(untouchedKeys.contains(VENICE_UNITS), "Unprovided config must not be marked updated");
    assertFalse(untouchedKeys.contains(WORKLOAD_TYPE), "Unprovided config must not be marked updated");

    // Provided with a value.
    parentAdmin
        .updateStore(clusterName, storeName, new UpdateStoreQueryParams().setVeniceUnits(7).setWorkloadType("GENERIC"));
    UpdateStore set = captureLastUpdateStore();
    assertEquals(set.veniceUnits, Integer.valueOf(7));
    assertEquals(set.workloadType.toString(), "GENERIC");
    assertTrue(updatedConfigKeys(set).containsAll(Arrays.asList(VENICE_UNITS, WORKLOAD_TYPE)));

    // Provided as null: the clear must reach the admin message rather than being read as "unchanged".
    parentAdmin
        .updateStore(clusterName, storeName, new UpdateStoreQueryParams().setVeniceUnits(null).setWorkloadType(null));
    UpdateStore cleared = captureLastUpdateStore();
    assertNull(cleared.veniceUnits, "An explicit clear must null out veniceUnits on the admin message");
    assertNull(cleared.workloadType, "An explicit clear must null out workloadType on the admin message");
    assertTrue(
        updatedConfigKeys(cleared).containsAll(Arrays.asList(VENICE_UNITS, WORKLOAD_TYPE)),
        "An explicit clear must be replicated to child controllers");
  }

  @DataProvider(name = "etlOnboardTransitions")
  public Object[][] etlOnboardTransitions() {
    return new Object[][] { { true }, { false } };
  }

  /**
   * Both onboard paths, turning on EXTERNAL_WITH_VENICE_TRIGGER and adding the local fabric to etlActiveFabrics, must
   * hand the external ETL service the ETL config written by the same update, not the one read before it.
   */
  @Test(dataProvider = "etlOnboardTransitions")
  public void testApplyOnChild_OnboardingSeesEtlConfigFromSameUpdate(boolean firstTimeVeniceTrigger) {
    String storeName = Utils.getUniqueString("child-etl-onboard");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    VeniceControllerMultiClusterConfig multiClusterConfigs = admin.getMultiClusterConfigs();
    doReturn("dc-local").when(multiClusterConfigs).getRegionName();
    doReturn(Optional.of(mock(ExternalETLService.class))).when(admin).getExternalETLService();
    Store store = admin.getStore(clusterName, storeName);
    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setEtlInitialSlaTier("TIER_A")
        .setEtlInitialGrantAclUsers(Arrays.asList("user-a", "user-b"))
        .setEtlInitialWorkloadType("BATCH");
    if (firstTimeVeniceTrigger) {
      params.setETLStrategy(VeniceETLStrategy.EXTERNAL_WITH_VENICE_TRIGGER)
          .setRegularVersionETLEnabled(true)
          .setEtledProxyUserAccount("proxy");
    } else {
      int strategy = VeniceETLStrategy.EXTERNAL_WITH_VENICE_TRIGGER.getValue();
      store.setEtlStoreConfig(new ETLStoreConfigImpl("proxy", true, false, strategy, Arrays.asList("dc-other")));
      params.setEtlActiveFabrics(Arrays.asList("dc-other", "dc-local"));
    }
    // Like the real store repository, hand out a copy taken before the update is applied.
    doAnswer(invocation -> store.cloneStore()).when(admin).getStore(clusterName, storeName);
    doAnswer(invocation -> {
      VeniceHelixAdmin.StoreMetadataOperation operation = invocation.getArgument(2);
      operation.update(store, null);
      return null;
    }).when(admin).storeMetadataUpdate(eq(clusterName), eq(storeName), any());

    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    ArgumentCaptor<Store> onboarded = ArgumentCaptor.forClass(Store.class);
    verify(admin).onboardETLForExistingStoreVersion(onboarded.capture());
    assertEquals(store.getEtlStoreConfig().getInitialSlaTier(), "TIER_A");
    assertEquals(onboarded.getValue().getEtlStoreConfig().clone(), store.getEtlStoreConfig());
  }

  private static Set<String> updatedConfigKeys(UpdateStore msg) {
    return msg.updatedConfigsList.stream().map(CharSequence::toString).collect(Collectors.toSet());
  }

  /**
   * Covers the pre-check null-version branch in {@code applyOnChild}: when there is no future version
   * (store has no versions), {@code storeMetadataUpdate} must be skipped — the inner lambda would be
   * a no-op, so calling it would only cause an unnecessary ZK write.
   */
  @Test
  public void testApplyOnChild_NoFutureVersion_SkipsStoreMetadataUpdate() {
    String storeName = Utils.getUniqueString("child-trp-no-version");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    // newChildAdminMock returns a store with no versions; getLargestUsedVersionNumber() == 0,
    // getVersion(0) == null → pre-check must skip storeMetadataUpdate.

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setTargetRegionPromoted(true);
    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    verify(admin, never()).storeMetadataUpdate(any(), any(), any());
  }

  /**
   * Covers the pre-check branch in {@code applyOnChild}: when the latest version is already promoted,
   * {@code storeMetadataUpdate} must be skipped entirely to avoid an unnecessary ZK write.
   */
  @Test
  public void testApplyOnChild_VersionAlreadyPromoted_SkipsStoreMetadataUpdate() {
    String storeName = Utils.getUniqueString("child-trp-already");
    VeniceHelixAdmin admin = newChildAdminMock(storeName);
    // Add a real version and mark it as already promoted
    Store store = admin.getStore(clusterName, storeName);
    Version v1 = new VersionImpl(storeName, 1, "push-id-1");
    store.addVersion(v1);
    store.setVersionTargetRegionPromoted(1, true);

    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setTargetRegionPromoted(true);
    StoreConfigUpdater.applyOnChild(admin, clusterName, storeName, params);

    verify(admin, never()).storeMetadataUpdate(any(), any(), any());
  }

  /**
   * Covers the {@code applyOnParent} no-op path for {@code targetRegionPromoted=false}: the flag is
   * write-only-true, so an explicit {@code false} must NOT appear in {@code updatedConfigsList} and
   * must NOT set {@code targetRegionPromoted=true} in the Avro message.
   */
  @Test
  public void testApplyOnParent_TargetRegionPromotedFalse_NotInUpdatedConfigsList() {
    String storeName = Utils.getUniqueString("parent-trp-false");
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    parentAdmin.initStorageCluster(clusterName);

    // Pair with an owner update so the command has at least one real change; otherwise the parent
    // throws "command didn't change any specific store config".
    UpdateStoreQueryParams params = new UpdateStoreQueryParams().setTargetRegionPromoted(false).setOwner("new-owner");
    parentAdmin.updateStore(clusterName, storeName, params);

    UpdateStore msg = captureLastUpdateStore();
    Set<String> updatedKeys = msg.updatedConfigsList.stream().map(CharSequence::toString).collect(Collectors.toSet());
    assertFalse(
        updatedKeys.contains(TARGET_REGION_PROMOTED),
        "updatedConfigsList must NOT contain '" + TARGET_REGION_PROMOTED + "' when value is false");
    assertFalse(msg.targetRegionPromoted, "Avro field must not be set to true when param is false");
  }

  // ===== helpers =====

  private UpdateStore captureLastUpdateStore() {
    ArgumentCaptor<byte[]> valueCaptor = ArgumentCaptor.forClass(byte[].class);
    ArgumentCaptor<Integer> schemaCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(veniceWriter, atLeastOnce())
        .put(any(), valueCaptor.capture(), schemaCaptor.capture(), any(), any(), anyLong(), any(), any(), any(), any());
    List<byte[]> values = valueCaptor.getAllValues();
    List<Integer> schemas = schemaCaptor.getAllValues();
    byte[] lastValue = values.get(values.size() - 1);
    int lastSchema = schemas.get(schemas.size() - 1);
    AdminOperation op = adminOperationSerializer.deserialize(ByteBuffer.wrap(lastValue), lastSchema);
    return (UpdateStore) op.payloadUnion;
  }

  private Object readAvroField(UpdateStore msg, String fieldName) throws Exception {
    Field f = UpdateStore.class.getField(fieldName);
    return f.get(msg);
  }

  private boolean eqUnboxed(Object a, Object b) {
    if (a == null) {
      return b == null;
    }
    if (b == null) {
      return false;
    }
    if (a instanceof Number && b instanceof Number) {
      return ((Number) a).longValue() == ((Number) b).longValue();
    }
    return a.equals(b);
  }

  /**
   * Invokes {@code verify(admin).<setterName>(eq(cluster), eq(store), eq(value))} via reflection,
   * so the per-field descriptor list stays the single source of truth.
   */
  private void invokeVerify(VeniceHelixAdmin admin, TrivialField f, String store) throws Exception {
    VeniceHelixAdmin verifyHandle = verify(admin, times(1));
    Method m = VeniceHelixAdmin.class.getMethod(f.childSetterName, String.class, String.class, f.childSetterValueType);
    m.invoke(verifyHandle, clusterName, store, f.childExpectedArg);
  }

  /**
   * Builds a {@code VeniceHelixAdmin} mock with the minimum stubs needed for {@link
   * StoreConfigUpdater#applyOnChild} to reach every trivial-field setter call:
   * <ul>
   *   <li>{@code getStore(cluster, store)} returns a real {@link Store} so the early-return guard
   *       passes.</li>
   *   <li>{@code getHelixVeniceClusterResources(cluster).getConfig()} returns a mock so the
   *       unconditional {@code clusterConfig} fetch (before the hybrid block) doesn't NPE.</li>
   *   <li>{@code getMultiClusterConfigs()} returns a deep-stub so the regions-filter guard (only
   *       entered when {@code regionsFilter} is set) stays a no-op.</li>
   * </ul>
   */
  private VeniceHelixAdmin newChildAdminMock(String storeName) {
    VeniceHelixAdmin admin = mock(VeniceHelixAdmin.class);
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    doReturn(store).when(admin).getStore(clusterName, storeName);

    HelixVeniceClusterResources childResources = mock(HelixVeniceClusterResources.class);
    VeniceControllerClusterConfig childConfig = mock(VeniceControllerClusterConfig.class);
    doReturn(childConfig).when(childResources).getConfig();
    doReturn(mock(ZkRoutersClusterManager.class)).when(childResources).getRoutersClusterManager();
    doReturn(childResources).when(admin).getHelixVeniceClusterResources(clusterName);

    VeniceControllerMultiClusterConfig multi = mock(VeniceControllerMultiClusterConfig.class, RETURNS_DEEP_STUBS);
    doReturn(multi).when(admin).getMultiClusterConfigs();
    doReturn(new PubSubTopicRepository()).when(admin).getPubSubTopicRepository();

    return admin;
  }

  /**
   * A lifecycle hook that records the {@link VeniceProperties} passed to its constructor.
   * Uses {@link AtomicReference} to avoid writing to a static field from an instance method.
   */
  public static class PropsCapturingHook extends StoreLifecycleHooks {
    static final AtomicReference<VeniceProperties> capturedProps = new AtomicReference<>();

    public PropsCapturingHook(VeniceProperties props) {
      super(props);
      capturedProps.set(props);
    }
  }

  /**
   * Verifies that {@code applyOnParent} passes the real controller {@link VeniceProperties} to
   * the lifecycle hook constructor, not {@code VeniceProperties.empty()}. This is the core
   * behavioral contract introduced by this fix: hooks that require real infrastructure config
   * in their constructor must receive it during pre-flight validation.
   */
  @Test
  public void testApplyOnParent_LifecycleHookReceivesRealControllerProps() {
    String storeName = Utils.getUniqueString("parent-props-hook");
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);

    Properties rawProps = new Properties();
    rawProps.setProperty("grpc.endpoint", "test-host:1234");
    VeniceProperties controllerProps = new VeniceProperties(rawProps);
    VeniceControllerClusterConfig mockClusterConfig = mock(VeniceControllerClusterConfig.class);
    doReturn(controllerProps).when(mockClusterConfig).getProps();
    VeniceControllerMultiClusterConfig mockMultiConfig = mock(VeniceControllerMultiClusterConfig.class);
    doReturn(mockClusterConfig).when(mockMultiConfig).getCommonConfig();
    doReturn(mockMultiConfig).when(internalAdmin).getMultiClusterConfigs();
    parentAdmin.initStorageCluster(clusterName);

    PropsCapturingHook.capturedProps.set(null);
    String hookClassName = StoreConfigUpdaterTest.class.getName() + "$PropsCapturingHook";
    LifecycleHooksRecord hook = new LifecycleHooksRecordImpl(hookClassName, Collections.emptyMap());
    UpdateStoreQueryParams params =
        new UpdateStoreQueryParams().setStoreLifecycleHooks(Collections.singletonList(hook));

    parentAdmin.updateStore(clusterName, storeName, params);

    assertSame(
        controllerProps,
        PropsCapturingHook.capturedProps.get(),
        "Hook constructor must receive the exact controller VeniceProperties instance");
  }

  /**
   * Verifies that a non-existent lifecycle hook class name causes {@code applyOnParent} to throw
   * a {@link VeniceException} — the class-existence check is preserved.
   */
  @Test(expectedExceptions = VeniceException.class)
  public void testApplyOnParent_LifecycleHookWithMissingClass_Throws() {
    String storeName = Utils.getUniqueString("parent-missing-hook");
    Store store = TestUtils.createTestStore(storeName, "test-owner", System.currentTimeMillis());
    doReturn(store).when(internalAdmin).getStore(clusterName, storeName);
    doReturn(mock(VeniceControllerMultiClusterConfig.class, RETURNS_DEEP_STUBS)).when(internalAdmin)
        .getMultiClusterConfigs();
    parentAdmin.initStorageCluster(clusterName);

    LifecycleHooksRecord hook =
        new LifecycleHooksRecordImpl("com.example.NonExistentLifecycleHook", Collections.emptyMap());
    UpdateStoreQueryParams params =
        new UpdateStoreQueryParams().setStoreLifecycleHooks(Collections.singletonList(hook));

    parentAdmin.updateStore(clusterName, storeName, params);
  }
}
