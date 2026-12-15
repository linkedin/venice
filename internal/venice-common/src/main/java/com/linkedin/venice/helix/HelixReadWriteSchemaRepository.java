package com.linkedin.venice.helix;

import com.linkedin.avroutil1.compatibility.AvroCompatibilityHelper;
import com.linkedin.venice.VeniceConstants;
import com.linkedin.venice.exceptions.SchemaDuplicateException;
import com.linkedin.venice.exceptions.SchemaIncompatibilityException;
import com.linkedin.venice.exceptions.StoreKeySchemaExistException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceNoStoreException;
import com.linkedin.venice.meta.ReadOnlyStore;
import com.linkedin.venice.meta.ReadWriteSchemaRepository;
import com.linkedin.venice.meta.ReadWriteStoreRepository;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.ValueSchemaCreatedListener;
import com.linkedin.venice.schema.GeneratedSchemaID;
import com.linkedin.venice.schema.SchemaData;
import com.linkedin.venice.schema.SchemaEntry;
import com.linkedin.venice.schema.avro.DirectionalSchemaCompatibilityType;
import com.linkedin.venice.schema.rmd.RmdSchemaEntry;
import com.linkedin.venice.schema.writecompute.DerivedSchemaEntry;
import com.linkedin.venice.system.store.MetaStoreWriter;
import com.linkedin.venice.utils.AvroSchemaUtils;
import com.linkedin.venice.utils.locks.AutoCloseableLock;
import com.linkedin.venice.utils.locks.ClusterLockManager;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import org.apache.avro.Schema;
import org.apache.helix.zookeeper.impl.client.ZkClient;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * This class is used to add schema entries for stores.
 * There are 4 types of schema entries
 *
 * 1. Key schema
 *    ZK Path: ${cluster_name}/Stores/${store_name}/key-schema/1
 *    Each store only has 1 key schema and the schema is immutable.
 *
 * 2. Value schema
 *    ZK Path: ${cluster_name}/Stores/${store_name}/value-schema/${value_schema_id}
 *    Value schemas are evolvable. Stores can have multiple value schemas and each
 *    value schema is forwards/backwards compatible with others.
 * 3. Derived schema
 *    ZK Path: ${cluster_name}/Stores/${store_name}/derived-schema/${value_schema_id}_${derived_schema_id}
 *    Each value schema can have multiple derived schemas. check out
 *    {@link DerivedSchemaEntry} for more
 *    details.
 *
 * 3. Replication metadata schema
 *  *    ZK Path: ${cluster_name}/Stores/${store_name}/timestamp-metadata-schema/${value_schema_id}-${replication_metadata_version_id}
 *  *
 * Check out {@link SchemaEntrySerializer} and {@link DerivedSchemaEntrySerializer}
 * to see how schemas are ser-ded.
 *
 * ReadWriteSchemaRepository doesn't cache existing schemas locally and it always
 * queries ZK for currently values. This is a different behavior compared to
 * {@link com.linkedin.venice.meta.ReadOnlyStoreRepository} where values always
 * get cached and future update callbacks are registered.
 *
 * Notice: Users should not instantiate this class elsewhere than in the leader
 * Controller and there should be always only 1 ReadWriteSchemaRepository per cluster.
 * Instantiating multiple ReadWriteSchemaRepository will lead to race conditions in
 * ZK.
 */
public class HelixReadWriteSchemaRepository implements ReadWriteSchemaRepository {
  private static final Logger logger = LogManager.getLogger(HelixReadWriteSchemaRepository.class);

  private final HelixSchemaAccessor accessor;

  // Store repository to check store related info
  private final ReadWriteStoreRepository storeRepository;

  private final Optional<MetaStoreWriter> metaStoreWriter;
  private final ClusterLockManager clusterLockManager;

  private final Set<ValueSchemaCreatedListener> valueSchemaCreatedListeners = new CopyOnWriteArraySet<>();

  public HelixReadWriteSchemaRepository(
      ReadWriteStoreRepository storeRepository,
      Optional<MetaStoreWriter> metaStoreWriter,
      HelixSchemaAccessor accessor) {
    this(storeRepository, metaStoreWriter, accessor, null);
  }

  public HelixReadWriteSchemaRepository(
      ReadWriteStoreRepository storeRepository,
      Optional<MetaStoreWriter> metaStoreWriter,
      HelixSchemaAccessor accessor,
      ClusterLockManager clusterLockManager) {
    if (metaStoreWriter.isPresent() && clusterLockManager == null) {
      throw new IllegalArgumentException("Metadata schema writers require the regular-store lock manager");
    }
    this.storeRepository = storeRepository;
    this.metaStoreWriter = metaStoreWriter;
    this.accessor = accessor;
    this.clusterLockManager = clusterLockManager;
  }

  public HelixReadWriteSchemaRepository(
      HelixReadWriteStoreRepository storeRepository,
      ZkClient zkClient,
      HelixAdapterSerializer adapter,
      String clusterName,
      Optional<MetaStoreWriter> metaStoreWriter,
      int refreshAttemptsForZkReconnect) {
    this(
        storeRepository,
        metaStoreWriter,
        new HelixSchemaAccessor(zkClient, adapter, clusterName, refreshAttemptsForZkReconnect),
        storeRepository.clusterLockManager);
  }

  /**
   * Get key schema for the given store.
   * Fetch from zookeeper directly.
   *
   * @throws {@link com.linkedin.venice.exceptions.VeniceNoStoreException} if the store doesn't exist;
   * @return
   *    null if key schema doesn't exist;
   *    schema entry if exists;
   */
  @Override
  public SchemaEntry getKeySchema(String storeName) {
    preCheckStoreCondition(storeName);

    return accessor.getKeySchema(storeName);
  }

  /**
   * Get value schema for the given store and schema id.
   * Fetch from zookeeper directly.
   *
   * @throws {@link com.linkedin.venice.exceptions.VeniceNoStoreException} if the store doesn't exist;
   * @return
   *    null if the schema doesn't exist;
   *    schema entry if exists;
   */
  @Override
  public SchemaEntry getValueSchema(String storeName, int id) {
    preCheckStoreCondition(storeName);

    return accessor.getValueSchema(storeName, String.valueOf(id));
  }

  /**
   * Check whether the given value schema id exists in the given store or not.
   * Fetch from zookeeper directly.
   *
   * @throws {@link com.linkedin.venice.exceptions.VeniceNoStoreException} if the store doesn't exist;
   * @return
   *    null if the schema doesn't exist;
   *    schema entry if exists;
   */
  @Override
  public boolean hasValueSchema(String storeName, int id) {
    return getValueSchema(storeName, id) != null;
  }

  /**
   * This function is used to retrieve value schema id for the given store and schema. Attempts to get the schema that
   * matches exactly. If multiple matching schemas are found then the id of the latest added schema is returned.
   *
   * @throws {@link com.linkedin.venice.exceptions.VeniceNoStoreException} if the store doesn't exist;
   * @throws {@link org.apache.avro.SchemaParseException} if the schema is invalid;
   * @return
   *    {@link com.linkedin.venice.schema.SchemaData#INVALID_VALUE_SCHEMA_ID}, if the schema doesn't exist in the given store;
   *    schema id (int), if the schema exists in the given store;
   */
  @Override
  public int getValueSchemaId(String storeName, String valueSchemaStr) {
    preCheckStoreCondition(storeName);

    Collection<SchemaEntry> valueSchemas = getValueSchemas(storeName);
    SchemaEntry valueSchemaEntry = new SchemaEntry(SchemaData.INVALID_VALUE_SCHEMA_ID, valueSchemaStr);

    return AvroSchemaUtils.getSchemaIdCanonicalMatch(valueSchemas, valueSchemaEntry);
  }

  /**
   * This function is used to retrieve all the value schemas for the given store.
   * Fetch from zookeeper directly.
   *
   * @throws {@link com.linkedin.venice.exceptions.VeniceNoStoreException} if the store doesn't exist;
   */
  @Override
  public Collection<SchemaEntry> getValueSchemas(String storeName) {
    preCheckStoreCondition(storeName);

    return accessor.getAllValueSchemas(storeName);
  }

  @Override
  public Collection<DerivedSchemaEntry> getDerivedSchemas(String storeName) {
    preCheckStoreCondition(storeName);

    return accessor.getAllDerivedSchemas(storeName);
  }

  @Override
  public SchemaEntry getSupersetOrLatestValueSchema(String storeName) {
    SchemaEntry supersetSchema = getSupersetSchema(storeName);
    if (supersetSchema != null) {
      return supersetSchema;
    }
    int maxValueSchemaId = -1;
    SchemaEntry latestSchema = null;
    Collection<SchemaEntry> valueSchemas = getValueSchemas(storeName);
    for (SchemaEntry schema: valueSchemas) {
      if (schema.getId() > maxValueSchemaId) {
        maxValueSchemaId = schema.getId();
        latestSchema = schema;
      }
    }
    return latestSchema;
  }

  @Override
  public SchemaEntry getSupersetSchema(String storeName) {
    int supersetSchemaID = getSupersetSchemaID(storeName);
    if (supersetSchemaID == SchemaData.INVALID_VALUE_SCHEMA_ID) {
      return null;
    }
    return accessor.getValueSchema(storeName, String.valueOf(supersetSchemaID));
  }

  private int getSupersetSchemaID(String storeName) {
    Store store = storeRepository.getStoreOrThrow(storeName);
    return store.getLatestSuperSetValueSchemaId();
  }

  @Override
  public DerivedSchemaEntry getLatestDerivedSchema(String storeName, int valueSchemaId) {
    preCheckStoreCondition(storeName);
    List<DerivedSchemaEntry> derivedSchemaList = getDerivedSchemaMap(storeName).get(valueSchemaId);

    if (derivedSchemaList == null || derivedSchemaList.isEmpty()) {
      throw new VeniceException("No derived schema found corresponding to store: " + storeName);
    }

    return derivedSchemaList.stream().max(Comparator.comparing(DerivedSchemaEntry::getId)).get();
  }

  @Override
  public DerivedSchemaEntry getDerivedSchema(String storeName, int valueSchemaId, int derivedSchemaId) {
    preCheckStoreCondition(storeName);

    String idPairStr = valueSchemaId + HelixSchemaAccessor.MULTIPART_SCHEMA_VERSION_DELIMITER + derivedSchemaId;

    return accessor.getDerivedSchema(storeName, idPairStr);
  }

  /**
   * Set up key schema for the given store.
   *
   * @throws {@link com.linkedin.venice.exceptions.VeniceNoStoreException}, if store doesn't exist;
   * @throws {@link com.linkedin.venice.exceptions.StoreKeySchemaExistException}, if key schema already exists;
   * @throws {@link org.apache.avro.SchemaParseException}, if key schema is invalid;
   * @throws {@link com.linkedin.venice.exceptions.VeniceException}, if zookeeper update fails;
   */
  @Override
  public SchemaEntry initKeySchema(String storeName, String schemaStr) {
    preCheckStoreCondition(storeName);
    SchemaEntry keySchemaEntry = new SchemaEntry(Integer.parseInt(HelixSchemaAccessor.KEY_SCHEMA_ID), schemaStr);
    SchemaEntry existingKeySchema = getKeySchema(storeName);

    if (existingKeySchema != null) {
      if (existingKeySchema.equals(keySchemaEntry)) {
        return existingKeySchema;
      } else {
        throw StoreKeySchemaExistException.newExceptionForStore(storeName);
      }
    }

    accessor.createKeySchema(storeName, keySchemaEntry);
    return keySchemaEntry;
  }

  /**
   * Add new value schema for the given store.
   *
   * @throws {@link com.linkedin.venice.exceptions.VeniceNoStoreException} if the store doesn't exist;
   * @throws {@link org.apache.avro.SchemaParseException}, if key schema is invalid;
   * @throws {@link SchemaIncompatibilityException}, if the new schema is
   *  incompatible with the previous value schemas;
   * @throws {@link com.linkedin.venice.exceptions.VeniceException}, if updating zookeeper fails;
   * @return schema entry if the schema is successfully added or already exists.
   */
  @Override
  public SchemaEntry addValueSchema(
      String storeName,
      String schemaStr,
      DirectionalSchemaCompatibilityType expectedCompatibilityType) {
    // Store creation already takes the store lock before calling into this repository.
    try (AutoCloseableLock ignored = lockMetadataSchemaWrites(storeName)) {
      synchronized (this) {
        int schemaId = preCheckValueSchemaAndGetNextAvailableId(storeName, schemaStr, expectedCompatibilityType);
        return addValueSchemaLocked(storeName, schemaStr, schemaId);
      }
    }
  }

  @Override
  public SchemaEntry addValueSchema(String storeName, String schemaStr, int schemaId) {
    try (AutoCloseableLock ignored = lockMetadataSchemaWrites(storeName)) {
      synchronized (this) {
        return addValueSchemaLocked(storeName, schemaStr, schemaId);
      }
    }
  }

  /**
   * Pre-condition: caller holds {@code this} monitor.
   *
   * <p>Listeners fire only when this call creates a new schema, while still holding the lock
   * so persist order matches dispatch order. Explicit IDs are preserved for idempotent registrations.
   */
  private SchemaEntry addValueSchemaLocked(String storeName, String schemaStr, int schemaId) {
    SchemaEntry newValueSchemaEntry = new SchemaEntry(schemaId, schemaStr);
    boolean created = false;

    if (schemaId == SchemaData.DUPLICATE_VALUE_SCHEMA_CODE) {
      int dupSchemaId = getNextAvailableSchemaId(
          storeName,
          getValueSchemas(storeName),
          newValueSchemaEntry,
          DirectionalSchemaCompatibilityType.FULL);
      if (dupSchemaId == SchemaData.DUPLICATE_VALUE_SCHEMA_CODE) {
        logger.info("Value schema already exists. Skipping adding it to the schema repository. Schema: {}.", schemaStr);
      } else { // there is some doc field update
        newValueSchemaEntry = new SchemaEntry(dupSchemaId, schemaStr);
        created = accessor.addValueSchemaIfAbsent(storeName, newValueSchemaEntry);
        logger.info("Adding similar schema to the schema repository for doc field update. Schema: {}.", schemaStr);
      }
    } else {
      created = accessor.addValueSchemaIfAbsent(storeName, newValueSchemaEntry);
    }
    publishValueSchemaSnapshot(storeName);
    if (created) {
      maybeNotifyValueSchemaCreated(storeName, storeRepository.getStore(storeName), newValueSchemaEntry);
    }
    return newValueSchemaEntry;
  }

  @Override
  public void registerValueSchemaCreatedListener(ValueSchemaCreatedListener listener) {
    valueSchemaCreatedListeners.add(listener);
  }

  @Override
  public void unregisterValueSchemaCreatedListener(ValueSchemaCreatedListener listener) {
    valueSchemaCreatedListeners.remove(listener);
  }

  /**
   * Fires {@link ValueSchemaCreatedListener}s for an {@code addValueSchema} result. Invoked from
   * inside the {@code synchronized (this)} write block so the persisted order matches the
   * listener-dispatch order; this means a slow listener will extend the lock window.
   *
   * <p>No-ops in two cases:
   * <ul>
   *   <li>{@code result.getId()} is {@link SchemaData#DUPLICATE_VALUE_SCHEMA_CODE} — the schema was
   *       already registered, so nothing was newly persisted.
   *   <li>{@code store} is {@code null} — the store was deleted concurrently between the schema
   *       write and this dispatch. A warn-level log records {@code storeName} and the schema id.
   * </ul>
   *
   * <p>The {@code store} snapshot is wrapped in {@link ReadOnlyStore} before being handed to
   * listeners so they cannot mutate the controller's in-memory state.
   *
   * <p>Listeners are invoked sequentially in registration order. {@link Exception}s thrown by a
   * listener are logged (with the listener's class, store, and schema id) and swallowed so that
   * subsequent listeners still run; fatal {@link Error}s propagate.
   *
   * @param storeName the store the schema was added to; used in logs even when {@code store} is null
   * @param store     the store snapshot taken right after the persist; nullable on concurrent delete
   * @param result    the schema entry returned by {@link #addValueSchemaLocked}
   */
  private void maybeNotifyValueSchemaCreated(String storeName, Store store, SchemaEntry result) {
    if (result.getId() == SchemaData.DUPLICATE_VALUE_SCHEMA_CODE) {
      return;
    }
    if (store == null) {
      logger.warn(
          "Skipping value schema created event for store: {}, schema id: {}: store snapshot is null, "
              + "likely deleted concurrently between the schema write and the listener dispatch.",
          storeName,
          result.getId());
      return;
    }
    ReadOnlyStore readOnlyStore = new ReadOnlyStore(store);
    for (ValueSchemaCreatedListener listener: valueSchemaCreatedListeners) {
      try {
        listener.handleValueSchemaCreated(readOnlyStore, result);
      } catch (Exception e) {
        logger.error(
            "Listener {} threw while handling value schema created event for store: {}, schema id: {}. "
                + "Continuing to dispatch to remaining listeners.",
            listener.getClass().getName(),
            storeName,
            result.getId(),
            e);
      }
    }
  }

  /**
   * Check if the incoming schema is a valid schema and return the next available schema ID.
   *
   * Venice pre-checks 3 things:
   * 1. If the store is existing or not
   * 2. If the incoming schema contains any reserved fields
   * 3. If the incoming schema is duplicate with current's.
   *
   * @return next available ID if it's a valid schema or {@link SchemaData#DUPLICATE_VALUE_SCHEMA_CODE}
   * if it's a duplicate
   */
  @Override
  public int preCheckValueSchemaAndGetNextAvailableId(
      String storeName,
      String valueSchemaStr,
      DirectionalSchemaCompatibilityType expectedCompatibilityType) {
    preCheckStoreCondition(storeName);

    SchemaEntry valueSchemaEntry = new SchemaEntry(SchemaData.UNKNOWN_SCHEMA_ID, valueSchemaStr);

    // Make sure the value schema doesn't contain the reserved field name in the top level.
    if (valueSchemaEntry.getSchema().getType() == Schema.Type.RECORD
        && valueSchemaEntry.getSchema().getField(VeniceConstants.VENICE_COMPUTATION_ERROR_MAP_FIELD_NAME) != null) {
      throw new VeniceException(
          "Field name: " + VeniceConstants.VENICE_COMPUTATION_ERROR_MAP_FIELD_NAME + " is reserved,"
              + " please don't use it in the value schema");
    }

    return getNextAvailableSchemaId(storeName, getValueSchemas(storeName), valueSchemaEntry, expectedCompatibilityType);
  }

  @Override
  public int preCheckDerivedSchemaAndGetNextAvailableId(String storeName, int valueSchemaId, String derivedSchemaStr) {
    preCheckStoreCondition(storeName);

    DerivedSchemaEntry derivedSchemaEntry =
        new DerivedSchemaEntry(valueSchemaId, SchemaData.UNKNOWN_SCHEMA_ID, derivedSchemaStr);

    return getNextAvailableSchemaId(
        storeName,
        getDerivedSchemaMap(storeName).get(valueSchemaId),
        derivedSchemaEntry,
        DirectionalSchemaCompatibilityType.BACKWARD);
  }

  @Override
  public synchronized DerivedSchemaEntry addDerivedSchema(String storeName, String schemaStr, int valueSchemaId) {
    preCheckStoreCondition(storeName);

    DerivedSchemaEntry newDerivedSchemaEntry =
        new DerivedSchemaEntry(valueSchemaId, SchemaData.UNKNOWN_SCHEMA_ID, schemaStr);
    return addDerivedSchema(
        storeName,
        schemaStr,
        valueSchemaId,
        getNextAvailableSchemaId(
            storeName,
            getDerivedSchemaMap(storeName).get(valueSchemaId),
            newDerivedSchemaEntry,
            DirectionalSchemaCompatibilityType.NONE));
  }

  @Override
  public synchronized DerivedSchemaEntry addDerivedSchema(
      String storeName,
      String schemaStr,
      int valueSchemaId,
      int derivedSchemaId) {
    DerivedSchemaEntry newDerivedSchemaEntry = new DerivedSchemaEntry(valueSchemaId, derivedSchemaId, schemaStr);

    if (derivedSchemaId == SchemaData.DUPLICATE_VALUE_SCHEMA_CODE) {
      logger.info("derived schema is already existing. Skip adding it to repository. Schema: {}.", schemaStr);
    } else {
      accessor.addDerivedSchema(storeName, newDerivedSchemaEntry);
    }

    return newDerivedSchemaEntry;
  }

  @Override
  public DerivedSchemaEntry removeDerivedSchema(String storeName, int valueSchemaId, int derivedSchemaId) {
    DerivedSchemaEntry derivedSchemaEntry = getDerivedSchema(storeName, valueSchemaId, derivedSchemaId);
    String idPairStr = valueSchemaId + HelixSchemaAccessor.MULTIPART_SCHEMA_VERSION_DELIMITER + derivedSchemaId;

    if (derivedSchemaEntry == null) {
      logger.info(
          "Ignore removing derived schema for store: {} id pair: {}, because it doesn't exist.",
          storeName,
          idPairStr);
      return null;
    }

    accessor.removeDerivedSchema(storeName, idPairStr);
    return derivedSchemaEntry;
  }

  private int getNextAvailableSchemaId(
      String storeName,
      Collection<? extends SchemaEntry> schemaEntries,
      SchemaEntry newSchemaEntry,
      DirectionalSchemaCompatibilityType expectedCompatibilityType) {
    int newValueSchemaId;
    try {
      if (schemaEntries == null || schemaEntries.isEmpty()) {
        newValueSchemaId = HelixSchemaAccessor.VALUE_SCHEMA_STARTING_ID;
      } else {
        Store store = storeRepository.getStoreOrThrow(storeName);
        boolean enumSchemaEvolutionAllowed = store.isEnumSchemaEvolutionAllowed();
        newValueSchemaId = schemaEntries.stream().map(schemaEntry -> {
          if (schemaEntry.equals(newSchemaEntry)
              && !AvroSchemaUtils.hasDocFieldChange(newSchemaEntry.getSchema(), schemaEntry.getSchema())) {
            throw new SchemaDuplicateException(schemaEntry, newSchemaEntry);
          }
          if (!schemaEntry
              .isNewSchemaCompatible(newSchemaEntry, expectedCompatibilityType, enumSchemaEvolutionAllowed)) {
            throw new SchemaIncompatibilityException(schemaEntry, newSchemaEntry);
          }

          return schemaEntry.getId();
        }).max(Integer::compare).get() + 1;
      }
    } catch (SchemaDuplicateException e) {
      logger.warn(
          "Exception occurred while fetching next available schemaId for store: {}. Msg: {}",
          storeName,
          e.getMessage());
      newValueSchemaId = SchemaData.DUPLICATE_VALUE_SCHEMA_CODE;
    }

    return newValueSchemaId;
  }

  @Override
  public GeneratedSchemaID getDerivedSchemaId(String storeName, String derivedSchemaStr) {
    preCheckStoreCondition(storeName);
    Schema derivedSchema = Schema.parse(derivedSchemaStr);
    String derivedSchemaStrToFind = AvroCompatibilityHelper.toParsingForm(derivedSchema);

    for (DerivedSchemaEntry derivedSchemaEntry: accessor.getAllDerivedSchemas(storeName)) {
      if (derivedSchemaStrToFind.equals(derivedSchemaEntry.getCanonicalSchemaStr())) {
        return new GeneratedSchemaID(derivedSchemaEntry.getValueSchemaID(), derivedSchemaEntry.getId());
      }
    }

    return GeneratedSchemaID.INVALID;
  }

  private Map<Integer, List<DerivedSchemaEntry>> getDerivedSchemaMap(String storeName) {
    preCheckStoreCondition(storeName);

    Map<Integer, List<DerivedSchemaEntry>> derivedSchemaEntryMap = new HashMap<>();
    accessor.getAllDerivedSchemas(storeName)
        .forEach(
            derivedSchemaEntry -> derivedSchemaEntryMap
                .computeIfAbsent(derivedSchemaEntry.getValueSchemaID(), id -> new ArrayList<>())
                .add(derivedSchemaEntry));

    return derivedSchemaEntryMap;
  }

  @Override
  public void removeValueSchema(String storeName, int valueSchemaId) {
    try (AutoCloseableLock ignored = lockMetadataSchemaWrites(storeName)) {
      preCheckStoreCondition(storeName);
      if (getSupersetOrLatestValueSchema(storeName).getId() == valueSchemaId) {
        logger.error("Should not remove latest schema id {} for store {}", valueSchemaId, storeName);
        return;
      }
      accessor.removeValueSchema(storeName, valueSchemaId);
      publishValueSchemaSnapshot(storeName);
    }
  }

  private AutoCloseableLock lockMetadataSchemaWrites(String storeName) {
    return metaStoreWriter.isPresent() ? clusterLockManager.createStoreWriteLock(storeName) : null;
  }

  private void publishValueSchemaSnapshot(String storeName) {
    Store store = storeRepository.getStoreOrThrow(storeName);
    if (store.isStoreMetaSystemStoreEnabled() && !store.isStoreMetaSystemStoreExplicitlyDisabled()
        && metaStoreWriter.isPresent()) {
      metaStoreWriter.get().writeStoreValueSchemas(storeName, getValueSchemas(storeName));
    }
  }

  // test only
  void forceRemoveValueSchema(String storeName, int valueSchemaId) {
    accessor.removeValueSchema(storeName, valueSchemaId);
  }

  @Override
  public Collection<RmdSchemaEntry> getReplicationMetadataSchemas(String storeName) {
    preCheckStoreCondition(storeName);

    return accessor.getAllReplicationMetadataSchemas(storeName);
  }

  @Override
  public RmdSchemaEntry getReplicationMetadataSchema(
      String storeName,
      int valueSchemaId,
      int replicationMetadataVersionId) {
    preCheckStoreCondition(storeName);

    String idPairStr =
        valueSchemaId + HelixSchemaAccessor.MULTIPART_SCHEMA_VERSION_DELIMITER + replicationMetadataVersionId;

    return accessor.getReplicationMetadataSchema(storeName, idPairStr);
  }

  public RmdSchemaEntry addReplicationMetadataSchema(
      String storeName,
      int valueSchemaId,
      String replicationMetadataSchemaStr,
      int replicationMetadataVersionId) {
    RmdSchemaEntry rmdSchemaEntry =
        new RmdSchemaEntry(valueSchemaId, replicationMetadataVersionId, replicationMetadataSchemaStr);

    if (replicationMetadataVersionId == SchemaData.DUPLICATE_VALUE_SCHEMA_CODE) {
      logger.info(
          "Replication metadata schema already exists. Skip adding it to repository. Schema: {}.",
          replicationMetadataSchemaStr);
    } else {
      accessor.addReplicationMetadataSchema(storeName, rmdSchemaEntry);
    }

    return rmdSchemaEntry;
  }

  @Override
  public void refresh() {
  }

  @Override
  public void clear() {
  }

  void preCheckStoreCondition(String storeName) {
    if (!storeRepository.hasStore(storeName)) {
      throw new VeniceNoStoreException(storeName);
    }
  }
}
