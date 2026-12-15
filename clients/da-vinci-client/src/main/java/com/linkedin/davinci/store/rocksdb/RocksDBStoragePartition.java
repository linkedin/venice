package com.linkedin.davinci.store.rocksdb;

import static com.linkedin.davinci.store.AbstractStorageEngine.METADATA_PARTITION_ID;

import com.linkedin.davinci.callback.BytesStreamingCallback;
import com.linkedin.davinci.stats.RocksDBMemoryStats;
import com.linkedin.davinci.store.AbstractStorageIterator;
import com.linkedin.davinci.store.AbstractStoragePartition;
import com.linkedin.davinci.store.StoragePartitionConfig;
import com.linkedin.venice.annotation.VisibleForTesting;
import com.linkedin.venice.exceptions.DiskLimitExhaustedException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.store.rocksdb.RocksDBUtils;
import com.linkedin.venice.utils.ConfigCommonUtils.ActivationState;
import com.linkedin.venice.utils.LatencyUtils;
import com.linkedin.venice.utils.Utils;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;
import javax.annotation.concurrent.NotThreadSafe;
import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.ByteBufferGetStatus;
import org.rocksdb.Cache;
import org.rocksdb.Checkpoint;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.EnvOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.MemoryUsageType;
import org.rocksdb.MemoryUtil;
import org.rocksdb.Options;
import org.rocksdb.PlainTableConfig;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.Slice;
import org.rocksdb.SstFileWriter;
import org.rocksdb.Statistics;
import org.rocksdb.Status;
import org.rocksdb.WriteOptions;


/**
 * In {@link RocksDBStoragePartition}, it assumes the update(insert/delete) will happen sequentially.
 * If the batch push is bytewise-sorted by key, this class is leveraging {@link SstFileWriter} to
 * generate the SST file directly and ingest all the generated SST files into the RocksDB database
 * at the end of the push.
 *
 * If the ingestion is unsorted, this class is using the regular RocksDB interface to support update
 * operations.
 */
@NotThreadSafe
public class RocksDBStoragePartition extends AbstractStoragePartition {
  private static final Logger LOGGER = LogManager.getLogger(RocksDBStoragePartition.class);
  protected static final String ROCKSDB_ERROR_MESSAGE_FOR_RUNNING_OUT_OF_DISK_QUOTA = "No space left on device";
  protected static final ReadOptions READ_OPTIONS_DEFAULT = new ReadOptions();
  static final byte[] REPLICATION_METADATA_COLUMN_FAMILY = "timestamp_metadata".getBytes();

  private static final FlushOptions WAIT_FOR_FLUSH_OPTIONS = new FlushOptions().setWaitForFlush(true);

  /**
   * Here RocksDB disables WAL, but relies on the 'flush', which will be invoked through {@link #sync()}
   * to avoid data loss during recovery.
   */
  protected final WriteOptions writeOptions;
  protected final ReadOptions iteratorReadOptions;
  private final String fullPathForTempSSTFileDir;
  private final String fullPathForPartitionDBSnapshot;

  private final EnvOptions envOptions;

  protected final String replicaId;
  protected final String storeName;
  protected final String storeNameAndVersion;
  protected final int storeVersion;
  protected final int partitionId;
  private final String fullPathForPartitionDB;

  /**
   * Since all the modification functions are synchronized, we don't need any other synchronization for the update path
   * to guard RocksDB closing behavior.
   * The following {@link #readCloseRWLock} is only used to guard {@link #get} since we don't want to synchronize get requests.
   */
  protected final ReentrantReadWriteLock readCloseRWLock = new ReentrantReadWriteLock();

  /**
   * The passed in {@link Options} instance.
   * For now, the RocksDB version being used right now doesn't support shared block cache unless
   * all the RocksDB databases reuse the same {@link Options} instance, which is not great.
   *
   * Once the latest version: https://github.com/facebook/rocksdb/releases/tag/v5.12.2 is available
   * in maven repo, we could setup a separate {@link Options} for each RocksDB database to specify
   * customized config, such as:
   * 1. Various block size;
   * 2. Read-only for batch-only store;
   *
   */
  private final Options options;

  /**
   * Holds the current RocksDB JNI handle. Private to enforce lifecycle safety and prevent use-after-free crashes.
   *
   * <p><b>DO NOT make this field protected or public.</b> Direct access to this handle without proper
   * lifecycle guards causes JVM crashes (SIGSEGV) when the native handle is freed by {@link #close()}
   * or {@link #reopen()} while another thread is using it.
   *
   * <p>For read operations: use {@link #withOpenDatabase(RocksDBOperation)} which acquires
   * {@link #readCloseRWLock} and verifies the DB is still open before executing.
   *
   * <p>For synchronized write operations: use {@link #withSynchronizedDatabase(RocksDBOperation)}
   * which acquires the partition monitor and checks the DB is still open.
   *
   * <p>Direct access is only permitted within this class, and only in tightly controlled lifecycle code
   * paths such as construction/initialization, {@link #close()}, and {@link #reopen()}.
   */
  private final DatabaseHandle databaseHandle;
  private final RocksDBServerConfig rocksDBServerConfig;
  private final RocksDBStorageEngineFactory factory;
  private final RocksDBThrottler rocksDBThrottler;
  /**
   * Whether the input is sorted or not. <br>
   * deferredWrite = sortedInput => ingested via batch push which is sorted in VPJ, can use {@link RocksDBSstFileWriter} to ingest
   *                                the input data to RocksDB <br>
   * !deferredWrite = !sortedInput => can not use RocksDBSstFileWriter for ingestion
   */
  protected final boolean deferredWrite;

  /**
   * Whether the database is read only or not.
   */
  protected final boolean readOnly;
  protected final boolean writeOnly;
  protected final boolean blobTransferInProgress;
  protected final boolean readWriteLeaderForDefaultCF;
  protected final boolean readWriteLeaderForRMDCF;
  protected final ActivationState blobDbEnabled;

  private final Optional<Statistics> aggStatistics;
  private final RocksDBMemoryStats rocksDBMemoryStats;

  private Optional<Supplier<byte[]>> expectedChecksumSupplier;

  /**
   * Column Family is the concept in RocksDB to create isolation between different value for the same key. All KVs are
   * stored in `DEFAULT` column family, if no column family is specified.
   * If we stores replication metadata in the RocksDB, we stored it in a separated column family. We will insert all the
   * column family descriptors into columnFamilyDescriptors and pass it to RocksDB when opening the store, and it will
   * fill the columnFamilyHandles with handles which will be used when we want to put/get/delete
   * from different RocksDB column families.
   */
  protected final List<ColumnFamilyHandle> columnFamilyHandleList = new ArrayList<>();
  protected final List<ColumnFamilyDescriptor> columnFamilyDescriptors = new ArrayList<>();
  private RocksDBSstFileWriter rocksDBSstFileWriter = null;

  protected RocksDBStoragePartition(
      StoragePartitionConfig storagePartitionConfig,
      RocksDBStorageEngineFactory factory,
      String dbDir,
      RocksDBMemoryStats rocksDBMemoryStats,
      RocksDBThrottler rocksDbThrottler,
      RocksDBServerConfig rocksDBServerConfig,
      List<byte[]> columnFamilyNameList) {
    super(storagePartitionConfig.getPartitionId());
    this.factory = factory;
    this.rocksDBServerConfig = rocksDBServerConfig;
    this.storeNameAndVersion = storagePartitionConfig.getStoreName();
    this.storeName = Version.parseStoreFromVersionTopic(storeNameAndVersion);
    this.storeVersion = Version.parseVersionFromVersionTopicPartition(storeNameAndVersion);
    this.partitionId = storagePartitionConfig.getPartitionId();
    this.replicaId = Utils.getReplicaId(storagePartitionConfig.getStoreName(), partitionId);
    this.databaseHandle = new DatabaseHandle(readCloseRWLock, replicaId, partitionId);
    this.fullPathForPartitionDB = RocksDBUtils.composePartitionDbDir(dbDir, storeNameAndVersion, partitionId);
    List<byte[]> columnFamilyNamesToOpen = getColumnFamilyNamesToOpen(columnFamilyNameList);
    this.aggStatistics = factory.getAggStatistics();

    // If writing to offset metadata partition METADATA_PARTITION_ID enable WAL write to sync up offset on server
    // restart,
    Options options = getStoreOptions(storagePartitionConfig, false);

    // If writing to offset metadata partition METADATA_PARTITION_ID enable WAL write to sync up offset on server
    // restart,
    // if WAL is disabled then all ingestion progress made would be lost in case of non-graceful shutdown of server.
    this.writeOptions = new WriteOptions().setDisableWAL(this.partitionId != METADATA_PARTITION_ID);

    this.iteratorReadOptions = new ReadOptions().setReadaheadSize(rocksDBServerConfig.getIteratorReadAheadSizeInBytes())
        /*
         * Setting this to false prevents data blocks accessed during iteration from being pinned in memory,
         * allowing them to be evicted from the block cache and saving memory.
         */
        .setPinData(false)
        /*
         * Setting this to false disables caching of blocks loaded by the iterator in the block cache,
         * reducing memory usage and eliminating the eviction costs in the LRU block cache.
         */
        .setFillCache(false)
        /*
         * Setting this to true, allows for iterator cleanup operations to be performed asynchronously leading to
         * faster iterator closing times.
         */
        .setBackgroundPurgeOnIteratorCleanup(true);

    if (options.tableFormatConfig() instanceof PlainTableConfig) {
      this.deferredWrite = false;
    } else {
      this.deferredWrite = storagePartitionConfig.isDeferredWrite();
    }
    this.readOnly = storagePartitionConfig.isReadOnly();
    this.writeOnly = storagePartitionConfig.isWriteOnlyConfig();
    this.blobTransferInProgress = storagePartitionConfig.isBlobTransferInProgress();
    this.readWriteLeaderForDefaultCF = storagePartitionConfig.isReadWriteLeaderForDefaultCF();
    this.readWriteLeaderForRMDCF = storagePartitionConfig.isReadWriteLeaderForRMDCF();
    this.blobDbEnabled = storagePartitionConfig.getBlobDbEnabled();
    this.options = options;
    /**
     * TODO: check whether we should tune any config with {@link EnvOptions}.
     */
    this.envOptions = new EnvOptions();
    // Direct write is not efficient when there are a lot of ongoing pushes
    this.envOptions.setUseDirectWrites(false);
    this.rocksDBMemoryStats = rocksDBMemoryStats;
    this.expectedChecksumSupplier = Optional.empty();
    this.rocksDBThrottler = rocksDbThrottler;
    this.fullPathForTempSSTFileDir = RocksDBUtils.composeTempSSTFileDir(dbDir, storeNameAndVersion, partitionId);
    this.fullPathForPartitionDBSnapshot = RocksDBUtils.composeSnapshotDir(dbDir, storeNameAndVersion, partitionId);

    // For multiple column family enable atomic flush
    if (columnFamilyNamesToOpen.size() > 1 && rocksDBServerConfig.isAtomicFlushEnabled()) {
      options.setAtomicFlush(true);
    }

    if (deferredWrite) {
      this.rocksDBSstFileWriter = new RocksDBSstFileWriter(
          storeNameAndVersion,
          partitionId,
          dbDir,
          envOptions,
          options,
          fullPathForTempSSTFileDir,
          false,
          rocksDBServerConfig);
    }

    /**
     * There are some possible optimization opportunities for column families. For example, optimizeForSmallDb() option
     * may be applied if we are sure replicationMetadata column family is smaller in size.
     */
    ColumnFamilyOptions columnFamilyOptions;
    for (byte[] name: columnFamilyNamesToOpen) {
      if (Arrays.equals(name, REPLICATION_METADATA_COLUMN_FAMILY)
          && !rocksDBServerConfig.isRocksDBPlainTableFormatEnabled()) {
        columnFamilyOptions = new ColumnFamilyOptions(getStoreOptions(storagePartitionConfig, true));
      } else {
        columnFamilyOptions = new ColumnFamilyOptions(options);
      }
      columnFamilyDescriptors.add(new ColumnFamilyDescriptor(name, columnFamilyOptions));
    }

    if (blobTransferInProgress) {
      LOGGER.info("Blob transfer in progress for replica: {}. Skip initializing and opening RocksDB.", replicaId);
      return;
    }

    /**
     * This new open(ReadOnly)WithColumnFamily API replace original open(ReadOnly) API to reduce code duplication.
     * In the default case, we will only open DEFAULT_COLUMN_FAMILY, which is what old API does internally.
     */
    try {
      if (this.readOnly) {
        databaseHandle.db = rocksDbThrottler
            .openReadOnly(options, fullPathForPartitionDB, columnFamilyDescriptors, columnFamilyHandleList);
      } else {
        databaseHandle.db =
            rocksDbThrottler.open(options, fullPathForPartitionDB, columnFamilyDescriptors, columnFamilyHandleList);
      }
    } catch (RocksDBException | InterruptedException e) {
      throw new VeniceException("Failed to open RocksDB for replica: " + replicaId, e);
    }
    registerDBStats();
    LOGGER.info(
        "Opened RocksDB: {} for replica: {} in {} and {} mode",
        fullPathForPartitionDB,
        replicaId,
        this.readOnly ? "read-only" : "read-write",
        this.deferredWrite ? "deferred write" : "non-deferred write");
  }

  private List<byte[]> getColumnFamilyNamesToOpen(List<byte[]> configuredColumnFamilyNames) {
    if (!new File(fullPathForPartitionDB, "CURRENT").exists()) {
      return configuredColumnFamilyNames;
    }

    List<byte[]> existingColumnFamilyNames;
    try (Options columnFamilyListingOptions = new Options().setEnv(factory.getEnv())) {
      existingColumnFamilyNames = RocksDB.listColumnFamilies(columnFamilyListingOptions, fullPathForPartitionDB);
    } catch (RocksDBException e) {
      throw new VeniceException("Failed to list RocksDB column families for replica: " + replicaId, e);
    }

    boolean hasReplicationMetadataColumnFamily = false;
    for (byte[] columnFamilyName: existingColumnFamilyNames) {
      if (Arrays.equals(columnFamilyName, REPLICATION_METADATA_COLUMN_FAMILY)) {
        hasReplicationMetadataColumnFamily = true;
      } else if (!Arrays.equals(columnFamilyName, RocksDB.DEFAULT_COLUMN_FAMILY)) {
        throw new VeniceException(
            "Unsupported RocksDB column family for replica " + replicaId + ": "
                + new String(columnFamilyName, StandardCharsets.UTF_8));
      }
    }

    if (!hasReplicationMetadataColumnFamily
        || containsColumnFamily(configuredColumnFamilyNames, REPLICATION_METADATA_COLUMN_FAMILY)) {
      return configuredColumnFamilyNames;
    }

    List<byte[]> columnFamilyNamesToOpen = new ArrayList<>(configuredColumnFamilyNames);
    columnFamilyNamesToOpen.add(REPLICATION_METADATA_COLUMN_FAMILY);
    return columnFamilyNamesToOpen;
  }

  private boolean containsColumnFamily(List<byte[]> columnFamilyNames, byte[] expectedColumnFamilyName) {
    for (byte[] columnFamilyName: columnFamilyNames) {
      if (Arrays.equals(columnFamilyName, expectedColumnFamilyName)) {
        return true;
      }
    }
    return false;
  }

  public RocksDBStoragePartition(
      StoragePartitionConfig storagePartitionConfig,
      RocksDBStorageEngineFactory factory,
      String dbDir,
      RocksDBMemoryStats rocksDBMemoryStats,
      RocksDBThrottler rocksDbThrottler,
      RocksDBServerConfig rocksDBServerConfig) {
    // If not specified, RocksDB inserts values into DEFAULT_COLUMN_FAMILY.
    this(
        storagePartitionConfig,
        factory,
        dbDir,
        rocksDBMemoryStats,
        rocksDbThrottler,
        rocksDBServerConfig,
        Collections.singletonList(RocksDB.DEFAULT_COLUMN_FAMILY));
  }

  protected void makeSureRocksDBIsStillOpen() {
    databaseHandle.checkOpen();
  }

  /**
   * A function that operates on a RocksDB handle and returns a result.
   * May throw {@link RocksDBException} which is caught and wrapped by the caller.
   */
  @FunctionalInterface
  protected interface RocksDBOperation<T> {
    T execute(RocksDB db) throws RocksDBException;
  }

  /**
   * A function that operates on a RocksDB handle without returning a result.
   */
  @FunctionalInterface
  protected interface RocksDBVoidOperation {
    void execute(RocksDB db) throws RocksDBException;
  }

  /**
   * Executes a read operation against the RocksDB handle with full lifecycle guards.
   * Acquires {@link #readCloseRWLock}, verifies DB is open, executes, releases lock.
   *
   * <p>This is the primary way to access rocksDB for read/stats operations.
   * Subclasses should use this for all RocksDB reads.
   *
   * @throws VeniceException if the DB is closed or the operation fails
   */
  protected <T> T withOpenDatabase(RocksDBOperation<T> operation) {
    readCloseRWLock.readLock().lock();
    try {
      makeSureRocksDBIsStillOpen();
      return operation.execute(databaseHandle.db);
    } catch (RocksDBException e) {
      throw new VeniceException("Failed to perform RocksDB operation for replica: " + replicaId, e);
    } finally {
      readCloseRWLock.readLock().unlock();
    }
  }

  /** Void variant of {@link #withOpenDatabase(RocksDBOperation)}. */
  protected void withOpenDatabaseVoid(RocksDBVoidOperation operation) {
    withOpenDatabase(db -> {
      operation.execute(db);
      return null;
    });
  }

  /**
   * Executes a write operation against the RocksDB handle with monitor synchronization.
   * Acquires this object's monitor, verifies DB is open, then executes.
   *
   * <p>Callers are typically already {@code synchronized} — the reentrant monitor
   * re-entry costs ~1ns (counter increment), which is negligible vs the JNI call.
   *
   * @throws VeniceException if the DB is closed or the operation fails
   */
  protected synchronized <T> T withSynchronizedDatabase(RocksDBOperation<T> operation) {
    makeSureRocksDBIsStillOpen();
    try {
      return operation.execute(databaseHandle.db);
    } catch (RocksDBException e) {
      checkAndThrowDiskLimitException(e);
      throw new VeniceException("Failed to perform RocksDB operation for replica: " + replicaId, e);
    }
  }

  /** Void variant of {@link #withSynchronizedDatabase(RocksDBOperation)}. */
  protected void withSynchronizedDatabaseVoid(RocksDBVoidOperation operation) {
    withSynchronizedDatabase(db -> {
      operation.execute(db);
      return null;
    });
  }

  protected EnvOptions getEnvOptions() {
    return envOptions;
  }

  protected Options getStoreOptions(StoragePartitionConfig storagePartitionConfig, boolean isRMD) {
    Options options = new Options();

    options.setEnv(factory.getEnv());
    options.setRateLimiter(factory.getRateLimiter());
    options.setSstFileManager(factory.getSstFileManager());
    options.setWriteBufferManager(factory.getWriteBufferManager());

    options.setCreateIfMissing(true);
    options.setCompressionType(rocksDBServerConfig.getRocksDBOptionsCompressionType());
    options.setCompactionStyle(rocksDBServerConfig.getRocksDBOptionsCompactionStyle());
    options.setBytesPerSync(rocksDBServerConfig.getRocksDBBytesPerSync());
    options.setUseDirectReads(rocksDBServerConfig.getRocksDBUseDirectReads());
    options.setMaxOpenFiles(rocksDBServerConfig.getMaxOpenFiles());
    options.setTargetFileSizeBase(rocksDBServerConfig.getTargetFileSizeInBytes());
    options.setMaxFileOpeningThreads(rocksDBServerConfig.getMaxFileOpeningThreads());
    options.setMinWriteBufferNumberToMerge(rocksDBServerConfig.getRocksDBMinWriteBufferNumberToMerge());

    /**
     * Disable the stat dump threads, which will create excessive threads, which will eventually crash
     * storage node.
     */
    options.setStatsDumpPeriodSec(0);
    options.setStatsPersistPeriodSec(0);

    options.setKeepLogFileNum(rocksDBServerConfig.getMaxLogFileNum());
    options.setMaxLogFileSize(rocksDBServerConfig.getMaxLogFileSize());

    aggStatistics.ifPresent(options::setStatistics);

    if (rocksDBServerConfig.isRocksDBPlainTableFormatEnabled()) {
      PlainTableConfig tableConfig = new PlainTableConfig();
      tableConfig.setStoreIndexInFile(rocksDBServerConfig.isRocksDBStoreIndexInFile());
      tableConfig.setHugePageTlbSize(rocksDBServerConfig.getRocksDBHugePageTlbSize());
      tableConfig.setBloomBitsPerKey(rocksDBServerConfig.getRocksDBBloomBitsPerKey());
      options.setTableFormatConfig(tableConfig);
      options.setAllowMmapReads(true);
      options.useCappedPrefixExtractor(rocksDBServerConfig.getCappedPrefixExtractorLength());
    } else {
      // Cache index and bloom filter in block cache
      // and share the same cache across all the RocksDB databases
      BlockBasedTableConfig tableConfig = new BlockBasedTableConfig();
      tableConfig.setBlockSize(rocksDBServerConfig.getRocksDBSSTFileBlockSizeInBytes());
      tableConfig.setBlockCache(factory.getSharedCache(isRMD));
      tableConfig.setCacheIndexAndFilterBlocks(rocksDBServerConfig.isRocksDBSetCacheIndexAndFilterBlocks());
      tableConfig.setFormatVersion(rocksDBServerConfig.getBlockBaseFormatVersion());
      options.setTableFormatConfig(tableConfig);

      /**
       * Only enable blob files for block-based format.
       * Store-level config takes precedence; if not specified, fallback to cluster-level config.
       */
      boolean enableBlobFiles;
      switch (storagePartitionConfig.getBlobDbEnabled()) {
        case ENABLED:
          enableBlobFiles = true;
          break;
        case DISABLED:
          enableBlobFiles = false;
          break;
        default:
          // NOT_SPECIFIED - use cluster-level config
          enableBlobFiles = rocksDBServerConfig.isBlobFilesEnabled();
      }
      if (enableBlobFiles) {
        options.setEnableBlobFiles(true);
        options.setEnableBlobGarbageCollection(true);
        options.setMinBlobSize(rocksDBServerConfig.getMinBlobSizeInBytes());
        options.setBlobFileSize(rocksDBServerConfig.getBlobFileSizeInBytes());
        options.setBlobGarbageCollectionAgeCutoff(rocksDBServerConfig.getBlobGarbageCollectionAgeCutOff());
        options.setBlobGarbageCollectionForceThreshold(rocksDBServerConfig.getBlobGarbageCollectionForceThreshold());
        options.setBlobFileStartingLevel(rocksDBServerConfig.getBlobFileStartingLevel());
      }
    }

    if (storagePartitionConfig.isWriteOnlyConfig()) {
      options
          .setLevel0FileNumCompactionTrigger(rocksDBServerConfig.getLevel0FileNumCompactionTriggerWriteOnlyVersion());
      options.setLevel0SlowdownWritesTrigger(rocksDBServerConfig.getLevel0SlowdownWritesTriggerWriteOnlyVersion());
      options.setLevel0StopWritesTrigger(rocksDBServerConfig.getLevel0StopWritesTriggerWriteOnlyVersion());
    } else {
      options.setLevel0FileNumCompactionTrigger(rocksDBServerConfig.getLevel0FileNumCompactionTrigger());
      options.setLevel0SlowdownWritesTrigger(rocksDBServerConfig.getLevel0SlowdownWritesTrigger());
      options.setLevel0StopWritesTrigger(rocksDBServerConfig.getLevel0StopWritesTrigger());
    }
    if (rocksDBServerConfig.isLevel0CompactionTuningForReadWriteLeaderEnabled()) {
      /**
       * Read-write leader tuning has higher priority than the above strategy.
       */
      if (!isRMD && storagePartitionConfig.isReadWriteLeaderForDefaultCF()
          || isRMD && storagePartitionConfig.isReadWriteLeaderForRMDCF()) {
        options.setLevel0FileNumCompactionTrigger(
            rocksDBServerConfig.getLevel0FileNumCompactionTriggerForReadWriteLeader());
        options.setLevel0SlowdownWritesTrigger(rocksDBServerConfig.getLevel0SlowdownWritesTriggerForReadWriteLeader());
        options.setLevel0StopWritesTrigger(rocksDBServerConfig.getLevel0StopWritesTriggerForReadWriteLeader());
      }
    }

    // Memtable options
    options.setWriteBufferSize(rocksDBServerConfig.getRocksDBMemtableSizeInBytes());
    options.setMaxWriteBufferNumber(rocksDBServerConfig.getRocksDBMaxMemtableCount());
    options.setMaxTotalWalSize(rocksDBServerConfig.getRocksDBMaxTotalWalSizeInBytes());
    options.setMaxBytesForLevelBase(rocksDBServerConfig.getRocksDBMaxBytesForLevelBase());
    options.setMemtableHugePageSize(rocksDBServerConfig.getMemTableHugePageSize());

    options.setCreateMissingColumnFamilies(true); // This config allows to create new column family automatically.
    return options;
  }

  protected List<ColumnFamilyHandle> getColumnFamilyHandleList() {
    return columnFamilyHandleList;
  }

  public long getRmdByteUsage() {
    return 0;
  }

  @Override
  public boolean checkDatabaseIntegrity(Map<String, String> checkpointedInfo) {
    makeSureRocksDBIsStillOpen();
    if (!deferredWrite) {
      LOGGER.debug("checkDatabaseIntegrity is a no-op since 'deferredWrite' is disabled for replica: {}", replicaId);
      return true;
    }
    return rocksDBSstFileWriter.checkDatabaseIntegrity(checkpointedInfo);
  }

  @Override
  public synchronized void beginBatchWrite(
      Map<String, String> checkpointedInfo,
      Optional<Supplier<byte[]>> expectedChecksumSupplier) {
    makeSureRocksDBIsStillOpen();
    if (!deferredWrite) {
      LOGGER.debug("beginBatchWrite is a no-op since 'deferredWrite' is disabled for replica: {}", replicaId);
      return;
    }
    rocksDBSstFileWriter.open(checkpointedInfo, expectedChecksumSupplier);
  }

  @Override
  public synchronized void endBatchWrite() {
    makeSureRocksDBIsStillOpen();
    if (!deferredWrite) {
      LOGGER.debug("endBatchWrite is a no-op since 'deferredWrite' is disabled for replica: {}", replicaId);
      return;
    }
    // Sync all SST files before ingestion to ensure the last SST file is finished.
    sync();
    withSynchronizedDatabaseVoid(db -> rocksDBSstFileWriter.ingestSSTFiles(db, columnFamilyHandleList));
  }

  @Override
  public synchronized void createSnapshot() {
    makeSureRocksDBIsStillOpen();
    withSynchronizedDatabaseVoid(db -> createSnapshot(db, fullPathForPartitionDBSnapshot, replicaId));
  }

  public boolean isRocksDBPartitionBlobTransferInProgress() {
    return blobTransferInProgress;
  }

  @Override
  public synchronized void cleanupSnapshot() {
    cleanupSnapshot(fullPathForPartitionDBSnapshot, replicaId);
  }

  public void checkAndThrowDiskLimitException(RocksDBException e) {
    if (e.getMessage().contains(ROCKSDB_ERROR_MESSAGE_FOR_RUNNING_OUT_OF_DISK_QUOTA)) {
      throw new DiskLimitExhaustedException(storeName, storeVersion, e.getMessage());
    }
  }

  @Override
  public synchronized void put(byte[] key, byte[] value) {
    put(key, ByteBuffer.wrap(value));
  }

  /**
   * Stores a key-value pair. Deferred-write mode appends to SST files; otherwise writes directly
   * to RocksDB via {@link #withSynchronizedDatabaseVoid}.
   *
   * @throws DiskLimitExhaustedException if the write fails due to disk quota exhaustion
   * @throws VeniceException if the database is closed, read-only, or the write fails
   */
  @Override
  public synchronized void put(byte[] key, ByteBuffer valueBuffer) {
    makeSureRocksDBIsStillOpen();
    if (readOnly) {
      throw new VeniceException(
          "Cannot make writes while database is opened in read-only mode for replica: " + replicaId);
    }

    if (!deferredWrite) {
      withSynchronizedDatabaseVoid(
          db -> db.put(
              writeOptions,
              key,
              0,
              key.length,
              valueBuffer.array(),
              valueBuffer.position(),
              valueBuffer.remaining()));
      return;
    }

    try {
      rocksDBSstFileWriter.put(key, valueBuffer);
    } catch (RocksDBException e) {
      checkAndThrowDiskLimitException(e);
      throw new VeniceException("Failed to store the key/value pair in the RocksDB: " + replicaId, e);
    }
  }

  @Override
  public <K, V> void put(K key, V value) {
    throw new UnsupportedOperationException("Method not implemented!!");
  }

  /**
   * @throws VeniceException if the database is closed or the read fails
   */
  @Override
  public byte[] get(byte[] key) {
    return withOpenDatabase(db -> db.get(key));
  }

  /**
   * Checks key existence using RocksDB's native {@code keyExists} JNI API.
   *
   * <p><b>Current limitations (RocksDB 9.11.2, as of April 2026):</b>
   * <ul>
   *   <li>No bloom filter configured for BlockBasedTable in Venice, so {@code KeyMayExist}
   *       always returns "maybe" — no fast rejection of absent keys.</li>
   *   <li>For BlobDB stores, the JNI {@code keyExists} internally calls {@code Get()} which
   *       resolves blob indexes and reads the full blob value, then discards it. No savings
   *       over {@link #get(byte[])} for BlobDB.</li>
   *   <li>For non-BlobDB stores, avoids copying value bytes across JNI (uses PinnableSlice
   *       destroyed C++-side), but the SST data block read still occurs.</li>
   * </ul>
   *
   * <p><b>Upstream RocksDB improvement:</b> PR facebook/rocksdb#14644 adds a {@code DB::KeyExists()}
   * C++ API that uses {@code GetImpl} with a non-null {@code is_blob_index} pointer to skip blob
   * file reads entirely. Once merged and Venice upgrades RocksDB, this method will automatically
   * benefit from blob-skip — making it significantly cheaper for BlobDB stores.
   */
  @Override
  public boolean keyExists(byte[] key) {
    return withOpenDatabase(db -> db.keyExists(key));
  }

  @Override
  public ByteBuffer get(byte[] key, ByteBuffer valueToBePopulated) {
    return withOpenDatabase(db -> {
      int size = db.get(key, valueToBePopulated.array());
      if (size == RocksDB.NOT_FOUND) {
        return null;
      } else if (size > valueToBePopulated.capacity()) {
        LOGGER.warn(
            "Reallocating a new ByteBuffer of size {}, previous size was {} for replica: {}",
            size,
            valueToBePopulated.capacity(),
            replicaId);
        ByteBuffer reallocated = ByteBuffer.allocate(size);
        size = db.get(key, reallocated.array());
        if (size == RocksDB.NOT_FOUND) {
          return null;
        }
        reallocated.position(0);
        reallocated.limit(size);
        return reallocated;
      }
      valueToBePopulated.position(0);
      valueToBePopulated.limit(size);
      return valueToBePopulated;
    });
  }

  @Override
  public <K, V> V get(K key) {
    throw new UnsupportedOperationException("Method not implemented!!");
  }

  @Override
  public byte[] get(ByteBuffer keyBuffer) {
    return withOpenDatabase(db -> db.get(keyBuffer.array(), keyBuffer.position(), keyBuffer.remaining()));
  }

  public List<byte[]> multiGet(List<byte[]> keys) {
    return withOpenDatabase(db -> db.multiGetAsList(keys));
  }

  public List<ByteBuffer> multiGet(List<ByteBuffer> keys, List<ByteBuffer> values) {
    return withOpenDatabase(db -> {
      List<ByteBufferGetStatus> statusList = db.multiGetByteBuffers(keys, values);
      int keyCnt = keys.size();
      int statusCnt = statusList.size();
      int valueCnt = values.size();
      if (keyCnt != statusCnt) {
        throw new VeniceException(
            "RocksDB: " + replicaId + " returns inconsistent number of statuses, key count: " + keys.size()
                + ", but returns: " + statusCnt);
      }
      if (keyCnt != valueCnt) {
        throw new VeniceException(
            "RocksDB: " + replicaId + " returns inconsistent number of results, key count: " + keys.size()
                + ", but returns: " + valueCnt);
      }

      List<ByteBuffer> resultList = new ArrayList<>(keys.size());
      Iterator<ByteBufferGetStatus> statusIter = statusList.iterator();
      Iterator<ByteBuffer> keyIter = keys.iterator();
      ListIterator<ByteBuffer> valueIter = values.listIterator();
      while (keyIter.hasNext()) {
        ByteBuffer key = keyIter.next();
        ByteBufferGetStatus bbStatus = statusIter.next();
        Status.Code statusCode = bbStatus.status.getCode();
        ByteBuffer value = valueIter.next();
        if (statusCode.equals(Status.Code.Ok)) {
          // Need to check whether the result is complete or not by comparing length
          if (value.remaining() == bbStatus.requiredSize) {
            // good
            resultList.add(value);
          } else {
            // Need to look it up again since the passed buffer is too small
            byte[] newValue;
            if (key.isDirect()) {
              byte[] keyBytes = new byte[key.remaining()];
              key.mark();
              key.get(keyBytes, 0, key.remaining());
              key.reset();
              newValue = get(keyBytes);
            } else {
              newValue = get(key);
            }
            ByteBuffer newValueBuffer = ByteBuffer.allocateDirect(newValue.length);
            newValueBuffer.put(newValue);
            newValueBuffer.flip();
            resultList.add(newValueBuffer);
            valueIter.set(newValueBuffer);
          }
        } else if (statusCode.equals(Status.Code.NotFound)) {
          resultList.add(null);
        } else {
          throw new VeniceException("Received unexpected code: " + statusCode + " from RocksDB: " + replicaId);
        }
      }

      return resultList;
    });
  }

  @Override
  public void getByKeyPrefix(byte[] keyPrefix, BytesStreamingCallback callback) {
    if (keyPrefix != null && rocksDBServerConfig.isRocksDBPlainTableFormatEnabled()) {
      throw new VeniceException("Get by key prefix is not supported with RocksDB PlainTable Format.");
    }

    try {
      withOpenDatabaseVoid(db -> {
        try (ReadOptions readOptions = getReadOptionsForPrefixIteration(keyPrefix);
            RocksIterator iterator = db.newIterator(readOptions)) {
          if (keyPrefix == null) {
            iterator.seekToFirst();
          } else {
            iterator.seek(keyPrefix);
          }
          while (iterator.isValid()) {
            callback.onRecordReceived(iterator.key(), iterator.value());
            iterator.next();
          }
          // An iterator also becomes invalid on a read error, which only its status reports
          iterator.status();
        }
      });
    } finally {
      callback.onCompletion();
    }
  }

  public synchronized boolean validateBatchIngestion() {
    if (!deferredWrite) {
      return true;
    }
    return rocksDBSstFileWriter.validateBatchIngestion();
  }

  private ReadOptions getReadOptionsForPrefixIteration(byte[] keyPrefix) {
    if (keyPrefix == null) {
      return new ReadOptions();
    } else {
      return new ReadOptions().setIterateUpperBound(getPrefixIterationUpperBound(keyPrefix));
    }
  }

  private Slice getPrefixIterationUpperBound(byte[] prefix) {
    byte[] upperBound = getIncrementedByteArray(Arrays.copyOf(prefix, prefix.length), prefix.length - 1);
    return upperBound == null ? null : new Slice(upperBound);
  }

  private byte[] getIncrementedByteArray(byte[] array, int indexToIncrement) {
    byte maxUnsignedByte = (byte) 255;
    if (array[indexToIncrement] != maxUnsignedByte) {
      array[indexToIncrement]++;
      return array;
    } else if (indexToIncrement > 0) {
      array[indexToIncrement] = 0;
      return getIncrementedByteArray(array, --indexToIncrement);
    } else {
      return null;
    }
  }

  /**
   * Deletes a key from RocksDB. Not supported in deferred-write mode.
   *
   * @throws DiskLimitExhaustedException if the delete fails due to disk quota exhaustion
   * @throws VeniceException if the database is closed, read-only, in deferred-write mode, or the delete fails
   */
  @Override
  public synchronized void delete(byte[] key) {
    makeSureRocksDBIsStillOpen();
    if (readOnly) {
      throw new VeniceException(
          "Cannot make deletion while database is opened in read-only mode for replica: " + replicaId);
    }
    if (deferredWrite) {
      throw new VeniceException("Deletion is unexpected in 'deferredWrite' mode");
    }
    withSynchronizedDatabaseVoid(db -> db.delete(key));
  }

  /**
   * Flushes the memtable to disk. In deferred-write mode, syncs the SST file writer instead.
   *
   * @throws DiskLimitExhaustedException if the flush fails due to disk quota exhaustion
   * @throws VeniceException if the database is closed or the flush fails
   */
  @Override
  public synchronized Map<String, String> sync() {
    makeSureRocksDBIsStillOpen();
    if (!deferredWrite) {
      LOGGER.debug("Flush memtable to disk for RocksDB: {}", replicaId);
      if (this.readOnly) {
        LOGGER.debug("Unexpected sync in RocksDB read-only mode for replica: {}", replicaId);
      } else {
        withSynchronizedDatabaseVoid(db -> db.flush(WAIT_FOR_FLUSH_OPTIONS, columnFamilyHandleList));
      }
      return Collections.emptyMap();
    }
    return rocksDBSstFileWriter.sync();
  }

  public long getKeyCountEstimate() {
    return getRocksDBStatValue("rocksdb.estimate-num-keys");
  }

  public void deleteFilesInDirectory(String fullPath) {
    if (fullPath == null || fullPath.isEmpty()) {
      return;
    }

    File dir = new File(fullPath);
    if (dir.exists()) {
      String[] files = dir.list();
      if (files == null) {
        return;
      }
      Arrays.stream(files).forEach(file -> {
        if (!(new File(fullPath, file).delete())) {
          LOGGER.warn("Failed to remove file: {} in dir: {} for replica: {}", file, fullPath, replicaId);
        }
      });
    }
  }

  private void deleteDirectory(String fullPath) {
    // Remove the files inside the directory
    deleteFilesInDirectory(fullPath);
    // Remove the directory
    File dir = new File(fullPath);
    if (dir.exists()) {
      if (!dir.delete()) {
        LOGGER.warn("Failed to remove dir: {} for replica: {}", fullPath, replicaId);
      }
    }
  }

  @Override
  public synchronized void drop() {
    close();
    /**
     * To avoid resource leaking, we will clean up all the database files anyway.
     */
    // Remove extra SST files first
    deleteFilesInDirectory(fullPathForTempSSTFileDir);
    // remove snapshots files
    deleteFilesInDirectory(fullPathForPartitionDBSnapshot);
    try {
      Options storeOptions = getStoreOptions(new StoragePartitionConfig(storeNameAndVersion, partitionId), false);
      RocksDB.destroyDB(fullPathForPartitionDB, storeOptions);
      storeOptions.close();
    } catch (RocksDBException e) {
      LOGGER.error("Failed to destroy DB for replica: {}", replicaId);
    }
    // Remove partition directory
    deleteDirectory(fullPathForPartitionDB);
    LOGGER.info("RocksDB for replica:{} was dropped.", replicaId);
  }

  @Override
  public synchronized void close() {
    if (databaseHandle.closed) {
      return;
    }
    long startTimeInMs = System.currentTimeMillis();
    /**
     * The following operations are used to free up memory.
     */
    deRegisterDBStats();
    readCloseRWLock.writeLock().lock();
    try {
      databaseHandle.close();
    } finally {
      readCloseRWLock.writeLock().unlock();
    }
    if (envOptions != null) {
      envOptions.close();
    }
    if (deferredWrite) {
      rocksDBSstFileWriter.close();
    }
    options.close();
    if (writeOptions != null) {
      writeOptions.close();
    }
    LOGGER.info(
        "RocksDB close for replica: {} took {} ms.",
        replicaId,
        LatencyUtils.getElapsedTimeFromMsToMs(startTimeInMs));
  }

  /**
   * Reopen the underlying RocksDB database, and this operation will unload the data cached in memory.
   */
  @Override
  public synchronized void reopen() {
    readCloseRWLock.writeLock().lock();
    try {
      long startTimeInMs = System.currentTimeMillis();
      databaseHandle.db.close();
      LOGGER.info(
          "RocksDB close for replica: {} took {} ms.",
          replicaId,
          LatencyUtils.getElapsedTimeFromMsToMs(startTimeInMs));
      if (this.readOnly) {
        databaseHandle.db = rocksDBThrottler
            .openReadOnly(options, fullPathForPartitionDB, columnFamilyDescriptors, columnFamilyHandleList);
      } else {
        databaseHandle.db =
            rocksDBThrottler.open(options, fullPathForPartitionDB, columnFamilyDescriptors, columnFamilyHandleList);
      }
      LOGGER.info("Reopened RocksDB for replica: {}", replicaId);
    } catch (Exception e) {
      throw new VeniceException("Failed to reopen RocksDB for replica: " + replicaId, e);
    } finally {
      readCloseRWLock.writeLock().unlock();
    }
  }

  private void registerDBStats() {
    if (rocksDBMemoryStats != null && databaseHandle.db != null) {
      // A subclass may still be initializing; publish only the guarded DB state.
      rocksDBMemoryStats.registerPartitionMetrics(
          RocksDBUtils.getPartitionDbName(storeNameAndVersion, partitionId),
          databaseHandle::readStat);
    }
  }

  private static final class DatabaseHandle {
    private final ReentrantReadWriteLock lock;
    private final String replicaId;
    private final int partitionId;
    private RocksDB db;
    private boolean closed;

    private DatabaseHandle(ReentrantReadWriteLock lock, String replicaId, int partitionId) {
      this.lock = lock;
      this.replicaId = replicaId;
      this.partitionId = partitionId;
    }

    private void checkOpen() {
      if (db == null || closed) {
        throw new VeniceException(
            "RocksDB has been closed for replica: " + replicaId + ", partition id: " + partitionId
                + ", any further operation is disallowed");
      }
      // A failed reopen can leave the old RocksDB object without its native handle.
      if (!db.isOwningHandle()) {
        throw new VeniceException("No live RocksDB handle for replica: " + replicaId);
      }
    }

    private void close() {
      try {
        if (db != null) {
          db.close();
        }
      } finally {
        closed = true;
      }
    }

    private long readStat(String statName) {
      lock.readLock().lock();
      try {
        checkOpen();
        return db.getLongProperty(statName);
      } catch (RocksDBException e) {
        throw new VeniceException("Failed to perform RocksDB operation for replica: " + replicaId, e);
      } finally {
        lock.readLock().unlock();
      }
    }
  }

  private void deRegisterDBStats() {
    if (rocksDBMemoryStats != null) {
      rocksDBMemoryStats.deregisterPartition(RocksDBUtils.getPartitionDbName(storeNameAndVersion, partitionId));
    }
  }

  public long getRocksDBStatValue(String statName) {
    return withOpenDatabase(db -> db.getLongProperty(statName));
  }

  public Map<MemoryUsageType, Long> getApproximateMemoryUsageByType(final Set<Cache> caches) {
    return withOpenDatabase(db -> MemoryUtil.getApproximateMemoryUsageByType(Arrays.asList(db), caches));
  }

  /**
   * Check {@link AbstractStoragePartition#verifyConfig(StoragePartitionConfig)}.
   *
   * @param partitionConfig
   * @return
   */
  @Override
  public boolean verifyConfig(StoragePartitionConfig partitionConfig) {
    if (readOnly != partitionConfig.isReadOnly()) {
      return false;
    }
    if (writeOnly != partitionConfig.isWriteOnlyConfig()) {
      return false;
    }
    if (rocksDBServerConfig.isLevel0CompactionTuningForReadWriteLeaderEnabled()) {
      if (readWriteLeaderForDefaultCF != partitionConfig.isReadWriteLeaderForDefaultCF()) {
        return false;
      }
      if (readWriteLeaderForRMDCF != partitionConfig.isReadWriteLeaderForRMDCF()) {
        return false;
      }
    }

    if (blobTransferInProgress != partitionConfig.isBlobTransferInProgress()) {
      return false;
    }

    if (blobDbEnabled != partitionConfig.getBlobDbEnabled()) {
      return false;
    }

    if (options.tableFormatConfig() instanceof BlockBasedTableConfig
        && deferredWrite != partitionConfig.isDeferredWrite()) {
      return false;
    }

    return true;
  }

  @Override
  public long getPartitionSizeInBytes() {
    // Each getRocksDBStatValue() call acquires its own read lock independently.
    // Not atomic across both calls, but acceptable for approximate size stats.
    return getRocksDBStatValue("rocksdb.live-sst-files-size") + getRocksDBStatValue("rocksdb.live-blob-file-size");
  }

  protected Options getOptions() {
    return options;
  }

  @VisibleForTesting
  void compactRange() {
    withOpenDatabaseVoid(RocksDB::compactRange);
  }

  // Visible for testing
  public String getFullPathForTempSSTFileDir() {
    return fullPathForTempSSTFileDir;
  }

  // Visible for testing
  public RocksDBSstFileWriter getRocksDBSstFileWriter() {
    return rocksDBSstFileWriter;
  }

  /**
   * Returns an iterator over the partition's data. The lifecycle guard only covers iterator
   * <b>creation</b> — the returned iterator is NOT protected against a concurrent
   * {@link #close()} or {@link #reopen()}. Callers must ensure the partition remains open
   * for the iterator's lifetime (e.g., use try-with-resources in a context where close
   * cannot race). If this method is ever used on a hot path or a long-lived context,
   * consider wrapping the iterator to validate the DB is still open on each operation.
   */
  @Override
  public AbstractStorageIterator getIterator() {
    return withOpenDatabase(db -> new RocksDBStorageIterator(db.newIterator(iteratorReadOptions)));
  }

  /**
   * Creates a RocksDB checkpoint snapshot, removing any existing snapshot directory first.
   */
  public static void createSnapshot(RocksDB rocksDB, String fullPathForPartitionDBSnapshot, String replicaId) {
    File partitionSnapshotDir = new File(fullPathForPartitionDBSnapshot);
    if (partitionSnapshotDir.exists()) {
      LOGGER.info("Deleting existing snapshot at {} for replica: {}", fullPathForPartitionDBSnapshot, replicaId);
      try {
        FileUtils.deleteDirectory(partitionSnapshotDir);
      } catch (IOException e) {
        throw new VeniceException(
            "Failed to delete the existing snapshot directory: " + fullPathForPartitionDBSnapshot,
            e);
      }
    }

    try {
      LOGGER.info("Creating snapshot in directory: {} for replica: {}", fullPathForPartitionDBSnapshot, replicaId);
      Checkpoint checkpoint = Checkpoint.create(rocksDB);
      checkpoint.createCheckpoint(fullPathForPartitionDBSnapshot);
      LOGGER.info(
          "Finished creating snapshot in directory: {} for replica: {}",
          fullPathForPartitionDBSnapshot,
          replicaId);
    } catch (RocksDBException e) {
      throw new VeniceException(
          "Received exception during RocksDB's snapshot creation in directory " + fullPathForPartitionDBSnapshot,
          e);
    }
  }

  public static void cleanupSnapshot(String fullPathForPartitionDBSnapshot, String replicaId) {
    File partitionSnapshotDir = new File(fullPathForPartitionDBSnapshot);
    if (partitionSnapshotDir.exists()) {
      LOGGER.info(
          "Snapshot directory already exists, deleting old snapshots at {} for replica: {}",
          fullPathForPartitionDBSnapshot,
          replicaId);
      try {
        FileUtils.deleteDirectory(partitionSnapshotDir);
      } catch (IOException e) {
        throw new VeniceException(
            "Failed to delete the existing snapshot directory: " + fullPathForPartitionDBSnapshot,
            e);
      }
    } else {
      LOGGER.info(
          "Snapshot directory does not exist, no need to delete old snapshots at {} for replica: {}",
          fullPathForPartitionDBSnapshot,
          replicaId);
    }
  }
}
