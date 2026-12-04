package com.linkedin.davinci.blobtransfer;

import com.google.common.annotations.VisibleForTesting;
import com.linkedin.alpini.base.concurrency.Executors;
import com.linkedin.davinci.config.VeniceServerConfig;
import com.linkedin.davinci.storage.StorageEngineRepository;
import com.linkedin.davinci.storage.StorageMetadataService;
import com.linkedin.davinci.store.AbstractStoragePartition;
import com.linkedin.davinci.store.StorageEngine;
import com.linkedin.davinci.store.rocksdb.RocksDBStoragePartition;
import com.linkedin.venice.exceptions.PersistenceFailureException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.kafka.protocol.state.StoreVersionState;
import com.linkedin.venice.offsets.OffsetRecord;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.serialization.avro.InternalAvroSpecificSerializer;
import com.linkedin.venice.utils.DaemonThreadFactory;
import com.linkedin.venice.utils.LogContext;
import com.linkedin.venice.utils.SparseConcurrentList;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.concurrent.VeniceConcurrentHashMap;
import com.linkedin.venice.utils.locks.AutoCloseableLock;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * This class will manage the snapshot creation, for batch store and hybrid store.
 */

public class BlobSnapshotManager {
  private static final Logger LOGGER = LogManager.getLogger(BlobSnapshotManager.class);
  private static final InternalAvroSpecificSerializer<StoreVersionState> storeVersionStateSerializer =
      AvroProtocolDefinition.STORE_VERSION_STATE.getSerializer();
  private final static int DEFAULT_SNAPSHOT_RETENTION_TIME_IN_MIN = 30;
  public final static int DEFAULT_SNAPSHOT_CLEANUP_INTERVAL_IN_MINS = 120;

  // A map to keep track of the number of hosts using a snapshot for a particular topic and partition, use to restrict
  // concurrent user count
  // Example: <topicName, <partitionId, concurrentUsersAmount>>
  private VeniceConcurrentHashMap<String, VeniceConcurrentHashMap<Integer, AtomicInteger>> concurrentSnapshotUsers;
  // A map to keep track of the snapshot timestamps for a particular topic and partition, use to track snapshot
  // staleness
  // Example: <topicName, <partitionId, timestamp>>
  private VeniceConcurrentHashMap<String, VeniceConcurrentHashMap<Integer, Long>> snapshotTimestamps;
  // Tracks the metadata and the partition instance for each snapshot.
  private VeniceConcurrentHashMap<String, VeniceConcurrentHashMap<Integer, Snapshot>> snapshotMetadataRecords;

  // Locks for coordinating access to each snapshot
  // Example: <topicName, <partitionId, lock>>
  private VeniceConcurrentHashMap<String, SparseConcurrentList<ReentrantLock>> snapshotAccessLocks;

  private final StorageEngineRepository storageEngineRepository;
  private final StorageMetadataService storageMetadataService;
  private final long snapshotRetentionTimeInMillis;
  private final int snapshotCleanupIntervalInMins;
  private final BlobTransferUtils.BlobTransferTableFormat blobTransferTableFormat;
  private final ScheduledExecutorService snapshotCleanupScheduler;

  /**
   * Constructor for the BlobSnapshotManager
   */
  public BlobSnapshotManager(
      StorageEngineRepository storageEngineRepository,
      StorageMetadataService storageMetadataService,
      int snapshotRetentionTimeInMin,
      BlobTransferUtils.BlobTransferTableFormat transferTableFormat,
      int snapshotCleanupIntervalInMins,
      LogContext logContext) {
    this(
        storageEngineRepository,
        storageMetadataService,
        snapshotRetentionTimeInMin,
        transferTableFormat,
        snapshotCleanupIntervalInMins,
        logContext,
        VeniceServerConfig.DEFAULT_WRITE_PATH_THREAD_PRIORITY);
  }

  public BlobSnapshotManager(
      StorageEngineRepository storageEngineRepository,
      StorageMetadataService storageMetadataService,
      int snapshotRetentionTimeInMin,
      BlobTransferUtils.BlobTransferTableFormat transferTableFormat,
      int snapshotCleanupIntervalInMins,
      LogContext logContext,
      int writePathThreadPriority) {
    this.storageEngineRepository = storageEngineRepository;
    this.storageMetadataService = storageMetadataService;
    this.snapshotRetentionTimeInMillis = TimeUnit.MINUTES.toMillis(snapshotRetentionTimeInMin);
    this.blobTransferTableFormat = transferTableFormat;
    this.snapshotCleanupIntervalInMins = snapshotCleanupIntervalInMins;

    this.concurrentSnapshotUsers = new VeniceConcurrentHashMap<>();
    this.snapshotTimestamps = new VeniceConcurrentHashMap<>();
    this.snapshotMetadataRecords = new VeniceConcurrentHashMap<>();

    this.snapshotAccessLocks = new VeniceConcurrentHashMap<>();

    this.snapshotCleanupScheduler = Executors.newSingleThreadScheduledExecutor(
        new DaemonThreadFactory("Venice-BlobTransfer-Snapshot-Cleanup-Scheduler", writePathThreadPriority, logContext));

    scheduleCleanupOutOfRetentionSnapshotTask();
  }

  /**
   * The constructor for the BlobSnapshotManager,
   * with default max concurrent users and snapshot retention time
   */
  @VisibleForTesting
  public BlobSnapshotManager(
      StorageEngineRepository storageEngineRepository,
      StorageMetadataService storageMetadataService) {
    this(
        storageEngineRepository,
        storageMetadataService,
        DEFAULT_SNAPSHOT_RETENTION_TIME_IN_MIN,
        BlobTransferUtils.BlobTransferTableFormat.BLOCK_BASED_TABLE,
        DEFAULT_SNAPSHOT_CLEANUP_INTERVAL_IN_MINS,
        LogContext.forTests("BlobSnapshotManager"),
        VeniceServerConfig.DEFAULT_WRITE_PATH_THREAD_PRIORITY);
  }

  /**
   * Select a completed snapshot of the current partition and return its matching metadata.
   * A missing, stale or replaced snapshot can only be recreated when it has no active users.
   *
   * @param payload the blob transfer payload
   * @param successCountedAsActiveCurrentUser Indicates whether this request has been successfully counted as an active user.
   * Only a successful selection is counted; the server handler releases that count when the request ends.
   *
   * @return the need transfer metadata to client
   */
  public BlobTransferPartitionMetadata getTransferMetadata(
      BlobTransferPayload payload,
      AtomicBoolean successCountedAsActiveCurrentUser) throws VeniceException {
    String topicName = payload.getTopicName();
    int partitionId = payload.getPartition();
    AbstractStoragePartition partition = getStoragePartition(topicName, partitionId);

    ReentrantLock lock = getSnapshotLock(topicName, partitionId);
    try (AutoCloseableLock ignored = AutoCloseableLock.of(lock)) {
      initializeTrackingValues(topicName, partitionId);

      long offsetResetGeneration = partition.getOffsetResetGeneration();
      Snapshot snapshot = snapshotMetadataRecords.get(topicName).get(partitionId);
      if (isSnapshotStale(topicName, partitionId) || snapshot == null || !snapshot.matches(partition)) {
        if (getConcurrentSnapshotUsers(topicName, partitionId) > 0) {
          String errorMessage = String.format(
              "Snapshot for topic %s partition %d is still in use by others, can not recreate snapshot for new transfer request.",
              topicName,
              partitionId);
          LOGGER.warn(errorMessage);
          throw new VeniceException(errorMessage);
        }
        snapshot = recreateSnapshotAndMetadata(payload, partition, offsetResetGeneration);
      } else {
        ensureCurrentPartition(topicName, partitionId, partition, snapshot.offsetResetGeneration);
        LOGGER.info("Reusing snapshot for topic {} partition {}.", topicName, partitionId);
      }
      increaseConcurrentUserCount(topicName, partitionId);
      successCountedAsActiveCurrentUser.set(true);
      return snapshot.metadata;
    }
  }

  private AbstractStoragePartition getStoragePartition(String topicName, int partitionId) {
    StorageEngine<?> storageEngine = storageEngineRepository.getLocalStorageEngine(topicName);
    if (storageEngine == null || !storageEngine.containsPartition(partitionId)) {
      throw new VeniceException("No storage engine found for replica " + Utils.getReplicaId(topicName, partitionId));
    }
    AbstractStoragePartition partition = storageEngine.getPartitionOrThrow(partitionId);
    if (partition instanceof RocksDBStoragePartition
        && ((RocksDBStoragePartition) partition).isRocksDBPartitionBlobTransferInProgress()) {
      throw new VeniceException(
          "RocksDB instance is null, rocksDBPartitionBlobTransferInProgress flag is true for replica "
              + Utils.getReplicaId(topicName, partitionId));
    }
    return partition;
  }

  private void ensureCurrentPartition(
      String topicName,
      int partitionId,
      AbstractStoragePartition partition,
      long offsetResetGeneration) {
    AbstractStoragePartition currentPartition = getStoragePartition(topicName, partitionId);
    if (currentPartition != partition) {
      throw new VeniceException("Storage partition changed for replica " + Utils.getReplicaId(topicName, partitionId));
    }
    if (currentPartition.getOffsetResetGeneration() != offsetResetGeneration) {
      throw new VeniceException("Storage offset reset for replica " + Utils.getReplicaId(topicName, partitionId));
    }
  }

  public void validateSnapshotSelection(BlobTransferPayload payload, BlobTransferPartitionMetadata metadata) {
    String topicName = payload.getTopicName();
    int partitionId = payload.getPartition();
    Map<Integer, Snapshot> snapshots = snapshotMetadataRecords.get(topicName);
    Snapshot snapshot = snapshots == null ? null : snapshots.get(partitionId);
    if (snapshot == null || snapshot.metadata != metadata) {
      throw new VeniceException("Snapshot selection changed for replica " + Utils.getReplicaId(topicName, partitionId));
    }
    ensureCurrentPartition(topicName, partitionId, snapshot.partition.get(), snapshot.offsetResetGeneration);
  }

  private Snapshot recreateSnapshotAndMetadata(
      BlobTransferPayload blobTransferRequest,
      AbstractStoragePartition partition,
      long offsetResetGeneration) {
    String topicName = blobTransferRequest.getTopicName();
    int partitionId = blobTransferRequest.getPartition();
    BlobTransferPartitionMetadata metadata = prepareMetadata(blobTransferRequest);
    // Drop replaces the partition object; an offset reset may restart ingestion on the same object.
    ensureCurrentPartition(topicName, partitionId, partition, offsetResetGeneration);
    try {
      partition.createSnapshot();
    } catch (RuntimeException e) {
      String errorMessage =
          "Failed to create snapshot for topic-partition: " + Utils.getReplicaId(topicName, partitionId);
      LOGGER.error(errorMessage, e);
      throw new VeniceException(errorMessage, e);
    }
    try {
      ensureCurrentPartition(topicName, partitionId, partition, offsetResetGeneration);
    } catch (VeniceException e) {
      // The replica snapshot lock still excludes other checkpoint creators, and drop only removes files.
      try {
        partition.cleanupSnapshot();
      } catch (RuntimeException cleanupFailure) {
        e.addSuppressed(cleanupFailure);
        LOGGER
            .warn("Failed to clean up rejected snapshot for replica {}", Utils.getReplicaId(topicName, partitionId), e);
      }
      throw e;
    }
    Snapshot snapshot = new Snapshot(partition, offsetResetGeneration, metadata);
    snapshotTimestamps.get(topicName).put(partitionId, System.currentTimeMillis());
    snapshotMetadataRecords.get(topicName).put(partitionId, snapshot);
    LOGGER.info("Successfully recreated snapshot for topic-partition: {}.", Utils.getReplicaId(topicName, partitionId));
    return snapshot;
  }

  /**
   * Check if the snapshot is stale
   * @param topicName the topic name
   * @param partitionId the partition id
   * @return true if the snapshot is stale, false otherwise
   */
  private boolean isSnapshotStale(String topicName, int partitionId) {
    if (!snapshotTimestamps.containsKey(topicName) || !snapshotTimestamps.get(topicName).containsKey(partitionId)) {
      return true;
    }
    return System.currentTimeMillis()
        - snapshotTimestamps.get(topicName).get(partitionId) > snapshotRetentionTimeInMillis;
  }

  /**
   * Increase the count of hosts using the snapshot
   */
  void increaseConcurrentUserCount(String topicName, int partitionId) {
    concurrentSnapshotUsers.computeIfAbsent(topicName, k -> new VeniceConcurrentHashMap<>())
        .computeIfAbsent(partitionId, k -> new AtomicInteger(0))
        .incrementAndGet();
  }

  /**
   * Decrease the count of hosts using the snapshot
   */
  public void decreaseConcurrentUserCount(BlobTransferPayload blobTransferRequest) {
    String topicName = blobTransferRequest.getTopicName();
    int partitionId = blobTransferRequest.getPartition();
    Map<Integer, AtomicInteger> concurrentPartitionUsers = concurrentSnapshotUsers.get(topicName);
    if (concurrentPartitionUsers == null) {
      throw new VeniceException("No topic found: " + topicName);
    }

    AtomicInteger concurrentUsers = concurrentPartitionUsers.get(partitionId);
    if (concurrentUsers == null) {
      throw new VeniceException("Topic-partition " + Utils.getReplicaId(topicName, partitionId) + " not found");
    }
    long result = concurrentUsers.decrementAndGet();
    if (result < 0) {
      LOGGER.warn(
          "Concurrent user count for topic-partition: {} is negative: {}. This should not happen, but resetting to 0.",
          Utils.getReplicaId(topicName, partitionId),
          result);
      concurrentUsers.set(0);
    }

    LOGGER.info(
        "Concurrent user count for topic-partition: {} decreased to {}",
        Utils.getReplicaId(topicName, partitionId),
        Math.max(result, 0));
  }

  protected int getConcurrentSnapshotUsers(String topicName, int partitionId) {
    if (topicName == null) {
      throw new IllegalArgumentException("RocksDB instance and topicName cannot be null");
    }
    Map<Integer, AtomicInteger> partitionUsageMap = concurrentSnapshotUsers.get(topicName);
    if (partitionUsageMap == null) {
      return 0;
    }
    AtomicInteger usage = partitionUsageMap.get(partitionId);
    if (usage == null) {
      return 0;
    }
    return usage.get();
  }

  /**
   * Create a snapshot for a particular partition
   */
  public void createSnapshot(String kafkaVersionTopic, int partitionId) {
    StorageEngine storageEngine =
        Objects.requireNonNull(storageEngineRepository.getLocalStorageEngine(kafkaVersionTopic));
    AbstractStoragePartition partition = storageEngine.getPartitionOrThrow(partitionId);
    partition.createSnapshot();
  }

  /**
   * Cleanup the snapshot for a particular partition
   * @param kafkaVersionTopic the topic name
   * @param partitionId the partition id
   */
  public void cleanupSnapshot(String kafkaVersionTopic, int partitionId) {
    StorageEngine storageEngine = storageEngineRepository.getLocalStorageEngine(kafkaVersionTopic);
    if (storageEngine == null) {
      LOGGER
          .warn("Storage engine is null for topic {} partition {}, skipping cleanup. ", kafkaVersionTopic, partitionId);
      return;
    }
    AbstractStoragePartition partition = storageEngine.getPartitionOrThrow(partitionId);
    partition.cleanupSnapshot();
  }

  /**
   * Get the snapshot metadata for a particular topic and partition
   * @param topicName the topic name
   * @param partitionId the partition id
   * @return the snapshot metadata
   */
  public BlobTransferPartitionMetadata getTransferredSnapshotMetadata(String topicName, int partitionId) {
    Snapshot snapshot = snapshotMetadataRecords.get(topicName).get(partitionId);
    return snapshot == null ? null : snapshot.metadata;
  }

  /**
   * Prepare the metadata for a blob transfer request
   * @param blobTransferRequest the blob transfer request
   * @return the metadata for the blob transfer request
   */
  public BlobTransferPartitionMetadata prepareMetadata(BlobTransferPayload blobTransferRequest) {
    if (storageMetadataService == null || storeVersionStateSerializer == null) {
      throw new VeniceException("StorageMetadataService or storeVersionStateSerializer is not initialized");
    }

    String topicName = blobTransferRequest.getTopicName();
    int partitionId = blobTransferRequest.getPartition();
    StoreVersionState storeVersionState = storageMetadataService.getStoreVersionState(topicName);
    OffsetRecord offsetRecord = storageMetadataService.getLastOffset(topicName, partitionId, null);
    if (storeVersionState == null || offsetRecord == null) {
      throw new VeniceException("Cannot get store version state or offset record from storage metadata service.");
    }
    if (!offsetRecord.isEndOfPushReceived()) {
      throw new VeniceException(
          "Cannot serve a snapshot before end of push for replica " + Utils.getReplicaId(topicName, partitionId));
    }

    LOGGER.info(
        "Preparing offset record for topic {} partition {} with pushTrackingIncrementalPushStatus {}",
        topicName,
        partitionId,
        offsetRecord.getTrackingIncrementalPushStatus());

    return new BlobTransferPartitionMetadata(
        topicName,
        partitionId,
        ByteBuffer.wrap(offsetRecord.toBytes()),
        ByteBuffer.wrap(storeVersionStateSerializer.serialize(topicName, storeVersionState)));
  }

  /**
   * Get the current snapshot format, which is a config value.
   * @return the transfer table format, BLOCK_BASED_TABLE or PLAIN_TABLE.
   */
  public BlobTransferUtils.BlobTransferTableFormat getBlobTransferTableFormat() {
    return this.blobTransferTableFormat;
  }

  /**
   * Get the lock for a particular topic and partition
   */
  private ReentrantLock getSnapshotLock(String topicName, int partitionId) {
    return snapshotAccessLocks.computeIfAbsent(topicName, k -> new SparseConcurrentList<>())
        .computeIfAbsent(partitionId, p -> new ReentrantLock());
  }

  /**
   * Initialize tracking values for a topic-partition
   */
  private void initializeTrackingValues(String topicName, int partitionId) {
    snapshotTimestamps.computeIfAbsent(topicName, k -> new VeniceConcurrentHashMap<>());
    snapshotMetadataRecords.computeIfAbsent(topicName, k -> new VeniceConcurrentHashMap<>());
    concurrentSnapshotUsers.computeIfAbsent(topicName, k -> new VeniceConcurrentHashMap<>())
        .computeIfAbsent(partitionId, k -> new AtomicInteger(0));
  }

  /**
   * Remove tracking values for a topic-partition when the snapshot is cleaned up
   */
  public void removeTrackingValues(String topicName, int partitionId) {
    removePartitionEntry(snapshotTimestamps, topicName, partitionId);
    removePartitionEntry(snapshotMetadataRecords, topicName, partitionId);
    removePartitionEntry(concurrentSnapshotUsers, topicName, partitionId);
    snapshotAccessLocks.computeIfPresent(topicName, (key, lockList) -> {
      lockList.remove(partitionId);
      return lockList.isEmpty() ? null : lockList;
    });
  }

  /**
   * Remove the partition entry from the map
   */
  private <V> void removePartitionEntry(
      Map<String, VeniceConcurrentHashMap<Integer, V>> map,
      String topicName,
      int partitionId) {
    map.computeIfPresent(topicName, (key, partitionMap) -> {
      partitionMap.remove(partitionId);
      return partitionMap.isEmpty() ? null : partitionMap;
    });
  }

  /**
   * A regular cleanup task to clean up the snapshot folder which is out of retention time.
   */
  public void cleanupOutOfRetentionSnapshot(String topicName, int partitionId) {
    ReentrantLock lock = getSnapshotLock(topicName, partitionId);
    try (AutoCloseableLock ignored = AutoCloseableLock.of(lock)) {

      if (getConcurrentSnapshotUsers(topicName, partitionId) > 0 || !isSnapshotStale(topicName, partitionId)) {
        return;
      }

      LOGGER.info("Cleaning up stale snapshot for topic-partition: {}", Utils.getReplicaId(topicName, partitionId));

      try {
        cleanupSnapshot(topicName, partitionId);
      } catch (PersistenceFailureException e) {
        LOGGER.warn(
            "Failed to clean up snapshot for topic-partition: {} due to partition no longer exists, only removing from tracking.",
            Utils.getReplicaId(topicName, partitionId));
      }

      removeTrackingValues(topicName, partitionId);

      LOGGER
          .info("Successfully cleaned up snapshot for topic-partition: {}", Utils.getReplicaId(topicName, partitionId));
    } catch (Exception e) {
      LOGGER
          .error("Failed to clean up snapshot for topic-partition: {}", Utils.getReplicaId(topicName, partitionId), e);
    }
  }

  /**
   * Schedule a task to clean up the snapshot folder which is out of retention time for all topics and partitions.
   */
  private void scheduleCleanupOutOfRetentionSnapshotTask() {
    if (snapshotCleanupScheduler != null) {
      snapshotCleanupScheduler.scheduleAtFixedRate(() -> {
        try {
          if (snapshotTimestamps.isEmpty()) {
            LOGGER.info(
                "No snapshot timestamps found, skipping cleanup of stale snapshots for all topics and partitions.");
            return;
          }

          LOGGER.info("Start cleaning up stale snapshots for all topics and partitions");
          Iterator<String> topicIterator = new HashSet<>(snapshotTimestamps.keySet()).iterator();

          while (topicIterator.hasNext()) {
            String topicName = topicIterator.next();
            VeniceConcurrentHashMap<Integer, Long> partitionMap = snapshotTimestamps.get(topicName);
            if (partitionMap == null) {
              continue;
            }

            Iterator<Integer> partitionIterator = new HashSet<>(partitionMap.keySet()).iterator();
            while (partitionIterator.hasNext()) {
              Integer partitionId = partitionIterator.next();
              try {
                cleanupOutOfRetentionSnapshot(topicName, partitionId);
              } catch (Exception e) {
                LOGGER.error(
                    "Error during scheduled cleanup for topic-partition: {}",
                    Utils.getReplicaId(topicName, partitionId),
                    e);
              }
            }
          }

          LOGGER.info("Finished cleaning up stale snapshots for all topics and partitions");
        } catch (Exception e) {
          LOGGER.error("Error during scheduled cleanup of stale snapshots for all topics and partitions", e);
        }
      }, 0, snapshotCleanupIntervalInMins, TimeUnit.MINUTES);
    }
  }

  public void shutdown() {
    concurrentSnapshotUsers.clear();
    snapshotTimestamps.clear();
    snapshotMetadataRecords.clear();
    snapshotAccessLocks.clear();

    if (snapshotCleanupScheduler != null) {
      snapshotCleanupScheduler.shutdown();
    }
  }

  private static final class Snapshot {
    private final WeakReference<AbstractStoragePartition> partition;
    private final long offsetResetGeneration;
    private final BlobTransferPartitionMetadata metadata;

    private Snapshot(
        AbstractStoragePartition partition,
        long offsetResetGeneration,
        BlobTransferPartitionMetadata metadata) {
      this.partition = new WeakReference<>(partition);
      this.offsetResetGeneration = offsetResetGeneration;
      this.metadata = metadata;
    }

    private boolean matches(AbstractStoragePartition currentPartition) {
      return partition.get() == currentPartition
          && offsetResetGeneration == currentPartition.getOffsetResetGeneration();
    }
  }
}
