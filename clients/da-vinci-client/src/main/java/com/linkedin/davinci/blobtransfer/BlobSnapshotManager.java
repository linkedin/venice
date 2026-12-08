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
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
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
  // A map to keep track the snapshot respective offset record for a particular topic and partition, use to keep
  // snapshot/offset consistency
  // Example: <topicName, <partitionId, offset>>
  private VeniceConcurrentHashMap<String, VeniceConcurrentHashMap<Integer, BlobTransferPartitionMetadata>> snapshotMetadataRecords;

  // Global RT DIV records captured with each snapshot of a Global RT DIV version, kept apart from the snapshot metadata
  // so they are only sent to receivers that restore them
  // Example: <topicName, <partitionId, records>>
  private final VeniceConcurrentHashMap<String, VeniceConcurrentHashMap<Integer, List<BlobTransferMetadataEntry>>> snapshotGlobalRtDivStates =
      new VeniceConcurrentHashMap<>();

  // Locks for coordinating access to each snapshot
  // Example: <topicName, <partitionId, lock>>
  private VeniceConcurrentHashMap<String, SparseConcurrentList<ReentrantLock>> snapshotAccessLocks;

  private final StorageEngineRepository storageEngineRepository;
  private final StorageMetadataService storageMetadataService;
  /**
   * Whether a version topic's Global RT DIV state, which lives in the metadata partition outside the snapshotted data
   * partition, is shipped with each transfer. False for versions where Global RT DIV is not active (batch-only, not
   * enabled, or Da Vinci).
   */
  private final Predicate<String> isGlobalRtDivEnabledForTopic;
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
        VeniceServerConfig.DEFAULT_WRITE_PATH_THREAD_PRIORITY,
        topic -> false);
  }

  public BlobSnapshotManager(
      StorageEngineRepository storageEngineRepository,
      StorageMetadataService storageMetadataService,
      int snapshotRetentionTimeInMin,
      BlobTransferUtils.BlobTransferTableFormat transferTableFormat,
      int snapshotCleanupIntervalInMins,
      LogContext logContext,
      int writePathThreadPriority,
      Predicate<String> isGlobalRtDivEnabledForTopic) {
    this.storageEngineRepository = storageEngineRepository;
    this.storageMetadataService = storageMetadataService;
    this.isGlobalRtDivEnabledForTopic = Objects.requireNonNull(isGlobalRtDivEnabledForTopic);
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
        VeniceServerConfig.DEFAULT_WRITE_PATH_THREAD_PRIORITY,
        topic -> false);
  }

  /**
   * Get the transfer metadata for a particular payload
   * 1. check snapshot staleness
   *     1.1. if stale:
   *            1.1.1. if it does not have active users: recreate the snapshot and metadata, then return the metadata
   *            1.1.2. if it has active users: no need to recreate the snapshot, throw an exception to let the client move to next candidate.
   *     1.2. if not stale, directly return the metadata
   *
   * @param payload the blob transfer payload
   * @param successCountedAsActiveCurrentUser Indicates whether this request has been successfully counted as an active user.
   * Typically, we should increment the active concurrent user count at the beginning of receiving request on the server handler side.
   * However, since we need to check the count of active users before recreating a snapshot for ensuring no active users are present, we move the increment logic to here.
   * We also need to decrement the active user count when the request is completed or fails at the server side handler.
   * This flag (successCountedCurrentUser) lets us know if this request was counted as an active user, so we can accurately decrement the count later.
   *
   *
   * @return the need transfer metadata to client
   */
  public BlobTransferPartitionMetadata getTransferMetadata(
      BlobTransferPayload payload,
      AtomicBoolean successCountedAsActiveCurrentUser) throws VeniceException {
    String topicName = payload.getTopicName();
    int partitionId = payload.getPartition();

    // 0. Fast failover
    // check if storageEngineRepository has this store partition, so exit early if not, otherwise won't be able to
    // create snapshot
    if (storageEngineRepository.getLocalStorageEngine(topicName) == null
        || !storageEngineRepository.getLocalStorageEngine(topicName).containsPartition(partitionId)) {
      throw new VeniceException("No storage engine found for replica " + Utils.getReplicaId(topicName, partitionId));
    }
    // Check if this partition transfer is in progress, if so, throw an exception to avoid creating a new snapshot
    AbstractStoragePartition partition =
        storageEngineRepository.getLocalStorageEngine(topicName).getPartitionOrThrow(partitionId);
    if (partition instanceof RocksDBStoragePartition
        && ((RocksDBStoragePartition) partition).isRocksDBPartitionBlobTransferInProgress()) {
      throw new VeniceException(
          "RocksDB instance is null, rocksDBPartitionBlobTransferInProgress flag is true for replica "
              + Utils.getReplicaId(topicName, partitionId));
    }

    ReentrantLock lock = getSnapshotLock(topicName, partitionId);
    try (AutoCloseableLock ignored = AutoCloseableLock.of(lock)) {
      initializeTrackingValues(topicName, partitionId);

      boolean havingActiveUsers = getConcurrentSnapshotUsers(topicName, partitionId) > 0;
      boolean isSnapshotStale = isSnapshotStale(topicName, partitionId);

      // 1. Check if the snapshot is stale and needs to be recreated.
      // If the snapshot is stale and there are active users, throw an exception to exit early, allowing the client to
      // try the next available peer.
      // Even if creating a snapshot is fast, the stale snapshot may still be in use and transferring data for a
      // previous request.
      // If the transfer is taking too long, it's better not to wait; instead, let the client proceed to the next peer.
      if (isSnapshotStale) {
        if (!havingActiveUsers) {
          recreateSnapshotAndMetadata(payload);
        } else {
          String errorMessage = String.format(
              "Snapshot for topic %s partition %d is still in use by others, can not recreate snapshot for new transfer request.",
              topicName,
              partitionId);
          LOGGER.warn(errorMessage);
          throw new VeniceException(errorMessage);
        }
      } else {
        LOGGER.info(
            "Snapshot for topic {} partition {} is not stale, skip creating new snapshot. ",
            topicName,
            partitionId);
      }
      increaseConcurrentUserCount(topicName, partitionId);
      successCountedAsActiveCurrentUser.set(true);
      return snapshotMetadataRecords.get(topicName).get(partitionId);
    }
  }

  /**
   * Recreate a snapshot and metadata for both batch and hybrid store
   * and update the snapshot timestamp and metadata records
   * @param blobTransferRequest the blob transfer request
   */
  private void recreateSnapshotAndMetadata(BlobTransferPayload blobTransferRequest) {
    String topicName = blobTransferRequest.getTopicName();
    int partitionId = blobTransferRequest.getPartition();
    try {
      // 1. get the snapshot metadata, and the Global RT DIV state paired with it, before recreating the snapshot.
      // The drainer persists each state only after the version-topic records preceding it, so the snapshot's data is at
      // least as new as the captured state.
      BlobTransferPartitionMetadata metadataBeforeRecreateSnapshot = prepareMetadata(blobTransferRequest);
      List<BlobTransferMetadataEntry> globalRtDivState = isGlobalRtDivEnabledForTopic.test(topicName)
          ? GlobalRtDivBlobTransferUtils.readEntries(storageMetadataService, topicName, partitionId)
          : null;
      // 2. recreate the snapshot
      createSnapshot(topicName, partitionId);

      // Update the outer topic map atomically so concurrent cleanup of another partition cannot detach it.
      snapshotGlobalRtDivStates.compute(topicName, (key, partitionMap) -> {
        if (globalRtDivState == null) {
          if (partitionMap != null) {
            partitionMap.remove(partitionId);
          }
          return partitionMap == null || partitionMap.isEmpty() ? null : partitionMap;
        }
        VeniceConcurrentHashMap<Integer, List<BlobTransferMetadataEntry>> target =
            partitionMap != null ? partitionMap : new VeniceConcurrentHashMap<>();
        target.put(partitionId, globalRtDivState);
        return target;
      });

      // update the snapshot timestamp to reflect the latest snapshot creation time
      snapshotTimestamps.get(topicName).put(partitionId, System.currentTimeMillis());
      // update the snapshot offset record to reflect the latest snapshot offset
      snapshotMetadataRecords.get(topicName).put(partitionId, metadataBeforeRecreateSnapshot);
      LOGGER
          .info("Successfully recreated snapshot for topic-partition: {}.", Utils.getReplicaId(topicName, partitionId));
    } catch (Exception e) {
      String errorMessage =
          "Failed to create snapshot for topic-partition: " + Utils.getReplicaId(topicName, partitionId);
      LOGGER.error(errorMessage, e);
      throw new VeniceException(errorMessage);
    }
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
    return snapshotMetadataRecords.get(topicName).get(partitionId);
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

    if (storageMetadataService.getStoreVersionState(blobTransferRequest.getTopicName()) == null
        || storageMetadataService
            .getLastOffset(blobTransferRequest.getTopicName(), blobTransferRequest.getPartition(), null) == null) {
      throw new VeniceException("Cannot get store version state or offset record from storage metadata service.");
    }

    // prepare metadata
    StoreVersionState storeVersionState =
        storageMetadataService.getStoreVersionState(blobTransferRequest.getTopicName());
    java.nio.ByteBuffer storeVersionStateByte =
        ByteBuffer.wrap(storeVersionStateSerializer.serialize(blobTransferRequest.getTopicName(), storeVersionState));

    OffsetRecord offsetRecord = storageMetadataService
        .getLastOffset(blobTransferRequest.getTopicName(), blobTransferRequest.getPartition(), null);

    LOGGER.info(
        "Preparing offset record for topic {} partition {} with pushTrackingIncrementalPushStatus {}",
        blobTransferRequest.getTopicName(),
        blobTransferRequest.getPartition(),
        offsetRecord.getTrackingIncrementalPushStatus());

    java.nio.ByteBuffer offsetRecordByte = ByteBuffer.wrap(offsetRecord.toBytes());

    BlobTransferPartitionMetadata metadata = new BlobTransferPartitionMetadata(
        blobTransferRequest.getTopicName(),
        blobTransferRequest.getPartition(),
        offsetRecordByte,
        storeVersionStateByte);
    return metadata;
  }

  /**
   * Returns the metadata to send for one transfer: the given snapshot metadata plus the Global RT DIV records captured
   * with that snapshot, when the version uses Global RT DIV. The captured state is never newer than the snapshot's data,
   * so a receiver that becomes leader without replaying the version topic resumes RT no further than the restored data
   * covers. The records are attached to a per-transfer copy, so the cached snapshot metadata, which client-origin
   * transfers send as is, never carries them.
   */
  public BlobTransferPartitionMetadata withGlobalRtDivState(BlobTransferPartitionMetadata snapshotMetadata) {
    String topicName = snapshotMetadata.getTopicName();
    VeniceConcurrentHashMap<Integer, List<BlobTransferMetadataEntry>> partitionStates =
        snapshotGlobalRtDivStates.get(topicName);
    List<BlobTransferMetadataEntry> globalRtDivState =
        partitionStates == null ? null : partitionStates.get(snapshotMetadata.getPartitionId());
    if (globalRtDivState == null) {
      return snapshotMetadata;
    }
    BlobTransferPartitionMetadata metadata = new BlobTransferPartitionMetadata(
        topicName,
        snapshotMetadata.getPartitionId(),
        snapshotMetadata.getOffsetRecord(),
        snapshotMetadata.getStoreVersionState());
    metadata.setGlobalRtDivState(globalRtDivState);
    return metadata;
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
    removePartitionEntry(snapshotGlobalRtDivStates, topicName, partitionId);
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
    snapshotGlobalRtDivStates.clear();
    snapshotAccessLocks.clear();

    if (snapshotCleanupScheduler != null) {
      snapshotCleanupScheduler.shutdown();
    }
  }
}
