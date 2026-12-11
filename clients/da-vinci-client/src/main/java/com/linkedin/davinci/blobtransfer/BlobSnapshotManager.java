package com.linkedin.davinci.blobtransfer;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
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
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.concurrent.VeniceConcurrentHashMap;
import com.linkedin.venice.utils.locks.AutoCloseableLock;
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
  // Bind cached metadata to the data generation that created the snapshot.
  private VeniceConcurrentHashMap<String, VeniceConcurrentHashMap<Integer, Snapshot>> snapshotMetadataRecords;

  // Keep the same lock while any thread holds or waits on it, without retaining inactive replica locks.
  private final LoadingCache<String, ReentrantLock> snapshotAccessLocks =
      Caffeine.newBuilder().weakValues().build(replicaId -> new ReentrantLock());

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
   * Recreate a stale or replaced snapshot only when no transfer is using it.
   *
   * @param payload the blob transfer payload
   * @param successCountedAsActiveCurrentUser Indicates whether this request has been successfully counted as an active user.
   * The server releases the reservation when the request ends.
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
      Snapshot snapshot = getPartitionEntry(snapshotMetadataRecords, topicName, partitionId);
      if (isSnapshotStale(topicName, partitionId) || snapshot == null
          || snapshot.partitionIdentity != partition.getSnapshotIdentity()) {
        if (getConcurrentSnapshotUsers(topicName, partitionId) > 0) {
          String errorMessage = String.format(
              "Snapshot for topic %s partition %d is still in use by others, can not recreate snapshot for new transfer request.",
              topicName,
              partitionId);
          LOGGER.warn(errorMessage);
          throw new VeniceException(errorMessage);
        }
        snapshot = recreateSnapshotAndMetadata(payload, partition);
      } else {
        ensureCurrentSnapshotPartition(topicName, partitionId, snapshot.partitionIdentity);
        LOGGER.info(
            "Snapshot for topic {} partition {} is not stale, skip creating new snapshot. ",
            topicName,
            partitionId);
      }
      increaseConcurrentUserCount(topicName, partitionId);
      successCountedAsActiveCurrentUser.set(true);
      return snapshot.metadata;
    }
  }

  private AbstractStoragePartition getStoragePartition(String topicName, int partitionId) {
    StorageEngine<?> engine = storageEngineRepository.getLocalStorageEngine(topicName);
    if (engine == null || !engine.containsPartition(partitionId)) {
      throw new VeniceException("No storage engine found for replica " + Utils.getReplicaId(topicName, partitionId));
    }
    AbstractStoragePartition partition = engine.getPartitionOrThrow(partitionId);
    if (partition instanceof RocksDBStoragePartition
        && ((RocksDBStoragePartition) partition).isRocksDBPartitionBlobTransferInProgress()) {
      throw new VeniceException(
          "RocksDB instance is null, rocksDBPartitionBlobTransferInProgress flag is true for replica "
              + Utils.getReplicaId(topicName, partitionId));
    }
    return partition;
  }

  private void ensureCurrentPartition(String topicName, int partitionId, AbstractStoragePartition partition) {
    if (getStoragePartition(topicName, partitionId) != partition) {
      throw new VeniceException("Storage partition changed for replica " + Utils.getReplicaId(topicName, partitionId));
    }
  }

  private void ensureCurrentSnapshotPartition(String topicName, int partitionId, Object partitionIdentity) {
    if (getStoragePartition(topicName, partitionId).getSnapshotIdentity() != partitionIdentity) {
      throw new VeniceException("Storage partition changed for replica " + Utils.getReplicaId(topicName, partitionId));
    }
  }

  public void validateSnapshotSelection(BlobTransferPayload payload, BlobTransferPartitionMetadata metadata) {
    String topicName = payload.getTopicName();
    int partitionId = payload.getPartition();
    Snapshot snapshot = getPartitionEntry(snapshotMetadataRecords, topicName, partitionId);
    if (snapshot == null || snapshot.metadata != metadata) {
      throw new VeniceException("Snapshot selection changed for replica " + Utils.getReplicaId(topicName, partitionId));
    }
    ensureCurrentSnapshotPartition(topicName, partitionId, snapshot.partitionIdentity);
  }

  /**
   * Recreate a snapshot and metadata for both batch and hybrid store
   * and update the snapshot timestamp and metadata records
   */
  private Snapshot recreateSnapshotAndMetadata(
      BlobTransferPayload blobTransferRequest,
      AbstractStoragePartition partition) {
    String topicName = blobTransferRequest.getTopicName();
    int partitionId = blobTransferRequest.getPartition();
    BlobTransferPartitionMetadata metadata = prepareMetadata(blobTransferRequest);
    // The drainer persists each Global RT DIV state only after the version-topic records preceding it, so the
    // snapshot's
    // data is at least as new as the state captured here, and caching it on this metadata pins files, offset, and DIV
    // to one snapshot.
    if (isGlobalRtDivEnabledForTopic.test(topicName)) {
      metadata.setGlobalRtDivState(
          GlobalRtDivBlobTransferUtils.readEntries(storageMetadataService, topicName, partitionId));
    }
    // Do not snapshot a replacement partition using the checkpoint just read for the old partition.
    ensureCurrentPartition(topicName, partitionId, partition);
    try {
      partition.createSnapshot();
    } catch (RuntimeException e) {
      String errorMessage =
          "Failed to create snapshot for topic-partition: " + Utils.getReplicaId(topicName, partitionId);
      LOGGER.error(errorMessage, e);
      throw new VeniceException(errorMessage, e);
    }
    // A compaction-only reopen after creation preserves the checkpoint files.
    Snapshot snapshot = new Snapshot(partition, metadata);
    ensureCurrentSnapshotPartition(topicName, partitionId, snapshot.partitionIdentity);
    putPartitionEntry(snapshotTimestamps, topicName, partitionId, System.currentTimeMillis());
    putPartitionEntry(snapshotMetadataRecords, topicName, partitionId, snapshot);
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
    Long timestamp = getPartitionEntry(snapshotTimestamps, topicName, partitionId);
    return timestamp == null || System.currentTimeMillis() - timestamp > snapshotRetentionTimeInMillis;
  }

  /**
   * Increase the count of hosts using the snapshot
   */
  void increaseConcurrentUserCount(String topicName, int partitionId) {
    concurrentSnapshotUsers.compute(topicName, (key, partitionMap) -> {
      if (partitionMap == null) {
        partitionMap = new VeniceConcurrentHashMap<>();
      }
      partitionMap.computeIfAbsent(partitionId, k -> new AtomicInteger(0)).incrementAndGet();
      return partitionMap;
    });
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
    Snapshot snapshot = getPartitionEntry(snapshotMetadataRecords, topicName, partitionId);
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

    StoreVersionState storeVersionState =
        storageMetadataService.getStoreVersionState(blobTransferRequest.getTopicName());
    OffsetRecord offsetRecord = storageMetadataService
        .getLastOffset(blobTransferRequest.getTopicName(), blobTransferRequest.getPartition(), null);
    if (storeVersionState == null || offsetRecord == null) {
      throw new VeniceException("Cannot get store version state or offset record from storage metadata service.");
    }
    if (!offsetRecord.isEndOfPushReceived()) {
      throw new VeniceException(
          "Cannot serve a snapshot before end of push for " + blobTransferRequest.getFullResourceName());
    }
    ByteBuffer storeVersionStateByte =
        ByteBuffer.wrap(storeVersionStateSerializer.serialize(blobTransferRequest.getTopicName(), storeVersionState));

    LOGGER.info(
        "Preparing offset record for topic {} partition {} with pushTrackingIncrementalPushStatus {}",
        blobTransferRequest.getTopicName(),
        blobTransferRequest.getPartition(),
        offsetRecord.getTrackingIncrementalPushStatus());

    java.nio.ByteBuffer offsetRecordByte = ByteBuffer.wrap(offsetRecord.toBytes());

    return new BlobTransferPartitionMetadata(
        blobTransferRequest.getTopicName(),
        blobTransferRequest.getPartition(),
        offsetRecordByte,
        storeVersionStateByte);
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
    return snapshotAccessLocks.get(Utils.getReplicaId(topicName, partitionId));
  }

  private static <V> V getPartitionEntry(
      Map<String, VeniceConcurrentHashMap<Integer, V>> map,
      String topicName,
      int partitionId) {
    Map<Integer, V> partitionMap = map.get(topicName);
    return partitionMap == null ? null : partitionMap.get(partitionId);
  }

  private static <V> void putPartitionEntry(
      Map<String, VeniceConcurrentHashMap<Integer, V>> map,
      String topicName,
      int partitionId,
      V value) {
    // Serialize insertion with removal of the last partition under the same topic key.
    map.compute(topicName, (key, partitionMap) -> {
      if (partitionMap == null) {
        partitionMap = new VeniceConcurrentHashMap<>();
      }
      partitionMap.put(partitionId, value);
      return partitionMap;
    });
  }

  /**
   * Remove tracking values for a topic-partition when the snapshot is cleaned up
   */
  public void removeTrackingValues(String topicName, int partitionId) {
    removePartitionEntry(snapshotTimestamps, topicName, partitionId);
    removePartitionEntry(snapshotMetadataRecords, topicName, partitionId);
    removePartitionEntry(concurrentSnapshotUsers, topicName, partitionId);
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
    snapshotAccessLocks.invalidateAll();

    if (snapshotCleanupScheduler != null) {
      snapshotCleanupScheduler.shutdown();
    }
  }

  private static final class Snapshot {
    private final Object partitionIdentity;
    private final BlobTransferPartitionMetadata metadata;

    private Snapshot(AbstractStoragePartition partition, BlobTransferPartitionMetadata metadata) {
      this.partitionIdentity = partition.getSnapshotIdentity();
      this.metadata = metadata;
    }
  }
}
