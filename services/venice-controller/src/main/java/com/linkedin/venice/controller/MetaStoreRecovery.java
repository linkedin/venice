package com.linkedin.venice.controller;

import static com.linkedin.venice.meta.Version.DEFAULT_RT_VERSION_NUMBER;
import static com.linkedin.venice.utils.RegionUtils.parseRegionsFilterList;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.controller.storeconfig.StoreConfigUpdater;
import com.linkedin.venice.controllerapi.AdminTopicMetadataResponse;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.ControllerResponse;
import com.linkedin.venice.controllerapi.PubSubTopicConfigResponse;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.controllerapi.SystemStoreHeartbeatResponse;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.exceptions.ErrorType;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceHttpException;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionStatus;
import com.linkedin.venice.utils.Utils;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.http.HttpStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * Operator-only metadata rebuild. The caller holds the normalized parent admin-message lock, never a metadata
 * write lock while waiting for consumption. UPDATE_STORE and metadata creation share one durable regular-store FIFO.
 * The existing version push ID is the retry identity; there is no additional persisted lifecycle state.
 */
class MetaStoreRecovery {
  static final String PUSH_ID_PREFIX = "meta-store-recovery-";
  private static final Logger LOGGER = LogManager.getLogger(MetaStoreRecovery.class);
  private final VeniceParentHelixAdmin parent;
  private final long timeoutMs;

  MetaStoreRecovery(VeniceParentHelixAdmin parent, long timeoutMs) {
    this.parent = parent;
    this.timeoutMs = timeoutMs;
  }

  void recover(String clusterName, String storeName, UpdateStoreQueryParams params) {
    if (!params.disableMetaStore().equals(Optional.of(false)) || params.getReplicateAllConfigs().orElse(false)
        || VeniceSystemStoreType.getSystemStoreType(storeName) != null) {
      throw badRequest("Recovery requires an explicit --enable-meta-store on a regular store, without replicate-all");
    }
    VeniceHelixAdmin local = parent.getVeniceHelixAdmin();
    String parentRegion = local.getMultiClusterConfigs().getRegionName();
    Map<String, ControllerClient> children = local.getControllerClientMap(clusterName);
    Set<String> regions = new HashSet<>(children.keySet());
    regions.add(parentRegion);
    if (params.getRegionsFilter().isPresent()) {
      Set<String> requested = parseRegionsFilterList(params.getRegionsFilter().get());
      if (requested.isEmpty() || !regions.containsAll(requested)) {
        throw badRequest("Unknown or empty recovery regions " + requested + "; available regions: " + regions);
      }
      regions.retainAll(requested);
    }
    boolean recoverParent = regions.contains(parentRegion);
    Map<String, ControllerClient> targets = new LinkedHashMap<>();
    for (Map.Entry<String, ControllerClient> child: children.entrySet()) {
      if (regions.contains(child.getKey())) {
        targets.put(child.getKey(), child.getValue());
      }
    }

    Store regularStore = parent.getStore(clusterName, storeName);
    String metaName = VeniceSystemStoreType.META_STORE.getSystemStoreName(storeName);
    Store metaStore = parent.getStore(clusterName, metaName);
    if (regularStore == null || metaStore == null || parent.getKeySchema(clusterName, storeName) == null
        || parent.getValueSchemas(clusterName, storeName).isEmpty()) {
      throw badRequest("Authoritative regular-store metadata and shared metadata schemas are required for recovery");
    }
    if (regularStore.isMigrating()) {
      throw badRequest("Finish store migration before recovering metadata for " + storeName);
    }
    if (regularStore.isStoreMetaSystemStoreExplicitlyDisabled() && !recoverParent) {
      throw badRequest("Include parent region " + parentRegion + " explicitly to restore parent materialization");
    }

    boolean disabled = recoverParent && regularStore.isStoreMetaSystemStoreExplicitlyDisabled();
    int largestVersion = metaStore.getLargestUsedVersionNumber();
    for (Map.Entry<String, ControllerClient> target: targets.entrySet()) {
      StoreInfo source = requireStore(target.getValue(), storeName, target.getKey());
      disabled |= source.isStoreMetaSystemStoreExplicitlyDisabled();
      largestVersion = Math.max(
          largestVersion,
          requireStore(target.getValue(), metaName, target.getKey()).getLargestUsedVersionNumber());
    }
    Version reusableVersion = disabled
        ? null
        : metaStore.getVersions()
            .stream()
            .max(Comparator.comparingInt(Version::getNumber))
            .filter(version -> version.getPushJobId().startsWith(PUSH_ID_PREFIX))
            .orElse(null);

    if (reusableVersion == null) {
      // Reassert the veto and checkpoint it in every selected region BEFORE clearing it. Earlier queued regular
      // and synthetic operations have either completed or terminally skipped when this common FIFO barrier passes.
      UpdateStoreQueryParams barrier = new UpdateStoreQueryParams().setDisableMetaStore();
      params.getRegionsFilter().ifPresent(barrier::setRegionsFilter);
      long barrierId = update(clusterName, storeName, barrier);
      awaitApplied(clusterName, storeName, targets, recoverParent, barrierId, true);
    }

    long recoveryId = update(clusterName, storeName, params);
    awaitApplied(clusterName, storeName, targets, recoverParent, recoveryId, false);
    parent.checkMetaSystemStoreNotExplicitlyDisabled(clusterName, metaName);
    if (targets.isEmpty()) {
      // The parent has no metadata data plane. A parent-only request restores coordination, not children,
      // and must not allocate a topic in a still-disabled source child just to manufacture an ONLINE result.
      local.setUpMetaStoreAndMayProduceSnapshot(clusterName, storeName);
      Store current = parent.getStore(clusterName, storeName);
      if (current.isStoreMetaSystemStoreExplicitlyDisabled() || !current.isStoreMetaSystemStoreEnabled()) {
        throw incomplete(storeName, regions, "parent coordination was not restored");
      }
      LOGGER.info(
          "Restored metadata coordination for {} in parent region {} only; no child was recovered",
          storeName,
          parentRegion);
      return;
    }

    // Older work may have completed before the reasserted disable. Read retained allocation history after
    // the barrier, not from the preflight snapshot, so no selected child's version number can be reused.
    largestVersion = parent.getStore(clusterName, metaName).getLargestUsedVersionNumber();
    for (Map.Entry<String, ControllerClient> target: targets.entrySet()) {
      largestVersion = Math.max(
          largestVersion,
          requireStore(target.getValue(), metaName, target.getKey()).getLargestUsedVersionNumber());
    }

    String pushId = reusableVersion == null ? PUSH_ID_PREFIX + recoveryId : reusableVersion.getPushJobId();
    int nextVersion = reusableVersion == null ? largestVersion + 1 : reusableVersion.getNumber();
    String targetRegions = String.join(",", regions);
    boolean alreadyOnline = reusableVersion != null && targetsHaveOnlineVersion(targets, metaName, reusableVersion);
    Version version = alreadyOnline
        ? reusableVersion
        : parent.addVersionAndTopicOnly(
            clusterName,
            metaName,
            pushId,
            nextVersion,
            parent.calculateNumberOfPartitions(clusterName, metaName),
            parent.getReplicationFactor(clusterName, metaName),
            Version.PushType.BATCH,
            false,
            false,
            null,
            Optional.of(targets.keySet().iterator().next()),
            -1,
            -1,
            Optional.empty(),
            false,
            targetRegions,
            -1,
            DEFAULT_RT_VERSION_NUMBER,
            -1,
            false);
    if (reusableVersion != null && !alreadyOnline) {
      // Also cover a crash after parent allocation but before ADD_VERSION was published. Re-emitting an existing
      // push identity is idempotent on each child; allocating another version on every command retry is not.
      // Its source is immutable: reject a now-retired source before starting any child ingestion.
      parent.checkMetaSystemStoreVersionSource(clusterName, metaName, version);
      parent.sendAddVersionAdminMessage(
          clusterName,
          metaName,
          pushId,
          version,
          version.getPartitionCount(),
          Version.PushType.BATCH,
          targetRegions,
          -1,
          DEFAULT_RT_VERSION_NUMBER);
    }
    if (version.getStatus() == VersionStatus.ERROR || version.getStatus() == VersionStatus.KILLED) {
      throw incomplete(storeName, regions, "recovery version " + version.getNumber() + " failed");
    }
    if (!alreadyOnline) {
      Long creationCheckpoint =
          local.getExecutionIdAccessor().getLastSucceededExecutionIdMap(clusterName).get(storeName);
      if (creationCheckpoint == null || creationCheckpoint <= recoveryId) {
        throw incomplete(storeName, regions, "parent creation checkpoint is unavailable");
      }
      awaitApplied(clusterName, storeName, targets, false, creationCheckpoint, false);
      parent.writeEndOfPush(clusterName, metaName, version.getNumber(), true);
    }
    long heartbeat = System.currentTimeMillis();
    for (Map.Entry<String, ControllerClient> target: targets.entrySet()) {
      requireSuccess(
          target.getValue().sendHeartbeatToSystemStore(metaName, heartbeat),
          "write recovery heartbeat in " + target.getKey());
    }
    await("ONLINE metadata version and current metadata read in " + regions, () -> {
      if (recoverParent) {
        Store current = parent.getStore(clusterName, storeName);
        if (current == null || current.isStoreMetaSystemStoreExplicitlyDisabled()
            || !current.isStoreMetaSystemStoreEnabled()) {
          return false;
        }
      }
      for (Map.Entry<String, ControllerClient> target: targets.entrySet()) {
        StoreInfo source = requireStore(target.getValue(), storeName, target.getKey());
        if (source.isStoreMetaSystemStoreExplicitlyDisabled()) {
          throw incomplete(storeName, regions, "a newer disable was applied in " + target.getKey());
        }
        StoreInfo current = requireStore(target.getValue(), metaName, target.getKey());
        Version observed = current.getVersions()
            .stream()
            .filter(candidate -> candidate.getNumber() == version.getNumber())
            .findFirst()
            .orElse(null);
        if (observed != null && !observed.getPushJobId().equals(pushId)) {
          throw incomplete(storeName, regions, "a different push owns the recovery version in " + target.getKey());
        }
        if (observed != null
            && (observed.getStatus() == VersionStatus.ERROR || observed.getStatus() == VersionStatus.KILLED)) {
          throw incomplete(storeName, regions, "push failed in " + target.getKey());
        }
        if (!source.isStoreMetaSystemStoreEnabled() || current.getCurrentVersion() != version.getNumber()
            || observed == null || observed.getStatus() != VersionStatus.ONLINE) {
          return false;
        }
        if (!topicExists(target.getValue(), version.kafkaTopicName())
            || !topicExists(target.getValue(), Utils.getRealTimeTopicName(current))) {
          return false;
        }
        SystemStoreHeartbeatResponse read = target.getValue().getHeartbeatFromSystemStore(metaName);
        if (read == null || read.isError() || read.getHeartbeatTimestamp() < heartbeat) {
          return false;
        }
      }
      return true;
    });
    LOGGER.info(
        "Metadata recovery verified for store {} in selected regions {} using version {} (push ID {})",
        storeName,
        regions,
        version.getNumber(),
        pushId);
  }

  private void awaitApplied(
      String clusterName,
      String storeName,
      Map<String, ControllerClient> targets,
      boolean recoverParent,
      long executionId,
      boolean disabled) {
    await("durable metadata " + (disabled ? "disable barrier" : "recovery update") + " " + executionId, () -> {
      if (recoverParent) {
        Long checkpoint = parent.getVeniceHelixAdmin()
            .getExecutionIdAccessor()
            .getLastSucceededExecutionIdMap(clusterName)
            .get(storeName);
        Store store = parent.getStore(clusterName, storeName);
        if (checkpoint == null || checkpoint < executionId || store == null
            || store.isStoreMetaSystemStoreExplicitlyDisabled() != disabled
            || disabled && store.isStoreMetaSystemStoreEnabled()) {
          return false;
        }
      }
      for (Map.Entry<String, ControllerClient> target: targets.entrySet()) {
        // The metadata-name endpoint is not a separate FIFO: AdminConsumptionTask.extractStoreName normalizes
        // both names to this exact persisted regular-store key. Never compare unrelated per-store execution IDs.
        AdminTopicMetadataResponse checkpoint = target.getValue().getAdminTopicMetadata(Optional.of(storeName));
        requireSuccess(checkpoint, "read durable store checkpoint in " + target.getKey());
        StoreInfo store = requireStore(target.getValue(), storeName, target.getKey());
        if (checkpoint.getExecutionId() < executionId || store.isStoreMetaSystemStoreExplicitlyDisabled() != disabled
            || disabled && store.isStoreMetaSystemStoreEnabled()) {
          return false;
        }
      }
      return true;
    });
  }

  private static StoreInfo requireStore(ControllerClient client, String storeName, String region) {
    StoreResponse response = client.getStore(storeName);
    requireSuccess(response, "read authoritative metadata for " + storeName + " in " + region);
    if (response.getStore() == null) {
      throw new VeniceException(
          "Metadata recovery is incomplete: no authoritative metadata for " + storeName + " in " + region);
    }
    return response.getStore();
  }

  private static boolean targetsHaveOnlineVersion(
      Map<String, ControllerClient> targets,
      String metaName,
      Version expected) {
    for (Map.Entry<String, ControllerClient> target: targets.entrySet()) {
      StoreInfo metadata = requireStore(target.getValue(), metaName, target.getKey());
      Version current = metadata.getVersions()
          .stream()
          .filter(version -> version.getNumber() == metadata.getCurrentVersion())
          .findFirst()
          .orElse(null);
      if (current == null || current.getNumber() != expected.getNumber() || current.getStatus() != VersionStatus.ONLINE
          || !current.getPushJobId().equals(expected.getPushJobId())) {
        return false;
      }
    }
    return true;
  }

  private static boolean topicExists(ControllerClient client, String topic) {
    PubSubTopicConfigResponse response = client.getKafkaTopicConfigs(topic);
    requireSuccess(response, "verify topic " + topic);
    return response.getTopicConfigsResponse() != null;
  }

  private static void requireSuccess(ControllerResponse response, String action) {
    if (response == null || response.isError()) {
      throw new VeniceException(
          "Metadata recovery is incomplete: cannot " + action + ": "
              + (response == null ? "no response" : response.getError()));
    }
  }

  long update(String clusterName, String storeName, UpdateStoreQueryParams params) {
    return StoreConfigUpdater.applyOnParent(parent, clusterName, storeName, params);
  }

  void await(String description, BooleanSupplier completed) {
    long started = System.nanoTime();
    do {
      if (completed.getAsBoolean()) {
        return;
      }
      if (!Utils.sleep(100)) {
        throw new VeniceException("Metadata recovery interrupted while waiting for " + description);
      }
    } while (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < timeoutMs);
    throw new VeniceException(
        "Metadata recovery is incomplete: timed out waiting for " + description
            + ". Some targets may already be enabled; retry the same scope to resume the persisted push.");
  }

  private static VeniceHttpException badRequest(String message) {
    return new VeniceHttpException(HttpStatus.SC_BAD_REQUEST, message, ErrorType.BAD_REQUEST);
  }

  private static VeniceException incomplete(String storeName, Set<String> regions, String reason) {
    return new VeniceException("Metadata recovery is incomplete for " + storeName + " in " + regions + ": " + reason);
  }
}
