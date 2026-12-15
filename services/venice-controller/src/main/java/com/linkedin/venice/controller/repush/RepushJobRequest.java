package com.linkedin.venice.controller.repush;

import static com.linkedin.venice.controllerapi.ControllerApiConstants.CLUSTER;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.SOURCE_REGION;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.STORE_NAME;

import com.linkedin.venice.stats.dimensions.StoreRepushTriggerSource;
import java.util.HashMap;
import java.util.Map;


public class RepushJobRequest {
  public static final int UNKNOWN_LARGEST_USED_VERSION_NUMBER = -1;

  private final String clusterName;
  private final String storeName;
  private final String sourceRegion;
  private final StoreRepushTriggerSource triggerSource;
  /**
   * The parent store's largest used version number when the repush is requested. Orchestrators can use it to build an
   * idempotency key: it changes once a repush creates a new version, including a failed one.
   */
  private int largestUsedVersionNumber = UNKNOWN_LARGEST_USED_VERSION_NUMBER;

  public RepushJobRequest(String clusterName, String storeName, StoreRepushTriggerSource triggerSource) {
    this.clusterName = clusterName;
    this.storeName = storeName;
    this.sourceRegion = null; // default to null if not specified
    this.triggerSource = triggerSource;
  }

  public RepushJobRequest(
      String clusterName,
      String storeName,
      String sourceRegion,
      StoreRepushTriggerSource triggerSource) {
    this.clusterName = clusterName;
    this.storeName = storeName;
    this.sourceRegion = sourceRegion;
    this.triggerSource = triggerSource;
  }

  public String getClusterName() {
    return clusterName;
  }

  public String getStoreName() {
    return storeName;
  }

  public String getSourceRegion() {
    return sourceRegion;
  }

  public StoreRepushTriggerSource getTriggerSource() {
    return triggerSource;
  }

  public int getLargestUsedVersionNumber() {
    return largestUsedVersionNumber;
  }

  public void setLargestUsedVersionNumber(int largestUsedVersionNumber) {
    this.largestUsedVersionNumber = largestUsedVersionNumber;
  }

  public Map<String, Object> toParams() {
    Map<String, Object> params = new HashMap<>();
    params.put(CLUSTER, clusterName);
    params.put(STORE_NAME, storeName);
    params.put(SOURCE_REGION, sourceRegion);
    return params;
  }

  @Override
  public String toString() {
    return "RepushJobRequest {" + "clusterName='" + this.clusterName + '\'' + "storeName='" + this.storeName + '\''
        + ", sourceRegion='" + this.sourceRegion + '\'' + ", triggerSource='" + this.triggerSource + '\''
        + ", largestUsedVersionNumber=" + this.largestUsedVersionNumber + '}';
  }
}
