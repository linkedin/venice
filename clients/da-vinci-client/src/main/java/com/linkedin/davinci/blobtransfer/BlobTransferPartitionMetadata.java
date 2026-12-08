package com.linkedin.davinci.blobtransfer;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;


/**
 * This class is the metadata of a partition in the blob transfer client
 */
public class BlobTransferPartitionMetadata {
  public String topicName;
  public int partitionId;
  public java.nio.ByteBuffer offsetRecord;
  public java.nio.ByteBuffer storeVersionState;
  /**
   * Raw Global RT DIV records of the partition, read when the transfer sends its metadata. Null, and omitted from the
   * wire, when the version does not use Global RT DIV or the donor predates this field.
   */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public List<BlobTransferMetadataEntry> globalRtDivState;

  public BlobTransferPartitionMetadata() {
  }

  public BlobTransferPartitionMetadata(
      @JsonProperty("topicName") String topicName,
      @JsonProperty("partitionId") int partitionId,
      @JsonProperty("offsetRecord") java.nio.ByteBuffer offsetRecord,
      @JsonProperty("storeVersionState") java.nio.ByteBuffer storeVersionState) {
    this.topicName = topicName;
    this.partitionId = partitionId;
    this.offsetRecord = offsetRecord;
    this.storeVersionState = storeVersionState;
  }

  public String getTopicName() {
    return topicName;
  }

  public void setTopicName(String topicName) {
    this.topicName = topicName;
  }

  public int getPartitionId() {
    return partitionId;
  }

  public void setPartitionId(int partitionId) {
    this.partitionId = partitionId;
  }

  public java.nio.ByteBuffer getOffsetRecord() {
    return offsetRecord;
  }

  public void setOffsetRecord(java.nio.ByteBuffer offsetRecord) {
    this.offsetRecord = offsetRecord;
  }

  public void setStoreVersionState(java.nio.ByteBuffer storeVersionState) {
    this.storeVersionState = storeVersionState;
  }

  public java.nio.ByteBuffer getStoreVersionState() {
    return storeVersionState;
  }

  public List<BlobTransferMetadataEntry> getGlobalRtDivState() {
    return globalRtDivState;
  }

  public void setGlobalRtDivState(List<BlobTransferMetadataEntry> globalRtDivState) {
    this.globalRtDivState = globalRtDivState;
  }

  /**
   * Returns a view of this metadata without Global RT DIV records, for receivers (such as Da Vinci or Stateful CDC)
   * that never restore them, without mutating the cached snapshot metadata.
   */
  public BlobTransferPartitionMetadata withoutGlobalRtDivState() {
    if (globalRtDivState == null) {
      return this;
    }
    return new BlobTransferPartitionMetadata(topicName, partitionId, offsetRecord, storeVersionState);
  }

  @Override
  public String toString() {
    return "BlobTransferPartitionMetadata {" + " topicName='" + topicName + ", partitionId=" + partitionId
        + ", offsetRecord=" + offsetRecord + ", storeVersionState=" + storeVersionState + ", globalRtDivRecords="
        + (globalRtDivState == null ? "null" : globalRtDivState.size()) + " }";
  }
}
