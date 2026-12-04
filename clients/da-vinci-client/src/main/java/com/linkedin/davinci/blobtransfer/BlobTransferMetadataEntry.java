package com.linkedin.davinci.blobtransfer;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.nio.ByteBuffer;


/**
 * A raw metadata-partition key/value pair carried in {@link BlobTransferPartitionMetadata}.
 */
public class BlobTransferMetadataEntry {
  public ByteBuffer key;
  public ByteBuffer value;

  public BlobTransferMetadataEntry() {
  }

  public BlobTransferMetadataEntry(@JsonProperty("key") ByteBuffer key, @JsonProperty("value") ByteBuffer value) {
    this.key = key;
    this.value = value;
  }

  public ByteBuffer getKey() {
    return key;
  }

  public void setKey(ByteBuffer key) {
    this.key = key;
  }

  public ByteBuffer getValue() {
    return value;
  }

  public void setValue(ByteBuffer value) {
    this.value = value;
  }
}
