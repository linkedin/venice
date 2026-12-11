package com.linkedin.davinci.storage;

import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.kafka.protocol.state.StoreVersionState;
import com.linkedin.venice.offsets.OffsetManager;
import java.nio.ByteBuffer;
import java.util.function.BiConsumer;
import java.util.function.Function;


/**
 * This is a superset of the OffsetManager APIs, which also provide functions for storing store-version level state.
 */
public interface StorageMetadataService extends OffsetManager {
  StoreVersionState computeStoreVersionState(
      String topicName,
      Function<StoreVersionState, StoreVersionState> mapFunction) throws VeniceException;

  /**
   * This will clear all metadata, including store-version state and partition states, tied to {@param topicName}.
   *
   * @param topicName to be cleared
   */
  void clearStoreVersionState(String topicName);

  /**
   * Gets the currently-persisted {@link StoreVersionState} for this topic.
   *
   * @param topicName  kafka topic to which the consumer thread is registered to.
   * @return an instance of {@link StoreVersionState} corresponding to this topic, or null if there isn't any.
   */
  StoreVersionState getStoreVersionState(String topicName) throws VeniceException;

  /**
   * Persists a raw Global RT DIV record into the metadata partition of {@param topicName}.
   */
  default void putGlobalRtDivMetadata(String topicName, byte[] keyBytes, byte[] valueWithHeader) {
    throw new UnsupportedOperationException("Global RT DIV metadata is not supported by " + getClass().getName());
  }

  /**
   * Passes every raw Global RT DIV record whose key starts with {@param keyPrefix} in the metadata partition of
   * {@param topicName} to {@param consumer}.
   */
  default void forEachGlobalRtDivMetadata(String topicName, byte[] keyPrefix, BiConsumer<byte[], byte[]> consumer) {
    throw new UnsupportedOperationException("Global RT DIV metadata is not supported by " + getClass().getName());
  }

  /**
   * Deletes the raw Global RT DIV record stored under {@param keyBytes} in the metadata partition of {@param topicName}.
   */
  default void deleteGlobalRtDivMetadata(String topicName, byte[] keyBytes) {
    throw new UnsupportedOperationException("Global RT DIV metadata is not supported by " + getClass().getName());
  }

  /**
   * Tailored function for retrieving version's compression dictionary.
   */
  default ByteBuffer getStoreVersionCompressionDictionary(String topicName) {
    StoreVersionState svs = getStoreVersionState(topicName);
    return svs == null ? null : svs.compressionDictionary;
  }
}
