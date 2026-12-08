package com.linkedin.davinci.kafka.consumer;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

import com.linkedin.davinci.blobtransfer.BlobTransferManager;
import com.linkedin.davinci.config.VeniceServerConfig;
import com.linkedin.davinci.config.VeniceStoreVersionConfig;
import com.linkedin.davinci.storage.StorageEngineMetadataService;
import com.linkedin.davinci.storage.StorageEngineRepository;
import com.linkedin.davinci.storage.StorageService;
import com.linkedin.davinci.storage.chunking.ChunkingUtils;
import com.linkedin.davinci.store.StoragePartitionConfig;
import com.linkedin.davinci.store.memory.InMemoryStorageEngine;
import com.linkedin.davinci.store.rocksdb.RocksDBServerConfig;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.utils.DataProviderUtils;
import com.linkedin.venice.utils.Utils;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import org.testng.annotations.Test;


public class BlobTransferIngestionHelperTest {
  private static final String STORE_NAME = "test_store";
  private static final int VERSION = 1;
  private static final String TOPIC = STORE_NAME + "_v" + VERSION;
  private static final int PARTITION = 3;
  private static final String BROKER = "broker-a:1234";

  /**
   * Stale Global RT DIV state is dropped only for versions where Global RT DIV is active; other versions (batch-only,
   * not enabled, Da Vinci) keep their metadata partition untouched.
   */
  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testStartBlobTransferDropsStaleLocalGlobalRtDivStateOnlyWhenEnabled(boolean globalRtDivEnabled) {
    InMemoryStorageEngine storageEngine = new InMemoryStorageEngine(TOPIC);
    storageEngine.addStoragePartitionIfAbsent(PARTITION);
    byte[] staleKey = getGlobalRtDivStorageKey(PARTITION);
    byte[] otherPartitionKey = getGlobalRtDivStorageKey(PARTITION + 1);
    byte[] value = new byte[] { 0, 0, 0, 1, 42 };
    storageEngine.putGlobalRtDivMetadata(staleKey, value);
    storageEngine.putGlobalRtDivMetadata(otherPartitionKey, value);

    VeniceServerConfig serverConfig = mock(VeniceServerConfig.class);
    doReturn(Utils.getUniqueTempPath("blobTransferHelper")).when(serverConfig).getRocksDBPath();
    doReturn(mock(RocksDBServerConfig.class)).when(serverConfig).getRocksDBServerConfig();
    BlobTransferManager blobTransferManager = mock(BlobTransferManager.class);
    doReturn(new CompletableFuture<>()).when(blobTransferManager).get(anyString(), anyInt(), anyInt(), any());
    VeniceStoreVersionConfig storeVersionConfig = mock(VeniceStoreVersionConfig.class);
    doReturn(TOPIC).when(storeVersionConfig).getStoreVersionName();
    StorageEngineRepository storageEngineRepository = mock(StorageEngineRepository.class);
    doReturn(storageEngine).when(storageEngineRepository).getLocalStorageEngine(TOPIC);
    StorageService storageService = mock(StorageService.class);
    doReturn(storageEngine).when(storageService)
        .openStoreForNewPartition(any(), anyInt(), any(), any(StoragePartitionConfig.class));

    new BlobTransferIngestionHelper(
        blobTransferManager,
        storageService,
        new StorageEngineMetadataService(
            storageEngineRepository,
            AvroProtocolDefinition.PARTITION_STATE.getSerializer()),
        serverConfig,
        null).startBlobTransferAsyncForPartition(
            PARTITION,
            mock(PartitionConsumptionState.class),
            storageEngine,
            STORE_NAME,
            VERSION,
            storeVersionConfig,
            TOPIC,
            globalRtDivEnabled);

    assertFalse(storageEngine.containsPartition(PARTITION));
    assertEquals(storageEngine.getGlobalRtDivMetadata(staleKey), globalRtDivEnabled ? null : value);
    assertEquals(storageEngine.getGlobalRtDivMetadata(otherPartitionKey), value);
  }

  private static byte[] getGlobalRtDivStorageKey(int partition) {
    return ChunkingUtils.KEY_WITH_CHUNKING_SUFFIX_SERIALIZER.serializeNonChunkedKey(
        LeaderFollowerStoreIngestionTask.getGlobalRtDivKeyName(partition, BROKER).getBytes(StandardCharsets.UTF_8));
  }
}
