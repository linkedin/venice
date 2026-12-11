package com.linkedin.davinci.blobtransfer;

import static com.linkedin.davinci.blobtransfer.BlobTransferUtils.BLOB_TRANSFER_COMPLETED;
import static com.linkedin.davinci.blobtransfer.BlobTransferUtils.BLOB_TRANSFER_STATUS;
import static com.linkedin.davinci.blobtransfer.BlobTransferUtils.BLOB_TRANSFER_TYPE;
import static com.linkedin.davinci.blobtransfer.BlobTransferUtils.BlobTransferType;
import static com.linkedin.venice.utils.TestUtils.DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.davinci.blobtransfer.client.MetadataAggregator;
import com.linkedin.davinci.blobtransfer.client.P2PFileTransferClientHandler;
import com.linkedin.davinci.blobtransfer.client.P2PMetadataTransferHandler;
import com.linkedin.davinci.notifier.VeniceNotifier;
import com.linkedin.davinci.stats.AggBlobTransferStats;
import com.linkedin.davinci.storage.StorageMetadataService;
import com.linkedin.venice.exceptions.VeniceBlobTransferIncompatibleSchemaException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.kafka.protocol.state.IncrementalPushReplicaStatus;
import com.linkedin.venice.kafka.protocol.state.PartitionState;
import com.linkedin.venice.offsets.OffsetRecord;
import com.linkedin.venice.pushmonitor.ExecutionStatus;
import com.linkedin.venice.serialization.avro.AvroProtocolDefinition;
import com.linkedin.venice.serialization.avro.InternalAvroSpecificSerializer;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.CharsetUtil;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;


public class TestP2PFileTransferClientHandler {
  EmbeddedChannel ch;
  Path baseDir;
  String TEST_STORE = "test_store";
  int TEST_VERSION = 1;
  int TEST_PARTITION = 0;
  CompletionStage<InputStream> inputStreamFuture;
  StorageMetadataService storageMetadataService;
  ExecutorService checksumValidationExecutorService;
  AggBlobTransferStats blobTransferStats;

  P2PFileTransferClientHandler clientFileHandler;
  P2PMetadataTransferHandler clientMetadataHandler;
  VeniceNotifier veniceNotifier;

  @BeforeMethod
  public void setUp() throws IOException {
    baseDir = Files.createTempDirectory("tmp");
    inputStreamFuture = new CompletableFuture<>();
    storageMetadataService = Mockito.mock(StorageMetadataService.class);
    blobTransferStats = Mockito.mock(AggBlobTransferStats.class);
    checksumValidationExecutorService = Executors.newSingleThreadExecutor();

    clientFileHandler = Mockito.spy(
        new P2PFileTransferClientHandler(
            baseDir.toString(),
            inputStreamFuture,
            TEST_STORE,
            TEST_VERSION,
            TEST_PARTITION,
            BlobTransferUtils.BlobTransferTableFormat.BLOCK_BASED_TABLE,
            blobTransferStats,
            checksumValidationExecutorService));

    veniceNotifier = Mockito.mock(VeniceNotifier.class);
    clientMetadataHandler = Mockito.spy(
        new P2PMetadataTransferHandler(
            storageMetadataService,
            baseDir.toString(),
            TEST_STORE,
            TEST_VERSION,
            TEST_PARTITION,
            BlobTransferUtils.BlobTransferTableFormat.BLOCK_BASED_TABLE,
            () -> veniceNotifier,
            false));
    Mockito.doNothing()
        .when(veniceNotifier)
        .startOfIncrementalPushReceived(Mockito.anyString(), Mockito.anyInt(), Mockito.any(), Mockito.anyString());
    Mockito.doNothing()
        .when(veniceNotifier)
        .endOfIncrementalPushReceived(Mockito.anyString(), Mockito.anyInt(), Mockito.any(), Mockito.anyString());

    Mockito.doNothing().when(clientMetadataHandler).updateStorePartitionMetadata(Mockito.any(), Mockito.any());

    ch = new EmbeddedChannel(new MetadataAggregator(1024 * 1024 * 100), clientFileHandler, clientMetadataHandler);
  }

  @AfterMethod
  public void tearDown() throws IOException {
    ch.close();
    Files.walk(baseDir).sorted(Comparator.reverseOrder()).forEach(path -> {
      try {
        Files.delete(path);
      } catch (IOException e) {
        e.printStackTrace();
      }
    });
  }

  @Test
  public void testFailToGetResponse() {
    DefaultHttpResponse response =
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.INTERNAL_SERVER_ERROR);
    ch.writeInbound(response);
    try {
      inputStreamFuture.toCompletableFuture().get(1, TimeUnit.MINUTES);
      Assert.fail("Expected exception not thrown");
    } catch (Exception e) {
      Assert.assertTrue(e.getCause() instanceof VeniceException);
      Assert.assertEquals(
          e.getCause().getMessage(),
          "Failed to fetch file from remote peer. Response: 500 Internal Server Error");
    }
  }

  @Test
  public void testFailToGetResponseForUnusualStatus() {
    // Non-standard status such as "999 Unknown" is never deliberately emitted by the blob server; it typically
    // means a malformed/torn response from a peer shutting down mid-transfer. It must still surface as a
    // VeniceException carrying the status, and exercises the diagnostic logging path added for this case.
    DefaultHttpResponse response =
        new DefaultHttpResponse(HttpVersion.HTTP_1_1, new HttpResponseStatus(999, "Unknown"));
    ch.writeInbound(response);
    try {
      inputStreamFuture.toCompletableFuture().get(1, TimeUnit.MINUTES);
      Assert.fail("Expected exception not thrown");
    } catch (Exception e) {
      Assert.assertTrue(e.getCause() instanceof VeniceException);
      Assert.assertEquals(e.getCause().getMessage(), "Failed to fetch file from remote peer. Response: 999 Unknown");
    }
  }

  @Test
  public void testInvalidResponseHeader() {
    DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    ch.writeInbound(response);
    try {
      inputStreamFuture.toCompletableFuture().get(1, TimeUnit.MINUTES);
      Assert.fail("Expected exception not thrown");
    } catch (Exception e) {
      Assert.assertTrue(e.getCause() instanceof VeniceException);
      Assert.assertEquals(e.getCause().getMessage(), "No file name specified in the response for test_store_v1-0");
    }
  }

  @Test
  public void testFileSizeMismatchTransfer() {
    // response
    DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response.headers().add("Content-Disposition", "filename=\"test_file.txt\"");
    response.headers().add("Content-Length", "5");
    response.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    // content 1
    // length 1
    HttpContent chunk1 = new DefaultLastHttpContent(Unpooled.copiedBuffer("0", CharsetUtil.UTF_8));

    ch.writeInbound(response);
    ch.writeInbound(chunk1);
    try {
      inputStreamFuture.toCompletableFuture().get(1, TimeUnit.MINUTES);
      Assert.fail("Expected exception not thrown");
    } catch (Exception e) {
      Assert.assertTrue(e.getCause() instanceof VeniceException);
      Assert.assertEquals(e.getCause().getMessage(), "File size mismatch for test_file.txt. Expected: 5, Actual: 1");
    }
  }

  @Test
  public void testFileChecksumMismatchTransfer() {
    // response
    DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response.headers().add("Content-Disposition", "filename=\"test_file.txt\"");
    response.headers().add("Content-Length", "5");
    response.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    // Intentionally not set the checksum

    // content 1
    // length 1
    HttpContent chunk1 = new DefaultLastHttpContent(Unpooled.copiedBuffer("12345", CharsetUtil.UTF_8));

    ch.writeInbound(response);
    ch.writeInbound(chunk1);

    // Write BLOB_TRANSFER_COMPLETED as exception is validated there.
    DefaultHttpResponse endOfTransfer = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    endOfTransfer.headers().add(BLOB_TRANSFER_STATUS, BLOB_TRANSFER_COMPLETED);
    ch.writeInbound(endOfTransfer);
    try {
      inputStreamFuture.toCompletableFuture().get(1, TimeUnit.MINUTES);
      Assert.fail("Expected exception not thrown");
    } catch (Exception e) {
      Assert.assertTrue(e.getCause() instanceof VeniceException);
      Assert.assertTrue(e.getCause().getMessage().contains("File checksum mismatch"));
    }
  }

  // Technically, it shouldn't happen as the response and content are supposed to arrive in order but just in case
  @Test
  public void testOutOfOrderResponseTransfer() {
    HttpContent chunk1 = new DefaultLastHttpContent(Unpooled.copiedBuffer("0", CharsetUtil.UTF_8));

    ch.writeInbound(chunk1);
    try {
      inputStreamFuture.toCompletableFuture().get(1, TimeUnit.MINUTES);
      Assert.fail("Expected exception not thrown");
    } catch (Exception e) {
      Assert.assertTrue(e.getCause() instanceof VeniceException);
      Assert.assertEquals(e.getCause().getMessage(), "No file opened to write for test_store_v1-0");
    }
  }

  @Test
  public void testSingleFileTransfer() throws ExecutionException, InterruptedException, IOException, TimeoutException {
    // response
    DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response.headers().add("Content-Disposition", "filename=\"test_file.txt\"");
    response.headers().add("Content-Length", "5");
    response.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    response.headers().add("Content-MD5", checksumGenerateHelper("12345"));

    // content 1
    HttpContent chunk = new DefaultLastHttpContent(Unpooled.copiedBuffer("12345", CharsetUtil.UTF_8));

    // End of a file transfer
    HttpContent endOfFile = LastHttpContent.EMPTY_LAST_CONTENT;

    // End of all file transfer
    DefaultHttpResponse endOfTransfer = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    endOfTransfer.headers().add(BLOB_TRANSFER_STATUS, BLOB_TRANSFER_COMPLETED);

    ch.writeInbound(response);
    ch.writeInbound(chunk);
    ch.writeInbound(endOfFile);
    ch.writeInbound(endOfTransfer);
    inputStreamFuture.toCompletableFuture().get(1, TimeUnit.MINUTES);

    // verify the content is written to the disk
    BlobTransferPayload payload = new BlobTransferPayload(
        baseDir.toString(),
        TEST_STORE,
        TEST_VERSION,
        TEST_PARTITION,
        BlobTransferUtils.BlobTransferTableFormat.BLOCK_BASED_TABLE);
    Path dest = Paths.get(payload.getPartitionDir());
    Assert.assertTrue(Files.exists(dest));
    Assert.assertTrue(Files.isDirectory(dest));
    Path file1 = dest.resolve("test_file.txt");
    Assert.assertTrue(Files.exists(file1));
    Assert.assertEquals(Files.size(file1), 5);

    // Verify the temp directory is cleaned up
    Path tempDir = Paths.get(payload.getTempPartitionDir());
    Assert.assertFalse(Files.exists(tempDir), "Temporary directory should be cleaned up after transfer.");
  }

  @Test
  public void testMultipleFilesTransfer()
      throws ExecutionException, InterruptedException, IOException, TimeoutException {
    // response 1
    DefaultHttpResponse response1 = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response1.headers().add("Content-Disposition", "filename=\"test_file1.txt\"");
    response1.headers().add("Content-Length", "5");
    response1.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    response1.headers().add("Content-MD5", checksumGenerateHelper("12345"));
    // response 2
    DefaultHttpResponse response2 = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response2.headers().add("Content-Disposition", "filename=\"test_file2.txt\"");
    response2.headers().add("Content-Length", "10");
    response2.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    response2.headers().add("Content-MD5", checksumGenerateHelper("6789013579"));

    // content
    HttpContent chunk1 = new DefaultLastHttpContent(Unpooled.copiedBuffer("12345", CharsetUtil.UTF_8));
    HttpContent chunk2 = new DefaultHttpContent(Unpooled.copiedBuffer("67890", CharsetUtil.UTF_8));
    HttpContent chunk3 = new DefaultLastHttpContent(Unpooled.copiedBuffer("13579", CharsetUtil.UTF_8));

    // End of all file transfer
    DefaultHttpResponse endOfTransfer = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    endOfTransfer.headers().add(BLOB_TRANSFER_STATUS, BLOB_TRANSFER_COMPLETED);

    ch.writeInbound(response1);
    ch.writeInbound(chunk1);
    ch.writeInbound(response2);
    ch.writeInbound(chunk2);
    ch.writeInbound(chunk3);
    ch.writeInbound(endOfTransfer);
    inputStreamFuture.toCompletableFuture().get(1, TimeUnit.MINUTES);

    // verify the content is written to the disk
    BlobTransferPayload payload = new BlobTransferPayload(
        baseDir.toString(),
        TEST_STORE,
        TEST_VERSION,
        TEST_PARTITION,
        BlobTransferUtils.BlobTransferTableFormat.BLOCK_BASED_TABLE);
    Path dest = Paths.get(payload.getPartitionDir());
    Assert.assertTrue(Files.exists(dest));
    Assert.assertTrue(Files.isDirectory(dest));
    Path file1 = dest.resolve("test_file1.txt");
    Assert.assertTrue(Files.exists(file1));
    Assert.assertEquals(Files.size(file1), 5);
    Path file2 = dest.resolve("test_file2.txt");
    Assert.assertTrue(Files.exists(file2));
    Assert.assertEquals(Files.size(file2), 10);
  }

  @Test
  public void testSingleMetadataTransfer()
      throws JsonProcessingException, ExecutionException, InterruptedException, TimeoutException {
    BlobTransferPartitionMetadata expectedMetadata = new BlobTransferPartitionMetadata();
    expectedMetadata.setTopicName(TEST_STORE + "_v" + TEST_VERSION);
    expectedMetadata.setPartitionId(TEST_PARTITION);
    InternalAvroSpecificSerializer<PartitionState> partitionStateSerializer =
        AvroProtocolDefinition.PARTITION_STATE.getSerializer();
    OffsetRecord offsetRecord = new OffsetRecord(partitionStateSerializer, DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING);
    offsetRecord.setOffsetLag(1000L);
    Map<String, IncrementalPushReplicaStatus> incrementalPushInfo = new HashMap<>();
    incrementalPushInfo.put(
        "pushJobVersion1",
        new IncrementalPushReplicaStatus(ExecutionStatus.END_OF_INCREMENTAL_PUSH_RECEIVED.getValue(), 1000L));
    incrementalPushInfo.put(
        "pushJobVersion2",
        new IncrementalPushReplicaStatus(ExecutionStatus.START_OF_INCREMENTAL_PUSH_RECEIVED.getValue(), 2000L));
    offsetRecord.setTrackingIncrementalPushStatus(incrementalPushInfo);

    expectedMetadata.setOffsetRecord(ByteBuffer.wrap(offsetRecord.toBytes()));

    ObjectMapper objectMapper = new ObjectMapper();
    String metadataJson = objectMapper.writeValueAsString(expectedMetadata);
    byte[] metadataBytes = metadataJson.getBytes(CharsetUtil.UTF_8);

    FullHttpResponse metadataResponse = new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1,
        HttpResponseStatus.OK,
        Unpooled.copiedBuffer(metadataJson, CharsetUtil.UTF_8));
    metadataResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, metadataBytes.length);
    metadataResponse.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
    metadataResponse.headers().set(BLOB_TRANSFER_TYPE, BlobTransferType.METADATA);

    DefaultHttpResponse endOfTransfer = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    endOfTransfer.headers().add(BLOB_TRANSFER_STATUS, BLOB_TRANSFER_COMPLETED);

    // Simulate inbound data for the metadata response
    ch.writeInbound(metadataResponse);
    ch.writeInbound(endOfTransfer);

    // Ensure the future is completed
    inputStreamFuture.toCompletableFuture().get(1, TimeUnit.MINUTES);

    // Verify that the metadata was correctly parsed and handled
    BlobTransferPartitionMetadata actualMetadata = clientMetadataHandler.getMetadata();
    Assert.assertNotNull(actualMetadata);
    Assert.assertEquals(actualMetadata.getTopicName(), expectedMetadata.getTopicName());
    Assert.assertEquals(actualMetadata.getPartitionId(), expectedMetadata.getPartitionId());
    Assert.assertEquals(actualMetadata.getOffsetRecord(), expectedMetadata.getOffsetRecord());
    Assert.assertTrue(inputStreamFuture.toCompletableFuture().isDone());
  }

  @Test
  public void testMetadataUpdateDeferredUntilSnapshotInstalledAndFailureFailsTransfer() throws JsonProcessingException {
    VeniceException metadataFailure = new VeniceException("metadata update failed");
    Mockito.doThrow(metadataFailure)
        .when(clientMetadataHandler)
        .updateStorePartitionMetadata(Mockito.any(), Mockito.any());

    ch.writeInbound(metadataResponse(TEST_PARTITION));
    // Metadata must not be published before END_OF_TRANSFER validates checksums and installs the snapshot directory.
    Mockito.verify(clientMetadataHandler, Mockito.never()).updateStorePartitionMetadata(Mockito.any(), Mockito.any());

    DefaultHttpResponse endOfTransfer = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    endOfTransfer.headers().add(BLOB_TRANSFER_STATUS, BLOB_TRANSFER_COMPLETED);
    ch.writeInbound(endOfTransfer);

    CompletableFuture<InputStream> future = inputStreamFuture.toCompletableFuture();
    Assert.assertTrue(future.isCompletedExceptionally(), "a metadata failure must fail the transfer");
    ExecutionException e = Assert.expectThrows(ExecutionException.class, future::get);
    Assert.assertSame(e.getCause(), metadataFailure);
    Assert.assertFalse(ch.isOpen(), "channel must close after finalizing fails");
  }

  @Test
  public void testMetadataNotAppliedWhenChecksumValidationFails() throws JsonProcessingException {
    DefaultHttpResponse fileResponse = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    fileResponse.headers().add("Content-Disposition", "filename=\"bad_file.txt\"");
    fileResponse.headers().add("Content-Length", "5");
    fileResponse.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    fileResponse.headers().add("Content-MD5", "wrong_checksum");
    ch.writeInbound(fileResponse);
    ch.writeInbound(new DefaultLastHttpContent(Unpooled.copiedBuffer("12345", CharsetUtil.UTF_8)));
    ch.writeInbound(metadataResponse(TEST_PARTITION));

    DefaultHttpResponse endOfTransfer = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    endOfTransfer.headers().add(BLOB_TRANSFER_STATUS, BLOB_TRANSFER_COMPLETED);
    ch.writeInbound(endOfTransfer);

    Assert.assertTrue(inputStreamFuture.toCompletableFuture().isCompletedExceptionally());
    Mockito.verify(clientMetadataHandler, Mockito.never()).updateStorePartitionMetadata(Mockito.any(), Mockito.any());
  }

  @Test
  public void testMetadataForAnotherReplicaIsRejectedBeforeAnyUpdate() throws JsonProcessingException {
    ch.writeInbound(metadataResponse(TEST_PARTITION + 1));

    Assert.assertTrue(inputStreamFuture.toCompletableFuture().isCompletedExceptionally());
    Mockito.verify(clientMetadataHandler, Mockito.never()).updateStorePartitionMetadata(Mockito.any(), Mockito.any());
  }

  private FullHttpResponse metadataResponse(int partitionId) throws JsonProcessingException {
    BlobTransferPartitionMetadata metadata = new BlobTransferPartitionMetadata();
    metadata.setTopicName(TEST_STORE + "_v" + TEST_VERSION);
    metadata.setPartitionId(partitionId);
    metadata.setOffsetRecord(
        ByteBuffer.wrap(
            new OffsetRecord(
                AvroProtocolDefinition.PARTITION_STATE.getSerializer(),
                DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING).toBytes()));
    byte[] metadataBytes = new ObjectMapper().writeValueAsBytes(metadata);
    FullHttpResponse response =
        new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.wrappedBuffer(metadataBytes));
    response.headers().set(HttpHeaderNames.CONTENT_LENGTH, metadataBytes.length);
    response.headers().set(BLOB_TRANSFER_TYPE, BlobTransferType.METADATA);
    return response;
  }

  @Test
  public void testMultipleFilesAndOneMetadataTransfer()
      throws ExecutionException, InterruptedException, IOException, TimeoutException {
    // Transfer of two files
    // File 1 response
    DefaultHttpResponse response1 = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response1.headers().add("Content-Disposition", "filename=\"test_file1.txt\"");
    response1.headers().add("Content-Length", "5");
    response1.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    response1.headers().add("Content-MD5", checksumGenerateHelper("12345"));

    // File 2 response
    DefaultHttpResponse response2 = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response2.headers().add("Content-Disposition", "filename=\"test_file2.txt\"");
    response2.headers().add("Content-Length", "10");
    response2.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    response2.headers().add("Content-MD5", checksumGenerateHelper("6789013579"));

    // File content chunks
    HttpContent chunk1 = new DefaultLastHttpContent(Unpooled.copiedBuffer("12345", CharsetUtil.UTF_8));
    HttpContent chunk2 = new DefaultHttpContent(Unpooled.copiedBuffer("67890", CharsetUtil.UTF_8));
    HttpContent chunk3 = new DefaultLastHttpContent(Unpooled.copiedBuffer("13579", CharsetUtil.UTF_8));

    // Simulate inbound data for file transfer
    ch.writeInbound(response1);
    ch.writeInbound(chunk1);
    ch.writeInbound(response2);
    ch.writeInbound(chunk2);
    ch.writeInbound(chunk3);

    // Transfer metadata
    // Prepare metadata
    BlobTransferPartitionMetadata expectMetadata = new BlobTransferPartitionMetadata();
    expectMetadata.setTopicName(TEST_STORE + "_v" + TEST_VERSION);
    expectMetadata.setPartitionId(TEST_PARTITION);
    InternalAvroSpecificSerializer<PartitionState> partitionStateSerializer =
        AvroProtocolDefinition.PARTITION_STATE.getSerializer();
    OffsetRecord offsetRecord = new OffsetRecord(partitionStateSerializer, DEFAULT_PUBSUB_CONTEXT_FOR_UNIT_TESTING);
    offsetRecord.setOffsetLag(1000L);
    expectMetadata.setOffsetRecord(ByteBuffer.wrap(offsetRecord.toBytes()));

    // Serialize metadata to JSON
    ObjectMapper objectMapper = new ObjectMapper();
    String metadataJson = objectMapper.writeValueAsString(expectMetadata);
    byte[] metadataBytes = metadataJson.getBytes(CharsetUtil.UTF_8);
    // Metadata HTTP response
    FullHttpResponse metadataResponse = new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1,
        HttpResponseStatus.OK,
        Unpooled.copiedBuffer(metadataJson, CharsetUtil.UTF_8));
    metadataResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, metadataBytes.length);
    metadataResponse.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
    metadataResponse.headers().set(BLOB_TRANSFER_TYPE, BlobTransferType.METADATA);

    // Simulate inbound data for the metadata transfer
    ch.writeInbound(metadataResponse);

    // End of metadata transfer
    DefaultHttpResponse endOfMetadataTransfer =
        new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    endOfMetadataTransfer.headers().add(BLOB_TRANSFER_STATUS, BLOB_TRANSFER_COMPLETED);
    ch.writeInbound(endOfMetadataTransfer);

    // Ensure the future is completed
    inputStreamFuture.toCompletableFuture().get(1, TimeUnit.MINUTES);

    // Verify the files are written to disk
    BlobTransferPayload payload = new BlobTransferPayload(
        baseDir.toString(),
        TEST_STORE,
        TEST_VERSION,
        TEST_PARTITION,
        BlobTransferUtils.BlobTransferTableFormat.BLOCK_BASED_TABLE);
    Path dest = Paths.get(payload.getPartitionDir());
    Assert.assertTrue(Files.exists(dest));
    Assert.assertTrue(Files.isDirectory(dest));

    // Verify file 1
    Path file1 = dest.resolve("test_file1.txt");
    Assert.assertTrue(Files.exists(file1));
    Assert.assertEquals(Files.size(file1), 5);

    // Verify file 2
    Path file2 = dest.resolve("test_file2.txt");
    Assert.assertTrue(Files.exists(file2));
    Assert.assertEquals(Files.size(file2), 10);

    // Verify the metadata was correctly parsed and handled
    BlobTransferPartitionMetadata actualMetadata = clientMetadataHandler.getMetadata();
    Assert.assertNotNull(actualMetadata);
    Assert.assertEquals(actualMetadata.getTopicName(), expectMetadata.getTopicName());
    Assert.assertEquals(actualMetadata.getPartitionId(), expectMetadata.getPartitionId());
    Assert.assertEquals(actualMetadata.getOffsetRecord(), expectMetadata.getOffsetRecord());

    // Verify the temp directory is cleaned up
    Path tempDir = Paths.get(payload.getTempPartitionDir());
    Assert.assertFalse(Files.exists(tempDir), "Temporary directory should be cleaned up after transfer.");

    // Ensure the future is completed
    Assert.assertTrue(inputStreamFuture.toCompletableFuture().isDone());
  }

  @Test
  public void testChannelInactiveBeforeTransferComplete() throws IOException {
    // Prepare, response is not complete yet.
    DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response.headers().add("Content-Disposition", "filename=\"test_file.txt\"");
    response.headers().add("Content-Length", "5");
    response.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    response.headers().add("Content-MD5", checksumGenerateHelper("12345"));

    ch.writeInbound(response);
    // Simulate server graceful shutdown by closing channel
    ch.close();

    // Verification
    try {
      inputStreamFuture.toCompletableFuture().get(1, TimeUnit.SECONDS);
      Assert.fail("Expected exception not thrown");
    } catch (Exception e) {
      Assert.assertTrue(e.getCause() instanceof VeniceException);
      Assert.assertTrue(e.getCause().getMessage().contains("might due to server graceful shutdown"));
      Assert.assertTrue(e.getCause().getMessage().contains("test_store_v1-0"));
    }
  }

  @Test
  public void testReaderIdleEventBeforeTransferComplete() throws IOException {
    // Prepare a non complete response
    DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
    response.headers().add("Content-Disposition", "filename=\"test_file.txt\"");
    response.headers().add("Content-Length", "5");
    response.headers().add(BLOB_TRANSFER_TYPE, BlobTransferType.FILE);
    response.headers().add("Content-MD5", checksumGenerateHelper("12345"));

    ch.writeInbound(response);
    // Simulate READER_IDLE timeout event
    IdleStateEvent idleEvent = IdleStateEvent.READER_IDLE_STATE_EVENT;
    ch.pipeline().fireUserEventTriggered(idleEvent);

    // Assert: Future should complete exceptionally
    try {
      inputStreamFuture.toCompletableFuture().get(1, TimeUnit.SECONDS);
      Assert.fail("Expected exception not thrown");
    } catch (Exception e) {
      Assert.assertTrue(e.getCause() instanceof VeniceException);
      Assert.assertTrue(
          e.getCause()
              .getMessage()
              .contains("Channel idle before completing transfer, might due to server unexpected abrupt termination."));
      Assert.assertTrue(e.getCause().getMessage().contains("test_store_v1-0"));
      Assert.assertTrue(e.getCause().getMessage().contains("channel active:"));
    }
  }

  /**
   * Server pre-empted the file transfer with a 412 PRECONDITION_FAILED (the
   * request-side schema-version check fired before any file work). Client must
   * fail the transfer future with the typed exception.
   */
  @Test
  public void testServerSchemaMismatchRejectionThrowsTypedException() {
    String body = "Blob transfer schema version mismatch (synthetic for test)";
    FullHttpResponse rejection = new DefaultFullHttpResponse(
        HttpVersion.HTTP_1_1,
        HttpResponseStatus.PRECONDITION_FAILED,
        Unpooled.copiedBuffer(body, CharsetUtil.UTF_8));
    rejection.headers().set(HttpHeaderNames.CONTENT_LENGTH, body.getBytes(CharsetUtil.UTF_8).length);

    ch.writeInbound(rejection);

    try {
      inputStreamFuture.toCompletableFuture().get(1, TimeUnit.SECONDS);
      Assert.fail("Expected exception not thrown");
    } catch (Exception e) {
      Assert.assertTrue(
          e.getCause() instanceof VeniceBlobTransferIncompatibleSchemaException,
          "Expected VeniceBlobTransferIncompatibleSchemaException, got: " + e.getCause());
      VeniceBlobTransferIncompatibleSchemaException ex = (VeniceBlobTransferIncompatibleSchemaException) e.getCause();
      Assert.assertNotNull(ex.getPeerHost());
    }
  }

  /**
   * Generate checksum via string content
   */
  private String checksumGenerateHelper(String content) throws IOException {
    Path tempFile = baseDir.resolve("temporaryFile.txt");
    Files.write(tempFile.toAbsolutePath(), content.getBytes());
    String checksum = BlobTransferUtils.generateFileChecksum(tempFile);
    Files.delete(tempFile);
    return checksum;
  }
}
