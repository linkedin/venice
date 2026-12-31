package com.linkedin.venice.stats.dimensions;

import static com.linkedin.venice.stats.VeniceOpenTelemetryMetricNamingFormat.SNAKE_CASE;
import static org.testng.Assert.assertEquals;

import com.linkedin.venice.stats.VeniceOpenTelemetryMetricNamingFormat;
import org.testng.annotations.Test;


public class VeniceMetricsDimensionsTest {
  @Test
  public void testGetDimensionNameInSnakeCase() {
    VeniceOpenTelemetryMetricNamingFormat format = SNAKE_CASE;
    for (VeniceMetricsDimensions dimension: VeniceMetricsDimensions.values()) {
      switch (dimension) {
        case VENICE_STORE_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.store.name");
          break;
        case VENICE_CLUSTER_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.cluster.name");
          break;
        case VENICE_REQUEST_METHOD:
          assertEquals(dimension.getDimensionName(format), "venice.request.method");
          break;
        case HTTP_RESPONSE_STATUS_CODE:
          assertEquals(dimension.getDimensionName(format), "http.response.status_code");
          break;
        case HTTP_RESPONSE_STATUS_CODE_CATEGORY:
          assertEquals(dimension.getDimensionName(format), "http.response.status_code_category");
          break;
        case VENICE_CONTROLLER_ENDPOINT:
          assertEquals(dimension.getDimensionName(format), "venice.controller.endpoint");
          break;
        case VENICE_RESPONSE_STATUS_CODE_CATEGORY:
          assertEquals(dimension.getDimensionName(format), "venice.response.status_code_category");
          break;
        case VENICE_BLOB_TRANSFER_SENDER_SOURCE:
          assertEquals(dimension.getDimensionName(format), "venice.blob_transfer.sender_source");
          break;
        case VENICE_BLOB_TRANSFER_FALLBACK_REASON:
          assertEquals(dimension.getDimensionName(format), "venice.blob_transfer.fallback_reason");
          break;
        case VENICE_REQUEST_RETRY_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.request.retry_type");
          break;
        case VENICE_REQUEST_RETRY_ABORT_REASON:
          assertEquals(dimension.getDimensionName(format), "venice.request.retry_abort_reason");
          break;
        case VENICE_MESSAGE_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.message.type");
          break;
        case VENICE_STREAM_PROGRESS:
          assertEquals(dimension.getDimensionName(format), "venice.stream.progress");
          break;
        case STORE_REPUSH_TRIGGER_SOURCE:
          assertEquals(dimension.getDimensionName(format), "store.repush.trigger.source");
          break;
        case VENICE_ROUTE_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.route.name");
          break;
        case VENICE_REQUEST_REJECTION_REASON:
          assertEquals(dimension.getDimensionName(format), "venice.request.rejection_reason");
          break;
        case VENICE_REQUEST_FANOUT_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.request.fanout_type");
          break;
        case VENICE_INSTANCE_ERROR_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.instance.error_type");
          break;
        case VENICE_HOST_UNHEALTHY_REASON:
          assertEquals(dimension.getDimensionName(format), "venice.host.unhealthy_reason");
          break;
        case VENICE_HELIX_GROUP_ID:
          assertEquals(dimension.getDimensionName(format), "venice.helix_group.id");
          break;
        case VENICE_REGION_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.region.name");
          break;
        case VENICE_VERSION_ROLE:
          assertEquals(dimension.getDimensionName(format), "venice.version.role");
          break;
        case VENICE_REPLICA_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.replica.type");
          break;
        case VENICE_REPLICA_STATE:
          assertEquals(dimension.getDimensionName(format), "venice.replica.state");
          break;
        case VENICE_DCR_EVENT:
          assertEquals(dimension.getDimensionName(format), "venice.dcr.event");
          break;
        case VENICE_REGION_LOCALITY:
          assertEquals(dimension.getDimensionName(format), "venice.region.locality");
          break;
        case VENICE_SOURCE_REGION:
          assertEquals(dimension.getDimensionName(format), "venice.source.region");
          break;
        case VENICE_DESTINATION_REGION:
          assertEquals(dimension.getDimensionName(format), "venice.destination.region");
          break;
        case VENICE_INGESTION_SOURCE_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "venice.ingestion.source.component");
          break;
        case VENICE_INGESTION_DESTINATION_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "venice.ingestion.destination.component");
          break;
        case VENICE_PUSH_JOB_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.push_job.type");
          break;
        case VENICE_PUSH_JOB_SOURCE:
          assertEquals(dimension.getDimensionName(format), "venice.push_job.source");
          break;
        case VENICE_PUSH_JOB_STATUS:
          assertEquals(dimension.getDimensionName(format), "venice.push_job.status");
          break;
        case VENICE_PUSH_JOB_DURATION_BUCKET:
          assertEquals(dimension.getDimensionName(format), "venice.push_job.duration_bucket");
          break;
        case VENICE_PUSH_JOB_EXECUTION_STATE:
          assertEquals(dimension.getDimensionName(format), "venice.push_job.execution_state");
          break;
        case VENICE_PUSH_JOB_DATA_WRITER_SINK:
          assertEquals(dimension.getDimensionName(format), "venice.push_job.data_writer.sink");
          break;
        case VENICE_SYSTEM_STORE_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.system_store.type");
          break;
        case VENICE_ADMIN_MESSAGE_PROCESSING_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "venice.admin_message.processing.component");
          break;
        case VENICE_ADMIN_MESSAGE_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.admin_message.type");
          break;
        case VENICE_THREAD_POOL_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.thread_pool.name");
          break;
        case VENICE_DCR_OPERATION:
          assertEquals(dimension.getDimensionName(format), "venice.dcr.operation");
          break;
        case VENICE_PARTIAL_UPDATE_OPERATION_PHASE:
          assertEquals(dimension.getDimensionName(format), "venice.partial_update.operation_phase");
          break;
        case VENICE_RECORD_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.record.type");
          break;
        case VENICE_INGESTION_FAILURE_REASON:
          assertEquals(dimension.getDimensionName(format), "venice.ingestion.failure.reason");
          break;
        case VENICE_CHUNKING_STATUS:
          assertEquals(dimension.getDimensionName(format), "venice.chunking.status");
          break;
        case VENICE_READ_COMPUTE_OPERATION_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.read_compute.operation_type");
          break;
        case VENICE_ADAPTIVE_THROTTLER_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.adaptive_throttler.type");
          break;
        case VENICE_HEARTBEAT_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "venice.heartbeat.component");
          break;
        case VENICE_CONSUMER_POOL_ACTION:
          assertEquals(dimension.getDimensionName(format), "venice.consumer_pool.action");
          break;
        case VENICE_CONSUMER_POOL_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.consumer_pool.type");
          break;
        case VENICE_DIV_RESULT:
          assertEquals(dimension.getDimensionName(format), "venice.div.result");
          break;
        case VENICE_DIV_SEVERITY:
          assertEquals(dimension.getDimensionName(format), "venice.div.severity");
          break;
        case VENICE_QUOTA_REQUEST_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "venice.quota.request.outcome");
          break;
        case VENICE_CONNECTION_SOURCE:
          assertEquals(dimension.getDimensionName(format), "venice.connection.source");
          break;
        case VENICE_DRAINER_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.drainer.type");
          break;
        case VENICE_REQUEST_KEY_COUNT_BUCKET:
          assertEquals(dimension.getDimensionName(format), "venice.request.key_count_bucket");
          break;
        case VENICE_METRIC_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.metric.name");
          break;
        case VENICE_SERVER_LOAD_REQUEST_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "venice.server.load_controller.request_outcome");
          break;
        case VENICE_ROCKSDB_LEVEL:
          assertEquals(dimension.getDimensionName(format), "venice.rocksdb.level");
          break;
        case VENICE_ROCKSDB_BLOCK_CACHE_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "venice.rocksdb.block_cache_component");
          break;
        case VENICE_OPERATION_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "venice.operation.outcome");
          break;
        case VENICE_HELIX_FROM_STATE:
          assertEquals(dimension.getDimensionName(format), "venice.helix.from_state");
          break;
        case VENICE_HELIX_TO_STATE:
          assertEquals(dimension.getDimensionName(format), "venice.helix.to_state");
          break;
        case VENICE_HELIX_STATE:
          assertEquals(dimension.getDimensionName(format), "venice.helix.state");
          break;
        case VENICE_RECORD_TRANSFORMER_OPERATION:
          assertEquals(dimension.getDimensionName(format), "venice.record_transformer.operation");
          break;
        case VENICE_STORE_WRITE_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.store.write_type");
          break;
        case VENICE_REPLICATION_MODE:
          assertEquals(dimension.getDimensionName(format), "venice.replication.mode");
          break;
        case VENICE_GLOBAL_RT_DIV_ERROR_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.global_rt_div.error.type");
          break;
        case VENICE_GLOBAL_RT_DIV_LOAD_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "venice.global_rt_div.load.outcome");
          break;
        default:
          throw new IllegalArgumentException("Unknown dimension: " + dimension);
      }
    }
  }

  @Test
  public void testGetDimensionNameInCamelCase() {
    VeniceOpenTelemetryMetricNamingFormat format = VeniceOpenTelemetryMetricNamingFormat.CAMEL_CASE;
    for (VeniceMetricsDimensions dimension: VeniceMetricsDimensions.values()) {
      switch (dimension) {
        case VENICE_STORE_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.store.name");
          break;
        case VENICE_CLUSTER_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.cluster.name");
          break;
        case VENICE_REQUEST_METHOD:
          assertEquals(dimension.getDimensionName(format), "venice.request.method");
          break;
        case HTTP_RESPONSE_STATUS_CODE:
          assertEquals(dimension.getDimensionName(format), "http.response.statusCode");
          break;
        case HTTP_RESPONSE_STATUS_CODE_CATEGORY:
          assertEquals(dimension.getDimensionName(format), "http.response.statusCodeCategory");
          break;
        case VENICE_CONTROLLER_ENDPOINT:
          assertEquals(dimension.getDimensionName(format), "venice.controller.endpoint");
          break;
        case VENICE_RESPONSE_STATUS_CODE_CATEGORY:
          assertEquals(dimension.getDimensionName(format), "venice.response.statusCodeCategory");
          break;
        case VENICE_BLOB_TRANSFER_SENDER_SOURCE:
          assertEquals(dimension.getDimensionName(format), "venice.blobTransfer.senderSource");
          break;
        case VENICE_BLOB_TRANSFER_FALLBACK_REASON:
          assertEquals(dimension.getDimensionName(format), "venice.blobTransfer.fallbackReason");
          break;
        case VENICE_REQUEST_RETRY_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.request.retryType");
          break;
        case VENICE_REQUEST_RETRY_ABORT_REASON:
          assertEquals(dimension.getDimensionName(format), "venice.request.retryAbortReason");
          break;
        case VENICE_MESSAGE_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.message.type");
          break;
        case VENICE_STREAM_PROGRESS:
          assertEquals(dimension.getDimensionName(format), "venice.stream.progress");
          break;
        case STORE_REPUSH_TRIGGER_SOURCE:
          assertEquals(dimension.getDimensionName(format), "store.repush.trigger.source");
          break;
        case VENICE_ROUTE_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.route.name");
          break;
        case VENICE_REQUEST_REJECTION_REASON:
          assertEquals(dimension.getDimensionName(format), "venice.request.rejectionReason");
          break;
        case VENICE_REQUEST_FANOUT_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.request.fanoutType");
          break;
        case VENICE_INSTANCE_ERROR_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.instance.errorType");
          break;
        case VENICE_HOST_UNHEALTHY_REASON:
          assertEquals(dimension.getDimensionName(format), "venice.host.unhealthyReason");
          break;
        case VENICE_HELIX_GROUP_ID:
          assertEquals(dimension.getDimensionName(format), "venice.helixGroup.id");
          break;
        case VENICE_REGION_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.region.name");
          break;
        case VENICE_VERSION_ROLE:
          assertEquals(dimension.getDimensionName(format), "venice.version.role");
          break;
        case VENICE_REPLICA_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.replica.type");
          break;
        case VENICE_REPLICA_STATE:
          assertEquals(dimension.getDimensionName(format), "venice.replica.state");
          break;
        case VENICE_DCR_EVENT:
          assertEquals(dimension.getDimensionName(format), "venice.dcr.event");
          break;
        case VENICE_REGION_LOCALITY:
          assertEquals(dimension.getDimensionName(format), "venice.region.locality");
          break;
        case VENICE_SOURCE_REGION:
          assertEquals(dimension.getDimensionName(format), "venice.source.region");
          break;
        case VENICE_DESTINATION_REGION:
          assertEquals(dimension.getDimensionName(format), "venice.destination.region");
          break;
        case VENICE_INGESTION_SOURCE_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "venice.ingestion.source.component");
          break;
        case VENICE_INGESTION_DESTINATION_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "venice.ingestion.destination.component");
          break;
        case VENICE_PUSH_JOB_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.pushJob.type");
          break;
        case VENICE_PUSH_JOB_SOURCE:
          assertEquals(dimension.getDimensionName(format), "venice.pushJob.source");
          break;
        case VENICE_PUSH_JOB_STATUS:
          assertEquals(dimension.getDimensionName(format), "venice.pushJob.status");
          break;
        case VENICE_PUSH_JOB_DURATION_BUCKET:
          assertEquals(dimension.getDimensionName(format), "venice.pushJob.durationBucket");
          break;
        case VENICE_PUSH_JOB_EXECUTION_STATE:
          assertEquals(dimension.getDimensionName(format), "venice.pushJob.executionState");
          break;
        case VENICE_PUSH_JOB_DATA_WRITER_SINK:
          assertEquals(dimension.getDimensionName(format), "venice.pushJob.dataWriter.sink");
          break;
        case VENICE_SYSTEM_STORE_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.systemStore.type");
          break;
        case VENICE_ADMIN_MESSAGE_PROCESSING_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "venice.adminMessage.processing.component");
          break;
        case VENICE_ADMIN_MESSAGE_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.adminMessage.type");
          break;
        case VENICE_THREAD_POOL_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.threadPool.name");
          break;
        case VENICE_DCR_OPERATION:
          assertEquals(dimension.getDimensionName(format), "venice.dcr.operation");
          break;
        case VENICE_PARTIAL_UPDATE_OPERATION_PHASE:
          assertEquals(dimension.getDimensionName(format), "venice.partialUpdate.operationPhase");
          break;
        case VENICE_RECORD_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.record.type");
          break;
        case VENICE_INGESTION_FAILURE_REASON:
          assertEquals(dimension.getDimensionName(format), "venice.ingestion.failure.reason");
          break;
        case VENICE_CHUNKING_STATUS:
          assertEquals(dimension.getDimensionName(format), "venice.chunking.status");
          break;
        case VENICE_READ_COMPUTE_OPERATION_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.readCompute.operationType");
          break;
        case VENICE_ADAPTIVE_THROTTLER_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.adaptiveThrottler.type");
          break;
        case VENICE_HEARTBEAT_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "venice.heartbeat.component");
          break;
        case VENICE_CONSUMER_POOL_ACTION:
          assertEquals(dimension.getDimensionName(format), "venice.consumerPool.action");
          break;
        case VENICE_CONSUMER_POOL_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.consumerPool.type");
          break;
        case VENICE_DIV_RESULT:
          assertEquals(dimension.getDimensionName(format), "venice.div.result");
          break;
        case VENICE_DIV_SEVERITY:
          assertEquals(dimension.getDimensionName(format), "venice.div.severity");
          break;
        case VENICE_QUOTA_REQUEST_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "venice.quota.request.outcome");
          break;
        case VENICE_CONNECTION_SOURCE:
          assertEquals(dimension.getDimensionName(format), "venice.connection.source");
          break;
        case VENICE_DRAINER_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.drainer.type");
          break;
        case VENICE_REQUEST_KEY_COUNT_BUCKET:
          assertEquals(dimension.getDimensionName(format), "venice.request.keyCountBucket");
          break;
        case VENICE_METRIC_NAME:
          assertEquals(dimension.getDimensionName(format), "venice.metric.name");
          break;
        case VENICE_SERVER_LOAD_REQUEST_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "venice.server.loadController.requestOutcome");
          break;
        case VENICE_ROCKSDB_LEVEL:
          assertEquals(dimension.getDimensionName(format), "venice.rocksdb.level");
          break;
        case VENICE_ROCKSDB_BLOCK_CACHE_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "venice.rocksdb.blockCacheComponent");
          break;
        case VENICE_OPERATION_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "venice.operation.outcome");
          break;
        case VENICE_HELIX_FROM_STATE:
          assertEquals(dimension.getDimensionName(format), "venice.helix.fromState");
          break;
        case VENICE_HELIX_TO_STATE:
          assertEquals(dimension.getDimensionName(format), "venice.helix.toState");
          break;
        case VENICE_HELIX_STATE:
          assertEquals(dimension.getDimensionName(format), "venice.helix.state");
          break;
        case VENICE_RECORD_TRANSFORMER_OPERATION:
          assertEquals(dimension.getDimensionName(format), "venice.recordTransformer.operation");
          break;
        case VENICE_STORE_WRITE_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.store.writeType");
          break;
        case VENICE_REPLICATION_MODE:
          assertEquals(dimension.getDimensionName(format), "venice.replication.mode");
          break;
        case VENICE_GLOBAL_RT_DIV_ERROR_TYPE:
          assertEquals(dimension.getDimensionName(format), "venice.globalRtDiv.error.type");
          break;
        case VENICE_GLOBAL_RT_DIV_LOAD_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "venice.globalRtDiv.load.outcome");
          break;
        default:
          throw new IllegalArgumentException("Unknown dimension: " + dimension);
      }
    }
  }

  @Test
  public void testGetDimensionNameInPascalCase() {
    VeniceOpenTelemetryMetricNamingFormat format = VeniceOpenTelemetryMetricNamingFormat.PASCAL_CASE;
    for (VeniceMetricsDimensions dimension: VeniceMetricsDimensions.values()) {
      switch (dimension) {
        case VENICE_STORE_NAME:
          assertEquals(dimension.getDimensionName(format), "Venice.Store.Name");
          break;
        case VENICE_CLUSTER_NAME:
          assertEquals(dimension.getDimensionName(format), "Venice.Cluster.Name");
          break;
        case VENICE_REQUEST_METHOD:
          assertEquals(dimension.getDimensionName(format), "Venice.Request.Method");
          break;
        case HTTP_RESPONSE_STATUS_CODE:
          assertEquals(dimension.getDimensionName(format), "Http.Response.StatusCode");
          break;
        case HTTP_RESPONSE_STATUS_CODE_CATEGORY:
          assertEquals(dimension.getDimensionName(format), "Http.Response.StatusCodeCategory");
          break;
        case VENICE_CONTROLLER_ENDPOINT:
          assertEquals(dimension.getDimensionName(format), "Venice.Controller.Endpoint");
          break;
        case VENICE_RESPONSE_STATUS_CODE_CATEGORY:
          assertEquals(dimension.getDimensionName(format), "Venice.Response.StatusCodeCategory");
          break;
        case VENICE_BLOB_TRANSFER_SENDER_SOURCE:
          assertEquals(dimension.getDimensionName(format), "Venice.BlobTransfer.SenderSource");
          break;
        case VENICE_BLOB_TRANSFER_FALLBACK_REASON:
          assertEquals(dimension.getDimensionName(format), "Venice.BlobTransfer.FallbackReason");
          break;
        case VENICE_REQUEST_RETRY_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.Request.RetryType");
          break;
        case VENICE_REQUEST_RETRY_ABORT_REASON:
          assertEquals(dimension.getDimensionName(format), "Venice.Request.RetryAbortReason");
          break;
        case VENICE_MESSAGE_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.Message.Type");
          break;
        case VENICE_STREAM_PROGRESS:
          assertEquals(dimension.getDimensionName(format), "Venice.Stream.Progress");
          break;
        case STORE_REPUSH_TRIGGER_SOURCE:
          assertEquals(dimension.getDimensionName(format), "Store.Repush.Trigger.Source");
          break;
        case VENICE_ROUTE_NAME:
          assertEquals(dimension.getDimensionName(format), "Venice.Route.Name");
          break;
        case VENICE_REQUEST_REJECTION_REASON:
          assertEquals(dimension.getDimensionName(format), "Venice.Request.RejectionReason");
          break;
        case VENICE_REQUEST_FANOUT_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.Request.FanoutType");
          break;
        case VENICE_INSTANCE_ERROR_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.Instance.ErrorType");
          break;
        case VENICE_HOST_UNHEALTHY_REASON:
          assertEquals(dimension.getDimensionName(format), "Venice.Host.UnhealthyReason");
          break;
        case VENICE_HELIX_GROUP_ID:
          assertEquals(dimension.getDimensionName(format), "Venice.HelixGroup.Id");
          break;
        case VENICE_REGION_NAME:
          assertEquals(dimension.getDimensionName(format), "Venice.Region.Name");
          break;
        case VENICE_VERSION_ROLE:
          assertEquals(dimension.getDimensionName(format), "Venice.Version.Role");
          break;
        case VENICE_REPLICA_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.Replica.Type");
          break;
        case VENICE_REPLICA_STATE:
          assertEquals(dimension.getDimensionName(format), "Venice.Replica.State");
          break;
        case VENICE_DCR_EVENT:
          assertEquals(dimension.getDimensionName(format), "Venice.Dcr.Event");
          break;
        case VENICE_REGION_LOCALITY:
          assertEquals(dimension.getDimensionName(format), "Venice.Region.Locality");
          break;
        case VENICE_SOURCE_REGION:
          assertEquals(dimension.getDimensionName(format), "Venice.Source.Region");
          break;
        case VENICE_DESTINATION_REGION:
          assertEquals(dimension.getDimensionName(format), "Venice.Destination.Region");
          break;
        case VENICE_INGESTION_SOURCE_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "Venice.Ingestion.Source.Component");
          break;
        case VENICE_INGESTION_DESTINATION_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "Venice.Ingestion.Destination.Component");
          break;
        case VENICE_PUSH_JOB_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.PushJob.Type");
          break;
        case VENICE_PUSH_JOB_SOURCE:
          assertEquals(dimension.getDimensionName(format), "Venice.PushJob.Source");
          break;
        case VENICE_PUSH_JOB_STATUS:
          assertEquals(dimension.getDimensionName(format), "Venice.PushJob.Status");
          break;
        case VENICE_PUSH_JOB_DURATION_BUCKET:
          assertEquals(dimension.getDimensionName(format), "Venice.PushJob.DurationBucket");
          break;
        case VENICE_PUSH_JOB_EXECUTION_STATE:
          assertEquals(dimension.getDimensionName(format), "Venice.PushJob.ExecutionState");
          break;
        case VENICE_PUSH_JOB_DATA_WRITER_SINK:
          assertEquals(dimension.getDimensionName(format), "Venice.PushJob.DataWriter.Sink");
          break;
        case VENICE_SYSTEM_STORE_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.SystemStore.Type");
          break;
        case VENICE_ADMIN_MESSAGE_PROCESSING_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "Venice.AdminMessage.Processing.Component");
          break;
        case VENICE_ADMIN_MESSAGE_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.AdminMessage.Type");
          break;
        case VENICE_THREAD_POOL_NAME:
          assertEquals(dimension.getDimensionName(format), "Venice.ThreadPool.Name");
          break;
        case VENICE_DCR_OPERATION:
          assertEquals(dimension.getDimensionName(format), "Venice.Dcr.Operation");
          break;
        case VENICE_PARTIAL_UPDATE_OPERATION_PHASE:
          assertEquals(dimension.getDimensionName(format), "Venice.PartialUpdate.OperationPhase");
          break;
        case VENICE_RECORD_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.Record.Type");
          break;
        case VENICE_INGESTION_FAILURE_REASON:
          assertEquals(dimension.getDimensionName(format), "Venice.Ingestion.Failure.Reason");
          break;
        case VENICE_CHUNKING_STATUS:
          assertEquals(dimension.getDimensionName(format), "Venice.Chunking.Status");
          break;
        case VENICE_READ_COMPUTE_OPERATION_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.ReadCompute.OperationType");
          break;
        case VENICE_ADAPTIVE_THROTTLER_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.AdaptiveThrottler.Type");
          break;
        case VENICE_HEARTBEAT_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "Venice.Heartbeat.Component");
          break;
        case VENICE_CONSUMER_POOL_ACTION:
          assertEquals(dimension.getDimensionName(format), "Venice.ConsumerPool.Action");
          break;
        case VENICE_CONSUMER_POOL_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.ConsumerPool.Type");
          break;
        case VENICE_DIV_RESULT:
          assertEquals(dimension.getDimensionName(format), "Venice.Div.Result");
          break;
        case VENICE_DIV_SEVERITY:
          assertEquals(dimension.getDimensionName(format), "Venice.Div.Severity");
          break;
        case VENICE_QUOTA_REQUEST_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "Venice.Quota.Request.Outcome");
          break;
        case VENICE_CONNECTION_SOURCE:
          assertEquals(dimension.getDimensionName(format), "Venice.Connection.Source");
          break;
        case VENICE_DRAINER_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.Drainer.Type");
          break;
        case VENICE_REQUEST_KEY_COUNT_BUCKET:
          assertEquals(dimension.getDimensionName(format), "Venice.Request.KeyCountBucket");
          break;
        case VENICE_METRIC_NAME:
          assertEquals(dimension.getDimensionName(format), "Venice.Metric.Name");
          break;
        case VENICE_SERVER_LOAD_REQUEST_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "Venice.Server.LoadController.RequestOutcome");
          break;
        case VENICE_ROCKSDB_LEVEL:
          assertEquals(dimension.getDimensionName(format), "Venice.Rocksdb.Level");
          break;
        case VENICE_ROCKSDB_BLOCK_CACHE_COMPONENT:
          assertEquals(dimension.getDimensionName(format), "Venice.Rocksdb.BlockCacheComponent");
          break;
        case VENICE_OPERATION_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "Venice.Operation.Outcome");
          break;
        case VENICE_HELIX_FROM_STATE:
          assertEquals(dimension.getDimensionName(format), "Venice.Helix.FromState");
          break;
        case VENICE_HELIX_TO_STATE:
          assertEquals(dimension.getDimensionName(format), "Venice.Helix.ToState");
          break;
        case VENICE_HELIX_STATE:
          assertEquals(dimension.getDimensionName(format), "Venice.Helix.State");
          break;
        case VENICE_RECORD_TRANSFORMER_OPERATION:
          assertEquals(dimension.getDimensionName(format), "Venice.RecordTransformer.Operation");
          break;
        case VENICE_STORE_WRITE_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.Store.WriteType");
          break;
        case VENICE_REPLICATION_MODE:
          assertEquals(dimension.getDimensionName(format), "Venice.Replication.Mode");
          break;
        case VENICE_GLOBAL_RT_DIV_ERROR_TYPE:
          assertEquals(dimension.getDimensionName(format), "Venice.GlobalRtDiv.Error.Type");
          break;
        case VENICE_GLOBAL_RT_DIV_LOAD_OUTCOME:
          assertEquals(dimension.getDimensionName(format), "Venice.GlobalRtDiv.Load.Outcome");
          break;
        default:
          throw new IllegalArgumentException("Unknown dimension: " + dimension);
      }
    }
  }
}
