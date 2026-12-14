package com.linkedin.venice.controller.server;

import static com.linkedin.venice.HttpConstants.HTTP_GET;
import static com.linkedin.venice.VeniceConstants.CONTROLLER_SSL_CERTIFICATE_ATTRIBUTE_NAME;
import static com.linkedin.venice.controller.server.CreateVersion.overrideSourceRegionAddressForIncrementalPushJob;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.CLUSTER;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.COMPRESSION_DICTIONARY;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.DEFER_VERSION_SWAP;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.HOSTNAME;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.IS_WRITE_COMPUTE_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.NAME;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.PARTITIONERS;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.PARTITION_COUNT;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.PARTITION_RECORD_COUNTS;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.PUSH_IN_SORTED_ORDER;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.PUSH_JOB_ID;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.PUSH_TYPE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.REPUSH_SOURCE_VERSION;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.REWIND_TIME_IN_SECONDS_OVERRIDE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.SEND_START_OF_PUSH;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.SEPARATE_REAL_TIME_TOPIC_ENABLED;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.SOURCE_GRID_FABRIC;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.STORE_SIZE;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.TARGETED_REGIONS;
import static com.linkedin.venice.controllerapi.ControllerApiConstants.VERSION;
import static com.linkedin.venice.controllerapi.ControllerRoute.ADD_VERSION;
import static com.linkedin.venice.controllerapi.ControllerRoute.REQUEST_TOPIC;
import static com.linkedin.venice.meta.BufferReplayPolicy.REWIND_FROM_EOP;
import static com.linkedin.venice.meta.Version.PushType.BATCH;
import static com.linkedin.venice.meta.Version.PushType.INCREMENTAL;
import static com.linkedin.venice.meta.Version.PushType.STREAM;
import static org.apache.http.HttpStatus.SC_NOT_FOUND;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.venice.acl.DynamicAccessController;
import com.linkedin.venice.acl.NoOpDynamicAccessController;
import com.linkedin.venice.compression.CompressionStrategy;
import com.linkedin.venice.controller.Admin;
import com.linkedin.venice.controller.VeniceControllerClusterConfig;
import com.linkedin.venice.controllerapi.RequestTopicForPushRequest;
import com.linkedin.venice.controllerapi.VersionCreationResponse;
import com.linkedin.venice.controllerapi.VersionResponse;
import com.linkedin.venice.exceptions.ErrorType;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceHttpException;
import com.linkedin.venice.exceptions.VeniceUnsupportedOperationException;
import com.linkedin.venice.meta.DegradedDcInfo;
import com.linkedin.venice.meta.HybridStoreConfig;
import com.linkedin.venice.meta.HybridStoreConfigImpl;
import com.linkedin.venice.meta.OfflinePushStrategy;
import com.linkedin.venice.meta.PartitionerConfig;
import com.linkedin.venice.meta.PersistenceType;
import com.linkedin.venice.meta.ReadStrategy;
import com.linkedin.venice.meta.RoutingStrategy;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionImpl;
import com.linkedin.venice.meta.ZKStore;
import com.linkedin.venice.utils.DataProviderUtils;
import com.linkedin.venice.utils.ObjectMapperFactory;
import com.linkedin.venice.utils.Utils;
import com.linkedin.venice.utils.lazy.Lazy;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.security.auth.x500.X500Principal;
import javax.servlet.http.HttpServletRequest;
import org.apache.http.HttpStatus;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import spark.QueryParamsMap;
import spark.Request;
import spark.Response;
import spark.Route;


public class CreateVersionTest {
  private static final ObjectMapper OBJECT_MAPPER = ObjectMapperFactory.getInstance();

  private static final String CLUSTER_NAME = "test_cluster";
  private static final String STORE_NAME = "test_store";
  private static final String USER = "test_user";
  private static final String JOB_ID = "push_1";

  private Admin admin;
  private X509Certificate certificate;
  private Request request;
  private Response response;
  private DynamicAccessController accessClient;

  @BeforeMethod
  public void setUp() {
    admin = mock(Admin.class);
    request = mock(Request.class);
    response = mock(Response.class);
    accessClient = mock(DynamicAccessController.class);
    certificate = mock(X509Certificate.class);
    HttpServletRequest httpServletRequest = mock(HttpServletRequest.class);

    X509Certificate[] certificateArray = new X509Certificate[1];
    certificateArray[0] = certificate;
    X500Principal principal = new X500Principal("CN=" + USER);

    // Setting query params
    Map<String, String[]> queryMap = new HashMap<>();
    queryMap.put(CLUSTER, new String[] { CLUSTER_NAME });
    queryMap.put(NAME, new String[] { STORE_NAME });
    queryMap.put(STORE_SIZE, new String[] { "0" });
    queryMap.put(REPUSH_SOURCE_VERSION, new String[] { "0" });
    queryMap.put(PUSH_TYPE, new String[] { INCREMENTAL.name() });
    queryMap.put(PUSH_JOB_ID, new String[] { JOB_ID });
    queryMap.put(HOSTNAME, new String[] { "localhost" });

    QueryParamsMap queryParamsMap = new QueryParamsMap(httpServletRequest);

    doReturn(principal).when(certificate).getSubjectX500Principal();
    doReturn(httpServletRequest).when(request).raw();
    doReturn(queryParamsMap).when(request).queryMap();
    doReturn(REQUEST_TOPIC.getPath()).when(request).pathInfo();
    for (Map.Entry<String, String[]> queryParam: queryMap.entrySet()) {
      doReturn(queryParam.getValue()[0]).when(request).queryParams(queryParam.getKey());
    }
    doReturn(queryMap).when(httpServletRequest).getParameterMap();
    doReturn(certificateArray).when(httpServletRequest).getAttribute(CONTROLLER_SSL_CERTIFICATE_ATTRIBUTE_NAME);
    doReturn(true).when(admin).isLeaderControllerFor(CLUSTER_NAME);
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testCreateVersionWithACL(boolean checkReadMethod) throws Exception {
    /**
     * Build a CreateVersion route.
     */
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), checkReadMethod);
    Route createVersionRoute = createVersion.requestTopicForPushing(admin);

    // Not an allowlist user.
    doReturn(false).when(accessClient).isAllowlistUsers(certificate, STORE_NAME, HTTP_GET);

    /**
     * Create version should fail if user doesn't have "Write" method access to the topic
     */
    doReturn(false).when(accessClient).hasAccessToTopic(certificate, STORE_NAME, "Write");
    String responseBody = createVersionRoute.handle(request, response).toString();
    assertTrue(responseBody.contains("Missing [write] ACLs"));

    /**
     * Response should be 403 if user doesn't have "Write" method access
     */
    verify(response).status(org.apache.http.HttpStatus.SC_FORBIDDEN);

    if (checkReadMethod) {
      response = mock(Response.class);
      /**
       * Create version should fail if user has "Write" method access but not "Read" method access to topics.
       */
      doReturn(true).when(accessClient).hasAccessToTopic(certificate, STORE_NAME, "Write");
      doReturn(false).when(accessClient).hasAccessToTopic(certificate, STORE_NAME, "Read");
      responseBody = createVersionRoute.handle(request, response).toString();
      assertTrue(responseBody.contains("Missing [read] ACLs"));
      verify(response).status(org.apache.http.HttpStatus.SC_FORBIDDEN);
    }
  }

  @DataProvider
  public Object[][] retiredPushTypes() {
    return new Object[][] { { "STREAM_REPROCESSING" }, { "1" } };
  }

  @Test(dataProvider = "retiredPushTypes")
  public void testRequestTopicRejectsRetiredPushTypeBeforeCreatingVersion(String pushType) throws Exception {
    doReturn(pushType).when(request).queryParams(PUSH_TYPE);
    doReturn("true").when(request).queryParamOrDefault(SEND_START_OF_PUSH, "false");
    CreateVersion createVersion = new CreateVersion(false, Optional.empty(), false);

    Object result = createVersion.requestTopicForPushing(admin).handle(request, response);
    VersionCreationResponse versionResponse = OBJECT_MAPPER.readValue(result.toString(), VersionCreationResponse.class);

    verify(response).status(HttpStatus.SC_BAD_REQUEST);
    assertEquals(versionResponse.getErrorType(), ErrorType.BAD_REQUEST);
    assertTrue(versionResponse.getError().contains(pushType + " is an invalid push type"));
    assertEquals(versionResponse.getVersion(), 0);
    assertNull(versionResponse.getKafkaTopic());
    verify(admin).isLeaderControllerFor(CLUSTER_NAME);
    verifyNoMoreInteractions(admin);
  }

  @Test(dataProvider = "retiredPushTypes")
  public void testAddVersionRejectsRetiredPushTypeBeforeCallingAdmin(String pushType) throws Exception {
    setUpAddVersionRequest(pushType);
    CreateVersion createVersion = new CreateVersion(false, Optional.empty(), false);

    Object result = createVersion.addVersionAndStartIngestion(admin).handle(request, response);
    VersionResponse versionResponse = OBJECT_MAPPER.readValue(result.toString(), VersionResponse.class);

    verify(response).status(HttpStatus.SC_BAD_REQUEST);
    assertEquals(versionResponse.getErrorType(), ErrorType.BAD_REQUEST);
    assertTrue(versionResponse.getError().contains(pushType + " is an invalid push type"));
    assertEquals(versionResponse.getVersion(), 0);
    verify(admin).isLeaderControllerFor(CLUSTER_NAME);
    verifyNoMoreInteractions(admin);
  }

  @Test
  public void testAddVersionAcceptsBatchPushType() throws Exception {
    setUpAddVersionRequest(BATCH.name());
    doReturn(Collections.emptySet()).when(request).queryParams();
    CreateVersion createVersion = new CreateVersion(false, Optional.empty(), false);

    Object result = createVersion.addVersionAndStartIngestion(admin).handle(request, response);
    VersionResponse versionResponse = OBJECT_MAPPER.readValue(result.toString(), VersionResponse.class);

    assertFalse(versionResponse.isError());
    assertEquals(versionResponse.getVersion(), 1);
    verify(admin).addVersionAndStartIngestion(
        CLUSTER_NAME,
        STORE_NAME,
        JOB_ID,
        1,
        2,
        BATCH,
        null,
        -1,
        -1,
        Version.REPLICATION_METADATA_VERSION_ID_UNSET,
        false,
        -1,
        -1);
  }

  private void setUpAddVersionRequest(String pushType) {
    doReturn(ADD_VERSION.getPath()).when(request).pathInfo();
    doReturn("1").when(request).queryParams(VERSION);
    doReturn("2").when(request).queryParams(PARTITION_COUNT);
    doReturn(pushType).when(request).queryParams(PUSH_TYPE);
  }

  @Test(dataProvider = "Two-True-and-False", dataProviderClass = DataProviderUtils.class, description = "requestTopicForPushing should return an RT topic when store is hybrid and inc-push is enabled")
  public void testRequestTopicForHybridIncPushEnabled(
      boolean isSeparateTopicEnabled,
      boolean pushToSeparateTopicEnabled) throws Exception {
    doReturn(true).when(admin).whetherEnableBatchPushFromAdmin(CLUSTER_NAME, STORE_NAME);
    doCallRealMethod().when(request).queryParamOrDefault(any(), any());
    doReturn(true).when(accessClient).isAllowlistUsers(certificate, STORE_NAME, HTTP_GET);

    Store store = getHybridTestStore();
    store.setIncrementalPushEnabled(true);
    doReturn(store).when(admin).getStore(CLUSTER_NAME, STORE_NAME);

    Version version = new VersionImpl(STORE_NAME, 1, JOB_ID);
    version.setSeparateRealTimeTopicEnabled(isSeparateTopicEnabled);
    doReturn(version).when(admin)
        .incrementVersionIdempotent(
            CLUSTER_NAME,
            STORE_NAME,
            JOB_ID,
            0,
            0,
            INCREMENTAL,
            false,
            false,
            null,
            Optional.empty(),
            Optional.of(certificate),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            0,
            -1);

    assertTrue(store.isHybrid());
    assertTrue(store.isIncrementalPushEnabled());

    // Build a CreateVersion route.
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);
    Route createVersionRoute = createVersion.requestTopicForPushing(admin);
    doReturn(Boolean.toString(pushToSeparateTopicEnabled)).when(request)
        .queryParamOrDefault(SEPARATE_REAL_TIME_TOPIC_ENABLED, "false");
    Object result = createVersionRoute.handle(request, response);
    assertNotNull(result);
    VersionCreationResponse versionCreateResponse =
        OBJECT_MAPPER.readValue(result.toString(), VersionCreationResponse.class);
    if (isSeparateTopicEnabled && pushToSeparateTopicEnabled) {
      assertEquals(versionCreateResponse.getKafkaTopic(), Utils.getSeparateRealTimeTopicName(version));
    } else {
      assertEquals(versionCreateResponse.getKafkaTopic(), Utils.getRealTimeTopicName(store));
    }
  }

  // A store should never end up in the state where inc-push is enabled but hybrid configs are not set, nevertheless
  // if it happens an ERROR should be returned on requestTopicForPushing with inc-push job type.
  @Test(description = "requestTopicForPushing should an ERROR when store is not in hybrid but inc-push is enabled")
  public void testRequestTopicForIncPushReturnsErrorWhenStoreIsNotHybridAndIncPushIsEnabled() throws Exception {
    doReturn(true).when(admin).whetherEnableBatchPushFromAdmin(CLUSTER_NAME, STORE_NAME);
    doCallRealMethod().when(request).queryParamOrDefault(any(), any());
    doReturn(true).when(accessClient).isAllowlistUsers(certificate, STORE_NAME, HTTP_GET);

    Store store = new ZKStore(
        STORE_NAME,
        "abc@linkedin.com",
        10,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_ALL_REPLICAS,
        1);
    store.setIncrementalPushEnabled(true);
    doReturn(store).when(admin).getStore(CLUSTER_NAME, STORE_NAME);

    Version version = new VersionImpl(STORE_NAME, 1, JOB_ID);
    doReturn(version).when(admin)
        .incrementVersionIdempotent(
            CLUSTER_NAME,
            STORE_NAME,
            JOB_ID,
            0,
            0,
            INCREMENTAL,
            false,
            false,
            null,
            Optional.empty(),
            Optional.of(certificate),
            -1,
            -1,
            Optional.empty(),
            false,
            null,
            -1,
            -1);

    Assert.assertFalse(store.isHybrid());
    assertTrue(store.isIncrementalPushEnabled());

    // Build a CreateVersion route.
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);
    Route createVersionRoute = createVersion.requestTopicForPushing(admin);

    Object result = createVersionRoute.handle(request, response);
    assertNotNull(result);
    verify(response).status(org.apache.http.HttpStatus.SC_BAD_REQUEST);
    VersionCreationResponse versionCreateResponse =
        OBJECT_MAPPER.readValue(result.toString(), VersionCreationResponse.class);
    assertTrue(versionCreateResponse.isError());
    assertTrue(versionCreateResponse.getError().contains("which does not have hybrid mode enabled"));
    assertNull(versionCreateResponse.getKafkaTopic());
  }

  @Test
  public void testRequestTopicForIncPushCanUseEmergencyRegionWhenItIsSet() throws Exception {
    Store store = getHybridTestStore();
    store.setIncrementalPushEnabled(true);
    store.setActiveActiveReplicationEnabled(true);
    Version version = new VersionImpl(STORE_NAME, 1, JOB_ID);
    Optional<String> emergencySrcRegion = Optional.of("dc-1");

    doReturn("dc-0").when(admin).getRegionName();
    doReturn(true).when(admin).whetherEnableBatchPushFromAdmin(CLUSTER_NAME, STORE_NAME);
    doReturn(true).when(admin).isParent();
    doReturn(true).when(admin).isActiveActiveReplicationEnabledInAllRegion(any(), any(), anyBoolean());
    doReturn(store).when(admin).getStore(CLUSTER_NAME, STORE_NAME);
    doReturn("default-src.region.io").when(admin).getKafkaBootstrapServers(anyBoolean());
    doReturn(emergencySrcRegion).when(admin).getEmergencySourceRegion(CLUSTER_NAME);
    doCallRealMethod().when(request).queryParamOrDefault(any(), any());
    doReturn(true).when(accessClient).isAllowlistUsers(certificate, STORE_NAME, HTTP_GET);
    doReturn("dc-1.region.io").when(admin).getPubSubBootstrapServersForRegion(emergencySrcRegion.get());
    doReturn(version).when(admin)
        .incrementVersionIdempotent(
            CLUSTER_NAME,
            STORE_NAME,
            JOB_ID,
            0,
            0,
            INCREMENTAL,
            false,
            false,
            null,
            Optional.empty(),
            Optional.of(certificate),
            -1,
            -1,
            emergencySrcRegion,
            false,
            null,
            0,
            -1);

    assertTrue(store.isHybrid());
    assertTrue(store.isIncrementalPushEnabled());
    assertTrue(admin.isParent());

    // Build a CreateVersion route.
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);
    Route createVersionRoute = createVersion.requestTopicForPushing(admin);
    Object result = createVersionRoute.handle(request, response);
    assertNotNull(result);
    VersionCreationResponse versionCreationResponse =
        OBJECT_MAPPER.readValue(result.toString(), VersionCreationResponse.class);
    assertEquals(versionCreationResponse.getKafkaBootstrapServers(), "dc-1.region.io");
    assertEquals(versionCreationResponse.getKafkaSourceRegion(), "dc-0");
  }

  private Store getHybridTestStore() {
    Store store = new ZKStore(
        STORE_NAME,
        "abc@linkedin.com",
        10,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_ALL_REPLICAS,
        1);
    store.setHybridStoreConfig(
        new HybridStoreConfigImpl(0, 1, HybridStoreConfigImpl.DEFAULT_HYBRID_TIME_LAG_THRESHOLD, REWIND_FROM_EOP));
    return store;
  }

  @Test
  public void testOverrideSourceRegionAddressForIncrementalPushJob() {
    VersionCreationResponse creationResponse; // reset after every subtest

    // AA-all-region is disabled and NR is enabled but AGG RT address is NOT set
    creationResponse = new VersionCreationResponse();
    creationResponse.setKafkaBootstrapServers("default.src.region.com");
    doReturn(Optional.empty()).when(admin).getAggregateRealTimeTopicSource(CLUSTER_NAME);
    overrideSourceRegionAddressForIncrementalPushJob(
        admin,
        creationResponse,
        CLUSTER_NAME,
        STORE_NAME,
        null,
        null,
        false,
        true);
    assertEquals(creationResponse.getKafkaBootstrapServers(), "default.src.region.com");

    // AA-all-region is disabled & NR is enabled * AGG RT address is set
    creationResponse = new VersionCreationResponse();
    creationResponse.setKafkaBootstrapServers("default.src.region.com");
    doReturn(Optional.of("agg.rt.region.com")).when(admin).getAggregateRealTimeTopicSource(CLUSTER_NAME);
    overrideSourceRegionAddressForIncrementalPushJob(
        admin,
        creationResponse,
        CLUSTER_NAME,
        STORE_NAME,
        null,
        null,
        false,
        true);
    assertEquals(creationResponse.getKafkaBootstrapServers(), "agg.rt.region.com");

    // AA-all-region and NR are disabled
    creationResponse = new VersionCreationResponse();
    creationResponse.setKafkaBootstrapServers("default.src.region.com");
    overrideSourceRegionAddressForIncrementalPushJob(
        admin,
        creationResponse,
        CLUSTER_NAME,
        STORE_NAME,
        null,
        null,
        false,
        false);
    assertEquals(creationResponse.getKafkaBootstrapServers(), "default.src.region.com");

    // AA-all-region is enabled and NR is disabled
    creationResponse = new VersionCreationResponse();
    creationResponse.setKafkaBootstrapServers("default.src.region.com");
    overrideSourceRegionAddressForIncrementalPushJob(
        admin,
        creationResponse,
        CLUSTER_NAME,
        STORE_NAME,
        null,
        null,
        true,
        false);
    assertEquals(creationResponse.getKafkaBootstrapServers(), "default.src.region.com");

    // AA-all-region and NR are enabled AND emergencySourceRegion and pushJobSourceGridFabric are null
    creationResponse = new VersionCreationResponse();
    creationResponse.setKafkaBootstrapServers("default.src.region.com");
    overrideSourceRegionAddressForIncrementalPushJob(
        admin,
        creationResponse,
        CLUSTER_NAME,
        STORE_NAME,
        null,
        null,
        true,
        true);
    assertEquals(creationResponse.getKafkaBootstrapServers(), "default.src.region.com");

    // AA-all-region and NR are enabled AND emergencySourceRegion is not set but pushJobSourceGridFabric is provided
    creationResponse = new VersionCreationResponse();
    creationResponse.setKafkaBootstrapServers("default.src.region.com");
    doReturn("vpj.src.region.com").when(admin).getPubSubBootstrapServersForRegion("dc-vpj");
    overrideSourceRegionAddressForIncrementalPushJob(
        admin,
        creationResponse,
        CLUSTER_NAME,
        STORE_NAME,
        null,
        "dc-vpj",
        true,
        true);
    assertEquals(creationResponse.getKafkaBootstrapServers(), "vpj.src.region.com");

    // AA-all-region and NR are enabled AND emergencySourceRegion is set and pushJobSourceGridFabric is provided
    creationResponse = new VersionCreationResponse();
    creationResponse.setKafkaBootstrapServers("emergency.src.region.com");
    doReturn("emergency.src.region.com").when(admin).getPubSubBootstrapServersForRegion("dc-e");
    overrideSourceRegionAddressForIncrementalPushJob(
        admin,
        creationResponse,
        CLUSTER_NAME,
        STORE_NAME,
        "dc-e",
        "dc-vpj",
        true,
        true);
    assertEquals(creationResponse.getKafkaBootstrapServers(), "emergency.src.region.com");

    // AA-all-region and NR are enabled AND emergencySourceRegion is set and pushJobSourceGridFabric is not provided
    creationResponse = new VersionCreationResponse();
    creationResponse.setKafkaBootstrapServers("emergency.src.region.com");
    doReturn("emergency.src.region.com").when(admin).getPubSubBootstrapServersForRegion("dc-e");
    overrideSourceRegionAddressForIncrementalPushJob(
        admin,
        creationResponse,
        CLUSTER_NAME,
        STORE_NAME,
        "dc-e",
        null,
        true,
        true);
    assertEquals(creationResponse.getKafkaBootstrapServers(), "emergency.src.region.com");
  }

  @Test(expectedExceptions = VeniceException.class, expectedExceptionsMessageRegExp = "Failed to get the broker server URL for the source region: dc1")
  public void testOverrideSourceRegionAddressForIncrementalPushJobWhenOverrideRegionAddressIsNotFound() {
    VersionCreationResponse creationResponse = new VersionCreationResponse();
    creationResponse.setKafkaBootstrapServers("default.src.region.com");
    doReturn(null).when(admin).getPubSubBootstrapServersForRegion("dc1");
    overrideSourceRegionAddressForIncrementalPushJob(
        admin,
        creationResponse,
        CLUSTER_NAME,
        STORE_NAME,
        "dc1",
        null,
        true,
        true);
  }

  @Test
  public void testValidatePushTypeForStreamPushType() {
    // push type is STREAM and store is not hybrid
    Store store1 = mock(Store.class);
    when(store1.isHybrid()).thenReturn(false);
    Exception e = expectThrows(VeniceException.class, () -> CreateVersion.validatePushType(STREAM, store1));
    assertTrue(e.getMessage().contains("which is not configured to be a hybrid store"));

    // push type is STREAM and store is AA enabled hybrid
    Store store2 = mock(Store.class);
    when(store2.isHybrid()).thenReturn(true);
    when(store2.isActiveActiveReplicationEnabled()).thenReturn(true);
    CreateVersion.validatePushType(STREAM, store2);

    // push type is STREAM and store is not AA enabled hybrid.
    Store store3 = mock(Store.class);
    when(store3.isHybrid()).thenReturn(true);
    when(store3.isActiveActiveReplicationEnabled()).thenReturn(false);
    CreateVersion.validatePushType(STREAM, store3);
  }

  @Test
  public void testValidatePushTypeForIncrementalPushPushType() {
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);

    // push type is INCREMENTAL and store is not hybrid
    Store store1 = mock(Store.class);
    when(store1.isHybrid()).thenReturn(false);
    Exception e = expectThrows(VeniceException.class, () -> createVersion.validatePushType(INCREMENTAL, store1));
    assertTrue(e.getMessage().contains("which does not have hybrid mode enabled"));

    // push type is INCREMENTAL and store is hybrid but incremental push is not enabled
    Store store2 = mock(Store.class);
    when(store2.isHybrid()).thenReturn(true);
    when(store2.isIncrementalPushEnabled()).thenReturn(false);
    Exception e2 = expectThrows(VeniceException.class, () -> createVersion.validatePushType(INCREMENTAL, store2));
    assertTrue(e2.getMessage().contains("which does not have incremental push enabled"));
  }

  @Test
  public void testExtractOptionalParamsFromRequestTopicForPushingRequest() {
    // Test case 1: Default values
    Request mockRequest = mock(Request.class);
    doCallRealMethod().when(mockRequest).queryParamOrDefault(anyString(), anyString());
    doReturn(null).when(mockRequest).queryParams(any());

    RequestTopicForPushRequest requestDetails = new RequestTopicForPushRequest(CLUSTER_NAME, STORE_NAME, BATCH, JOB_ID);

    CreateVersion.extractOptionalParamsFromRequestTopicRequest(mockRequest, requestDetails, false);

    assertNotNull(requestDetails.getPartitioners(), "Default partitioners should not be null");
    assertTrue(requestDetails.getPartitioners().isEmpty(), "Default partitioners should be empty");
    assertFalse(requestDetails.isSendStartOfPush(), "Default sendStartOfPush should be false");
    assertFalse(requestDetails.isSorted(), "Default sorted should be false");
    assertFalse(requestDetails.isWriteComputeEnabled(), "Default writeComputeEnabled should be false");
    assertEquals(
        requestDetails.getRewindTimeInSecondsOverride(),
        -1L,
        "Default rewindTimeInSecondsOverride should be -1");
    assertFalse(requestDetails.isDeferVersionSwap(), "Default deferVersionSwap should be false");
    assertNull(requestDetails.getTargetedRegions(), "Default targetedRegions should be null");
    assertEquals(requestDetails.getRepushSourceVersion(), -1, "Default repushSourceVersion should be -1");
    assertNull(requestDetails.getSourceGridFabric(), "Default sourceGridFabric should be null");
    assertNull(requestDetails.getCompressionDictionary(), "Default compressionDictionary should be null");
    assertNull(requestDetails.getCertificateInRequest(), "Default certificateInRequest should be null");

    // Test case 2: All optional parameters are set
    mockRequest = mock(Request.class);
    doCallRealMethod().when(mockRequest).queryParamOrDefault(any(), any());
    String customPartitioners = "f.q.c.n.P1,f.q.c.n.P2";
    Set<String> expectedPartitioners = new HashSet<>(Arrays.asList("f.q.c.n.P1", "f.q.c.n.P2"));

    when(mockRequest.queryParams(eq(PARTITIONERS))).thenReturn(customPartitioners);
    when(mockRequest.queryParams(SEND_START_OF_PUSH)).thenReturn("true");
    when(mockRequest.queryParams(PUSH_IN_SORTED_ORDER)).thenReturn("true");
    when(mockRequest.queryParams(IS_WRITE_COMPUTE_ENABLED)).thenReturn("true");
    when(mockRequest.queryParams(REWIND_TIME_IN_SECONDS_OVERRIDE)).thenReturn("120");
    when(mockRequest.queryParams(DEFER_VERSION_SWAP)).thenReturn("true");
    when(mockRequest.queryParams(TARGETED_REGIONS)).thenReturn("region-1");
    when(mockRequest.queryParams(REPUSH_SOURCE_VERSION)).thenReturn("5");
    when(mockRequest.queryParams(SOURCE_GRID_FABRIC)).thenReturn("grid-fabric");
    when(mockRequest.queryParams(COMPRESSION_DICTIONARY)).thenReturn("XYZ");

    requestDetails = new RequestTopicForPushRequest(CLUSTER_NAME, STORE_NAME, BATCH, JOB_ID);

    CreateVersion.extractOptionalParamsFromRequestTopicRequest(mockRequest, requestDetails, false);

    assertEquals(requestDetails.getPartitioners(), expectedPartitioners);
    assertTrue(requestDetails.isSendStartOfPush());
    assertTrue(requestDetails.isSorted());
    assertTrue(requestDetails.isWriteComputeEnabled());
    assertEquals(requestDetails.getRewindTimeInSecondsOverride(), 120L);
    assertTrue(requestDetails.isDeferVersionSwap());
    assertEquals(requestDetails.getTargetedRegions(), "region-1");
    assertEquals(requestDetails.getRepushSourceVersion(), 5);
    assertEquals(requestDetails.getSourceGridFabric(), "grid-fabric");
    assertEquals(requestDetails.getCompressionDictionary(), "XYZ");

    // Test case 3: check that the certificate is set in the request details when access control is enabled
    HttpServletRequest mockHttpServletRequest = mock(HttpServletRequest.class);
    X509Certificate[] mockCertificates = { mock(X509Certificate.class) };
    when(mockHttpServletRequest.getAttribute(CONTROLLER_SSL_CERTIFICATE_ATTRIBUTE_NAME)).thenReturn(mockCertificates);
    when(mockRequest.raw()).thenReturn(mockHttpServletRequest);
    CreateVersion.extractOptionalParamsFromRequestTopicRequest(mockRequest, requestDetails, true);
    assertEquals(requestDetails.getCertificateInRequest(), mockCertificates[0]);

    // Test case 4: Invalid values for optional parameters
    when(mockRequest.queryParams(SEND_START_OF_PUSH)).thenReturn("notBoolean");
    when(mockRequest.queryParams(REWIND_TIME_IN_SECONDS_OVERRIDE)).thenReturn("invalidLong");

    requestDetails = new RequestTopicForPushRequest(CLUSTER_NAME, STORE_NAME, BATCH, JOB_ID);
    Request finalMockRequest = mockRequest;
    RequestTopicForPushRequest finalRequestDetails = requestDetails;
    VeniceHttpException e = expectThrows(
        VeniceHttpException.class,
        () -> CreateVersion.extractOptionalParamsFromRequestTopicRequest(finalMockRequest, finalRequestDetails, false));
    assertEquals(e.getHttpStatusCode(), HttpStatus.SC_BAD_REQUEST);
  }

  @Test
  public void testVerifyAndConfigurePartitionerSettings() {
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);

    VersionCreationResponse response = new VersionCreationResponse();
    PartitionerConfig storePartitionerConfig = mock(PartitionerConfig.class);
    when(storePartitionerConfig.getPartitionerClass()).thenReturn("f.q.c.n.DefaultPartitioner");

    // Test Case 1: Null partitionersFromRequest (should pass)
    try {
      createVersion.verifyAndConfigurePartitionerSettings(storePartitionerConfig, null, response);
    } catch (Exception e) {
      fail("Null partitionersFromRequest should not throw an exception.");
    }
    assertEquals(response.getPartitionerClass(), "f.q.c.n.DefaultPartitioner");

    // Test Case 2: Empty partitionersFromRequest (should pass)
    response = new VersionCreationResponse();
    Set<String> partitionersFromRequest = Collections.emptySet();
    try {
      createVersion.verifyAndConfigurePartitionerSettings(storePartitionerConfig, partitionersFromRequest, response);
    } catch (Exception e) {
      fail("Empty partitionersFromRequest should not throw an exception.");
    }
    assertEquals(response.getPartitionerClass(), "f.q.c.n.DefaultPartitioner");

    // Test Case 3: Matching partitioner in partitionersFromRequest (should pass)
    response = new VersionCreationResponse();
    partitionersFromRequest = new HashSet<>(Arrays.asList("f.q.c.n.DefaultPartitioner", "f.q.c.n.CustomPartitioner"));
    try {
      createVersion.verifyAndConfigurePartitionerSettings(storePartitionerConfig, partitionersFromRequest, response);
    } catch (Exception e) {
      fail("Matching partitioner should not throw an exception.");
    }
    assertEquals(response.getPartitionerClass(), "f.q.c.n.DefaultPartitioner");

    // Test Case 4: Non-matching partitioner in partitionersFromRequest (should throw exception)
    final VersionCreationResponse finalResponse = new VersionCreationResponse();
    partitionersFromRequest = new HashSet<>(Collections.singletonList("f.q.c.n.CustomPartitioner"));
    Set<String> finalPartitionersFromRequest = partitionersFromRequest;
    Exception e = expectThrows(
        VeniceException.class,
        () -> createVersion.verifyAndConfigurePartitionerSettings(
            storePartitionerConfig,
            finalPartitionersFromRequest,
            finalResponse));
    assertTrue(e.getMessage().contains("cannot be found"));
  }

  @Test
  public void testDetermineResponseTopic() {
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);

    String storeName = "test_store";
    String vtName = Version.composeKafkaTopic(storeName, 1);
    String rtName = storeName + Version.REAL_TIME_TOPIC_SUFFIX;
    String separateRtName = rtName + Utils.SEPARATE_TOPIC_SUFFIX;

    RequestTopicForPushRequest request = new RequestTopicForPushRequest("v0", storeName, INCREMENTAL, "JOB_ID");

    // Test Case: PushType.INCREMENTAL with separate real-time topic enabled
    HybridStoreConfig mockHybridConfig = mock(HybridStoreConfig.class);
    when(mockHybridConfig.getRealTimeTopicName()).thenReturn(rtName);
    Version mockVersion1 = mock(Version.class);
    when(mockVersion1.getHybridStoreConfig()).thenReturn(mockHybridConfig);
    when(mockVersion1.kafkaTopicName()).thenReturn(vtName);
    when(mockVersion1.isSeparateRealTimeTopicEnabled()).thenReturn(true);
    when(mockVersion1.getStoreName()).thenReturn(storeName);
    request.setSeparateRealTimeTopicEnabled(true);
    String result1 = createVersion.determineResponseTopic(storeName, mockVersion1, request);
    assertEquals(result1, separateRtName);

    // Test Case: PushType.INCREMENTAL with separate real-time topic enabled, but the request does not have the separate
    // real-time topic flag
    mockVersion1 = mock(Version.class);
    when(mockVersion1.getStoreName()).thenReturn(storeName);
    when(mockVersion1.getHybridStoreConfig()).thenReturn(mockHybridConfig);
    when(mockVersion1.kafkaTopicName()).thenReturn(vtName);
    when(mockVersion1.isSeparateRealTimeTopicEnabled()).thenReturn(true);
    when(mockVersion1.getStoreName()).thenReturn(storeName);
    when(mockVersion1.isHybrid()).thenReturn(true);
    request.setSeparateRealTimeTopicEnabled(false);
    result1 = createVersion.determineResponseTopic(storeName, mockVersion1, request);
    assertEquals(result1, rtName);

    // Test Case: PushType.INCREMENTAL without separate real-time topic enabled
    Version mockVersion2 = mock(Version.class);
    when(mockVersion2.getHybridStoreConfig()).thenReturn(mockHybridConfig);
    when(mockVersion2.getStoreName()).thenReturn(storeName);
    when(mockVersion2.kafkaTopicName()).thenReturn(vtName);
    when(mockVersion2.isSeparateRealTimeTopicEnabled()).thenReturn(true);
    when(mockVersion2.isHybrid()).thenReturn(true);
    request = new RequestTopicForPushRequest("v0", storeName, INCREMENTAL, "JOB_ID");
    String result2 = createVersion.determineResponseTopic(storeName, mockVersion2, request);
    assertEquals(result2, rtName);

    // Test Case: PushType.STREAM
    Version mockVersion3 = mock(Version.class);
    when(mockVersion3.getHybridStoreConfig()).thenReturn(mockHybridConfig);
    when(mockVersion3.getStoreName()).thenReturn(storeName);
    when(mockVersion3.kafkaTopicName()).thenReturn(vtName);
    when(mockVersion3.isHybrid()).thenReturn(true);
    request = new RequestTopicForPushRequest("v0", storeName, STREAM, "JOB_ID");
    String result3 = createVersion.determineResponseTopic(storeName, mockVersion3, request);
    assertEquals(result3, rtName);

    // Test Case: PushType.BATCH
    Version mockVersion4 = mock(Version.class);
    when(mockVersion4.kafkaTopicName()).thenReturn(vtName);
    request = new RequestTopicForPushRequest("v0", storeName, BATCH, "JOB_ID");
    assertEquals(createVersion.determineResponseTopic(storeName, mockVersion4, request), vtName);
  }

  @Test
  public void testGetCompressionStrategy() {
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);

    // Test Case 1: Real-time topic returns NO_OP
    Version mockVersion1 = mock(Version.class);
    String responseTopic1 = Utils.composeRealTimeTopic("test_store", 1);
    CompressionStrategy result1 = createVersion.getCompressionStrategy(mockVersion1, responseTopic1);
    assertEquals(result1, CompressionStrategy.NO_OP);

    // Test Case 2: Non-real-time topic returns version's compression strategy
    Version mockVersion2 = mock(Version.class);
    String responseTopic2 = Version.composeKafkaTopic("test_store", 1);
    when(mockVersion2.getCompressionStrategy()).thenReturn(CompressionStrategy.GZIP);
    CompressionStrategy result2 = createVersion.getCompressionStrategy(mockVersion2, responseTopic2);
    assertEquals(result2, CompressionStrategy.GZIP);
  }

  @Test
  public void testConfigureSourceFabric() {
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);

    // Test Case 1: Native replication enabled and non-incremental push type
    Admin mockAdmin1 = mock(Admin.class);
    Version mockVersion1 = mock(Version.class);
    Lazy<Boolean> mockLazy1 = mock(Lazy.class);
    RequestTopicForPushRequest mockRequest1 = mock(RequestTopicForPushRequest.class);
    VersionCreationResponse mockResponse1 = new VersionCreationResponse();

    when(mockVersion1.isNativeReplicationEnabled()).thenReturn(true);
    when(mockVersion1.getPushStreamSourceAddress()).thenReturn("bootstrapServer1");
    when(mockVersion1.getNativeReplicationSourceFabric()).thenReturn("sourceFabric1");
    when(mockRequest1.getPushType()).thenReturn(BATCH);

    createVersion.configureSourceFabric(mockAdmin1, mockVersion1, mockLazy1, mockRequest1, mockResponse1);

    assertEquals(mockResponse1.getKafkaBootstrapServers(), "bootstrapServer1");
    assertEquals(mockResponse1.getKafkaSourceRegion(), "sourceFabric1");

    // Test Case 2: Native replication enabled with null PushStreamSourceAddress
    Admin mockAdmin2 = mock(Admin.class);
    Version mockVersion2 = mock(Version.class);
    Lazy<Boolean> mockLazy2 = mock(Lazy.class);
    RequestTopicForPushRequest mockRequest2 = mock(RequestTopicForPushRequest.class);
    VersionCreationResponse mockResponse2 = new VersionCreationResponse();

    when(mockVersion2.isNativeReplicationEnabled()).thenReturn(true);
    when(mockVersion2.getPushStreamSourceAddress()).thenReturn(null);
    when(mockVersion2.getNativeReplicationSourceFabric()).thenReturn("sourceFabric2");
    when(mockRequest2.getPushType()).thenReturn(BATCH);

    createVersion.configureSourceFabric(mockAdmin2, mockVersion2, mockLazy2, mockRequest2, mockResponse2);

    assertNull(mockResponse2.getKafkaBootstrapServers());
    assertEquals(mockResponse2.getKafkaSourceRegion(), "sourceFabric2");

    // Test Case 3: Incremental push with parent admin and override source region
    Admin mockAdmin3 = mock(Admin.class);
    Version mockVersion3 = mock(Version.class);
    Lazy<Boolean> mockLazy3 = mock(Lazy.class);
    RequestTopicForPushRequest mockRequest3 = mock(RequestTopicForPushRequest.class);
    VersionCreationResponse mockResponse3 = new VersionCreationResponse();

    when(mockAdmin3.isParent()).thenReturn(true);
    when(mockVersion3.isNativeReplicationEnabled()).thenReturn(true);
    when(mockRequest3.getPushType()).thenReturn(INCREMENTAL);
    when(mockRequest3.getClusterName()).thenReturn("testCluster");
    when(mockRequest3.getStoreName()).thenReturn("testStore");
    when(mockRequest3.getEmergencySourceRegion()).thenReturn("emergencyRegion");
    when(mockRequest3.getSourceGridFabric()).thenReturn("gridFabric");
    when(mockLazy3.get()).thenReturn(true);

    when(mockAdmin3.getPubSubBootstrapServersForRegion("emergencyRegion")).thenReturn("emergencyRegionAddress");

    createVersion.configureSourceFabric(mockAdmin3, mockVersion3, mockLazy3, mockRequest3, mockResponse3);

    assertEquals(mockResponse3.getKafkaBootstrapServers(), "emergencyRegionAddress");

    // No specific assertions here since `overrideSourceRegionAddressForIncrementalPushJob` is mocked,
    // but we can verify if the mock was called with appropriate parameters.
    verify(mockAdmin3, times(1)).isParent();
  }

  @Test
  public void testHandleStreamPushTypeInParentController() {
    Admin admin = mock(Admin.class);
    Store store = mock(Store.class);
    when(store.getName()).thenReturn(STORE_NAME);
    RequestTopicForPushRequest request = new RequestTopicForPushRequest("CLUSTER_NAME", STORE_NAME, STREAM, "JOB_ID");
    VersionCreationResponse response = new VersionCreationResponse();

    when(admin.isParent()).thenReturn(true);
    CreateVersion createVersionNotOk = new CreateVersion(true, Optional.of(accessClient), false);
    VeniceException ex = expectThrows(
        VeniceException.class,
        () -> createVersionNotOk.handleStreamPushType(admin, store, request, response));
    assertTrue(
        ex.getMessage().contains("Write operations to the parent region are not permitted with push type: STREAM"));
  }

  @Test(dataProvider = "True-and-False", dataProviderClass = DataProviderUtils.class)
  public void testHandleStreamPushTypeInChildController(boolean aaEnabled) {
    Admin admin = mock(Admin.class);
    Store store = mock(Store.class);
    when(store.getName()).thenReturn(STORE_NAME);
    RequestTopicForPushRequest request = new RequestTopicForPushRequest("CLUSTER_NAME", STORE_NAME, STREAM, "JOB_ID");
    VersionCreationResponse response = new VersionCreationResponse();
    CreateVersion createVersionOk = new CreateVersion(true, Optional.of(accessClient), false);

    // Case 1: No hybrid version
    when(admin.isParent()).thenReturn(false);
    when(store.isActiveActiveReplicationEnabled()).thenReturn(aaEnabled);
    when(admin.getReferenceVersionForStreamingWrites(anyString(), anyString(), anyString())).thenReturn(null);
    VeniceException ex = expectThrows(
        VeniceException.class,
        () -> createVersionOk.handleStreamPushType(admin, store, request, response));
    assertTrue(ex.getMessage().contains("No hybrid version found"), "Got: " + ex.getMessage());

    // Case 2: There is a hybrid version
    Version mockVersion = mock(Version.class);
    when(mockVersion.getStoreName()).thenReturn(STORE_NAME);
    when(mockVersion.getPartitionCount()).thenReturn(42);
    when(admin.isParent()).thenReturn(false);
    when(admin.getReferenceVersionForStreamingWrites(anyString(), anyString(), anyString())).thenReturn(mockVersion);
    createVersionOk.handleStreamPushType(admin, store, request, response);
    assertEquals(response.getPartitions(), 42);
    assertEquals(response.getCompressionStrategy(), CompressionStrategy.NO_OP);
    assertEquals(response.getKafkaTopic(), Utils.getRealTimeTopicName(mockVersion));
    assertNull(
        response.getKafkaBootstrapServers(),
        "Bootstrap servers should not be set when source grid fabric is null");
  }

  @Test
  public void testHandleStreamPushTypeWithSourceGridFabric() {
    Admin admin = mock(Admin.class);
    Store store = mock(Store.class);
    when(store.getName()).thenReturn(STORE_NAME);
    String clusterName = "CLUSTER_NAME";
    String sourceGridFabric = "dc-source";
    String sourceBootstrapServers = "source.kafka.bootstrap.com:9092";

    RequestTopicForPushRequest request = new RequestTopicForPushRequest(clusterName, STORE_NAME, STREAM, "JOB_ID");
    request.setSourceGridFabric(sourceGridFabric);

    VersionCreationResponse response = new VersionCreationResponse();
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);

    Version mockVersion = mock(Version.class);
    when(mockVersion.isActiveActiveReplicationEnabled()).thenReturn(true);
    when(mockVersion.getStoreName()).thenReturn(STORE_NAME);
    when(mockVersion.getPartitionCount()).thenReturn(42);
    when(admin.isParent()).thenReturn(false);
    when(admin.getReferenceVersionForStreamingWrites(clusterName, STORE_NAME, "JOB_ID")).thenReturn(mockVersion);

    // Mock controller config to enable the feature
    VeniceControllerClusterConfig mockConfig = mock(VeniceControllerClusterConfig.class);
    when(mockConfig.isEnableStreamPushSourceGridFabricOverride()).thenReturn(true);
    when(admin.getControllerConfig(clusterName)).thenReturn(mockConfig);
    when(admin.getPubSubBootstrapServersForRegion(sourceGridFabric)).thenReturn(sourceBootstrapServers);

    // Execute
    createVersion.handleStreamPushType(admin, store, request, response);

    // Verify
    assertEquals(response.getPartitions(), 42);
    assertEquals(response.getCompressionStrategy(), CompressionStrategy.NO_OP);
    assertEquals(response.getKafkaTopic(), Utils.getRealTimeTopicName(mockVersion));
    assertEquals(
        response.getKafkaBootstrapServers(),
        sourceBootstrapServers,
        "Bootstrap servers should be overridden when source grid fabric is set and feature is enabled");
    verify(admin).getPubSubBootstrapServersForRegion(sourceGridFabric);
  }

  @Test
  public void testHandleStreamPushTypeWithSourceGridFabricNotFound() {
    Admin admin = mock(Admin.class);
    Store store = mock(Store.class);
    when(store.getName()).thenReturn(STORE_NAME);
    String clusterName = "CLUSTER_NAME";
    String sourceGridFabric = "dc-unknown";

    RequestTopicForPushRequest request = new RequestTopicForPushRequest(clusterName, STORE_NAME, STREAM, "JOB_ID");
    request.setSourceGridFabric(sourceGridFabric);

    VersionCreationResponse response = new VersionCreationResponse();
    response.setKafkaBootstrapServers("default.bootstrap.servers:9092");
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);

    Version mockVersion = mock(Version.class);
    when(mockVersion.getStoreName()).thenReturn(STORE_NAME);
    when(mockVersion.getPartitionCount()).thenReturn(42);
    when(admin.isParent()).thenReturn(false);
    when(admin.getReferenceVersionForStreamingWrites(clusterName, STORE_NAME, "JOB_ID")).thenReturn(mockVersion);

    // Mock controller config to enable the feature
    VeniceControllerClusterConfig mockConfig = mock(VeniceControllerClusterConfig.class);
    when(mockConfig.isEnableStreamPushSourceGridFabricOverride()).thenReturn(true);
    when(admin.getControllerConfig(clusterName)).thenReturn(mockConfig);
    when(admin.getPubSubBootstrapServersForRegion(sourceGridFabric)).thenReturn(null);

    // Execute - should not throw exception, just log error and use default bootstrap servers
    createVersion.handleStreamPushType(admin, store, request, response);

    // Verify that bootstrap servers were not overridden when source region address is not found
    assertEquals(
        response.getKafkaBootstrapServers(),
        "default.bootstrap.servers:9092",
        "Bootstrap servers should not be overridden when source grid fabric address is not found");
    assertEquals(response.getPartitions(), 42);
    assertEquals(response.getCompressionStrategy(), CompressionStrategy.NO_OP);
    assertEquals(response.getKafkaTopic(), Utils.getRealTimeTopicName(mockVersion));
  }

  @Test
  public void testHandleStreamPushTypeWithSourceGridFabricFeatureDisabled() {
    Admin admin = mock(Admin.class);
    Store store = mock(Store.class);
    when(store.getName()).thenReturn(STORE_NAME);
    String clusterName = "CLUSTER_NAME";
    String sourceGridFabric = "dc-source";

    RequestTopicForPushRequest request = new RequestTopicForPushRequest(clusterName, STORE_NAME, STREAM, "JOB_ID");
    request.setSourceGridFabric(sourceGridFabric);

    VersionCreationResponse response = new VersionCreationResponse();
    response.setKafkaBootstrapServers("default.bootstrap.servers:9092");
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);

    Version mockVersion = mock(Version.class);
    when(mockVersion.getStoreName()).thenReturn(STORE_NAME);
    when(mockVersion.getPartitionCount()).thenReturn(42);
    when(admin.isParent()).thenReturn(false);
    when(admin.getReferenceVersionForStreamingWrites(clusterName, STORE_NAME, "JOB_ID")).thenReturn(mockVersion);

    // Mock controller config with feature disabled
    VeniceControllerClusterConfig mockConfig = mock(VeniceControllerClusterConfig.class);
    when(mockConfig.isEnableStreamPushSourceGridFabricOverride()).thenReturn(false);
    when(admin.getControllerConfig(clusterName)).thenReturn(mockConfig);

    // Execute
    createVersion.handleStreamPushType(admin, store, request, response);

    // Verify that bootstrap servers were not overridden when feature is disabled
    assertEquals(
        response.getKafkaBootstrapServers(),
        "default.bootstrap.servers:9092",
        "Bootstrap servers should not be overridden when feature is disabled");
    assertEquals(response.getPartitions(), 42);
    assertEquals(response.getCompressionStrategy(), CompressionStrategy.NO_OP);
    assertEquals(response.getKafkaTopic(), Utils.getRealTimeTopicName(mockVersion));

    // Verify getPubSubBootstrapServersForRegion was never called
    verify(admin, never()).getPubSubBootstrapServersForRegion(anyString());
  }

  @Test
  public void testGetActiveActiveReplicationCheck() {
    Admin admin = mock(Admin.class);
    Store store = mock(Store.class);
    String clusterName = "testCluster";
    String storeName = "testStore";
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);

    // Case 1: Admin is parent, store has AA replication, and AA replication is enabled in all regions
    when(admin.isParent()).thenReturn(true);
    when(store.isActiveActiveReplicationEnabled()).thenReturn(true);
    when(admin.isActiveActiveReplicationEnabledInAllRegion(clusterName, storeName, true)).thenReturn(true);

    Lazy<Boolean> check = createVersion.getActiveActiveReplicationCheck(admin, store, clusterName, storeName, true);
    assertTrue(check.get(), "Expected AA replication check to return true");

    // Case 2: Admin is not parent
    when(admin.isParent()).thenReturn(false);
    check = createVersion.getActiveActiveReplicationCheck(admin, store, clusterName, storeName, true);
    assertFalse(check.get(), "Expected AA replication check to return false as admin is not parent");

    // Case 3: Store does not have AA replication enabled
    when(admin.isParent()).thenReturn(true);
    when(store.isActiveActiveReplicationEnabled()).thenReturn(false);
    check = createVersion.getActiveActiveReplicationCheck(admin, store, clusterName, storeName, true);
    assertFalse(check.get(), "Expected AA replication check to return false as store does not have AA replication");
  }

  @Test
  public void testApplyConfigBasedOnReplication() {
    Lazy<Boolean> isAARCheckEnabled = Lazy.of(() -> true);
    String configType = "TestConfig";
    String configValue = "TestValue";
    String storeName = "testStore";

    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);

    // Case 1: Config is applied as AA replication is enabled
    String result = createVersion.applyConfigBasedOnReplication(configType, configValue, storeName, isAARCheckEnabled);
    assertEquals(result, configValue, "Expected config to be applied as AA replication is enabled");

    // Case 2: Config is ignored as AA replication is disabled
    isAARCheckEnabled = Lazy.of(() -> false);
    result = createVersion.applyConfigBasedOnReplication(configType, configValue, storeName, isAARCheckEnabled);
    assertNull(result, "Expected config to be ignored as AA replication is disabled");

    // Case 3: Config value is null
    result = createVersion.applyConfigBasedOnReplication(configType, null, storeName, isAARCheckEnabled);
    assertNull(result, "Expected config to remain null when input configValue is null");
  }

  @Test
  public void testHandleNonStreamPushType() {
    String clusterName = "testCluster";
    String storeName = "testStore";
    String pushJobId = "pushJob123";
    int versionNumber = 11;
    Version.PushType pushType = INCREMENTAL;
    int computedPartitionCount = 10;
    Admin admin = mock(Admin.class);
    Store store = mock(Store.class);
    RequestTopicForPushRequest request = new RequestTopicForPushRequest(clusterName, storeName, pushType, pushJobId);
    VersionCreationResponse response = new VersionCreationResponse();
    CreateVersion createVersion = new CreateVersion(true, Optional.of(accessClient), false);
    Lazy<Boolean> isActiveActiveReplicationEnabledInAllRegions = Lazy.of(() -> true);

    // Mock admin methods
    when(admin.whetherEnableBatchPushFromAdmin(clusterName, storeName)).thenReturn(true);
    when(admin.calculateNumberOfPartitions(clusterName, storeName)).thenReturn(computedPartitionCount);

    Version version = mock(Version.class);
    when(version.getStoreName()).thenReturn(storeName);
    when(version.getPartitionCount()).thenReturn(computedPartitionCount);
    when(version.getNumber()).thenReturn(versionNumber);

    when(
        admin.incrementVersionIdempotent(
            clusterName,
            storeName,
            request.getPushJobId(),
            computedPartitionCount,
            response.getReplicas(),
            pushType,
            request.isSendStartOfPush(),
            request.isSorted(),
            request.getCompressionDictionary(),
            Optional.ofNullable(request.getSourceGridFabric()),
            Optional.ofNullable(request.getCertificateInRequest()),
            request.getRewindTimeInSecondsOverride(),
            -1,
            Optional.ofNullable(request.getEmergencySourceRegion()),
            request.isDeferVersionSwap(),
            request.getTargetedRegions(),
            request.getRepushSourceVersion(),
            request.getRepushTtlSeconds()))
        .thenReturn(version);

    when(createVersion.getCompressionStrategy(version, "testStore_v1")).thenReturn(CompressionStrategy.NO_OP);

    // Case 1: Happy Path - All validations pass
    createVersion
        .handleNonStreamPushType(admin, store, request, response, isActiveActiveReplicationEnabledInAllRegions);
    assertEquals(response.getPartitions(), computedPartitionCount, "Expected partition count to match.");
    assertEquals(response.getVersion(), versionNumber, "Expected version number to match.");
    assertEquals(response.getKafkaTopic(), "testStore_rt", "Expected Kafka topic to match.");
    assertEquals(
        response.getCompressionStrategy(),
        CompressionStrategy.NO_OP,
        "Expected compression strategy to be NO_OP.");

    // Case 2: Batch push is not enabled
    when(admin.whetherEnableBatchPushFromAdmin(clusterName, storeName)).thenReturn(false);
    VeniceUnsupportedOperationException ex1 = expectThrows(
        VeniceUnsupportedOperationException.class,
        () -> createVersion
            .handleNonStreamPushType(admin, store, request, response, isActiveActiveReplicationEnabledInAllRegions));
    assertTrue(ex1.getMessage().contains("Please push data to Venice Parent Colo instead"));

    // Case 3: Increment version fails
    doThrow(new VeniceException("Version creation failure")).when(admin)
        .incrementVersionIdempotent(
            clusterName,
            storeName,
            request.getPushJobId(),
            computedPartitionCount,
            response.getReplicas(),
            pushType,
            request.isSendStartOfPush(),
            request.isSorted(),
            request.getCompressionDictionary(),
            Optional.ofNullable(request.getSourceGridFabric()),
            Optional.ofNullable(request.getCertificateInRequest()),
            request.getRewindTimeInSecondsOverride(),
            -1,
            Optional.ofNullable(request.getEmergencySourceRegion()),
            request.isDeferVersionSwap(),
            request.getTargetedRegions(),
            request.getRepushSourceVersion(),
            request.getRepushTtlSeconds());

    when(admin.whetherEnableBatchPushFromAdmin(clusterName, storeName)).thenReturn(true);
    VeniceException ex2 = expectThrows(
        VeniceException.class,
        () -> createVersion
            .handleNonStreamPushType(admin, store, request, response, isActiveActiveReplicationEnabledInAllRegions));
    assertTrue(ex2.getMessage().contains("Version creation failure"), "Actual Message: " + ex2.getMessage());
  }

  // --- Degraded DC population tests ---

  @Test
  public void testPopulateDegradedDatacentersForBatchPush() {
    Admin admin = mock(Admin.class);
    RequestTopicForPushRequest request = new RequestTopicForPushRequest(CLUSTER_NAME, STORE_NAME, BATCH, JOB_ID);
    VersionCreationResponse response = new VersionCreationResponse();

    when(admin.isDegradedModeEnabled(CLUSTER_NAME)).thenReturn(true);
    Map<String, DegradedDcInfo> states = new HashMap<>();
    states.put("dc-1", new DegradedDcInfo(System.currentTimeMillis(), 60, "test-op"));
    when(admin.getDegradedDatacenters(CLUSTER_NAME)).thenReturn(states);

    CreateVersion.populateDegradedDatacenters(admin, request, response);

    assertNotNull(response.getDegradedDatacenters(), "degradedDatacenters should be populated for batch push");
    assertTrue(response.getDegradedDatacenters().contains("dc-1"));
  }

  @Test
  public void testPopulateDegradedDatacentersSkippedForIncrementalPush() {
    Admin admin = mock(Admin.class);
    RequestTopicForPushRequest request = new RequestTopicForPushRequest(CLUSTER_NAME, STORE_NAME, INCREMENTAL, JOB_ID);
    VersionCreationResponse response = new VersionCreationResponse();

    CreateVersion.populateDegradedDatacenters(admin, request, response);

    assertNull(response.getDegradedDatacenters(), "degradedDatacenters should NOT be set for incremental push");
    // getDegradedDatacenters should not be called for incremental pushes
    verify(admin, never()).getDegradedDatacenters(anyString());
  }

  @Test
  public void testPopulateDegradedDatacentersHandlesEmptyStates() {
    Admin admin = mock(Admin.class);
    RequestTopicForPushRequest request = new RequestTopicForPushRequest(CLUSTER_NAME, STORE_NAME, BATCH, JOB_ID);
    VersionCreationResponse response = new VersionCreationResponse();

    when(admin.isDegradedModeEnabled(CLUSTER_NAME)).thenReturn(true);
    when(admin.getDegradedDatacenters(CLUSTER_NAME)).thenReturn(java.util.Collections.emptyMap());

    CreateVersion.populateDegradedDatacenters(admin, request, response);

    assertNull(response.getDegradedDatacenters(), "degradedDatacenters should be null when no DCs are degraded");
  }

  @Test
  public void testEmptyPushThrowsNoStoreFoundException() throws Exception {
    CreateVersion createVersion = new CreateVersion(false, Optional.of(NoOpDynamicAccessController.INSTANCE), false);
    Route emptyPushRoute = createVersion.emptyPush(admin);

    when(request.queryParams(NAME)).thenReturn(STORE_NAME);
    when(request.queryParams(CLUSTER)).thenReturn(CLUSTER_NAME);
    when(request.queryParams(PUSH_JOB_ID)).thenReturn("pushJobId");
    when(admin.whetherEnableBatchPushFromAdmin(CLUSTER_NAME, STORE_NAME)).thenReturn(true);
    when(admin.getStore(CLUSTER_NAME, STORE_NAME)).thenReturn(null); // simulate missing store

    Object result = emptyPushRoute.handle(request, response);

    assertNotNull(result);
    verify(response).status(SC_NOT_FOUND);

    VersionCreationResponse versionCreateResponse =
        OBJECT_MAPPER.readValue(result.toString(), VersionCreationResponse.class);
    assertTrue(versionCreateResponse.isError(), "Expected error to be true");
  }

  @Test
  public void testEmptyPushCreatesNewVersionAndReturnsSuccess() throws Exception {
    CreateVersion createVersion = new CreateVersion(false, Optional.of(NoOpDynamicAccessController.INSTANCE), false);
    Route emptyPushRoute = createVersion.emptyPush(admin);

    // Required params
    when(request.queryParams(NAME)).thenReturn(STORE_NAME);
    when(request.queryParams(CLUSTER)).thenReturn(CLUSTER_NAME);
    when(request.queryParams(PUSH_JOB_ID)).thenReturn("pushJobId");

    // Admin behavior
    when(admin.whetherEnableBatchPushFromAdmin(CLUSTER_NAME, STORE_NAME)).thenReturn(true);
    when(admin.calculateNumberOfPartitions(CLUSTER_NAME, STORE_NAME)).thenReturn(2);
    when(admin.getReplicationFactor(CLUSTER_NAME, STORE_NAME)).thenReturn(3);

    // Store and version mock
    Store mockStore = mock(Store.class);
    Version mockVersion = mock(Version.class);
    when(mockStore.getVersions()).thenReturn(Collections.emptyList());
    when(admin.getStore(CLUSTER_NAME, STORE_NAME)).thenReturn(mockStore);
    when(admin.incrementVersionIdempotent(eq(CLUSTER_NAME), eq(STORE_NAME), eq("pushJobId"), eq(2), eq(3)))
        .thenReturn(mockVersion);

    when(mockVersion.getNumber()).thenReturn(2);
    when(mockVersion.kafkaTopicName()).thenReturn("testStore_v2");
    when(mockVersion.getPushStreamSourceAddress()).thenReturn("localhost:9092");

    // Execute
    Object result = emptyPushRoute.handle(request, response);
    VersionCreationResponse responseObj = OBJECT_MAPPER.readValue(result.toString(), VersionCreationResponse.class);

    // Assertions
    assertFalse(responseObj.isError());
    assertEquals(responseObj.getVersion(), 2);
    assertEquals(responseObj.getKafkaTopic(), "testStore_v2");
    assertEquals(responseObj.getKafkaBootstrapServers(), "localhost:9092");
    verify(admin).writeEndOfPush(CLUSTER_NAME, STORE_NAME, 2, true);
  }

  @Test
  public void testEmptyPushWithTheDuplicatePushJobIdSkipsSopAndEop() throws Exception {
    CreateVersion createVersion = new CreateVersion(false, Optional.of(NoOpDynamicAccessController.INSTANCE), false);
    Route emptyPushRoute = createVersion.emptyPush(admin);

    // Set up required query params
    when(request.queryParams(NAME)).thenReturn(STORE_NAME);
    when(request.queryParams(CLUSTER)).thenReturn(CLUSTER_NAME);
    when(request.queryParams(PUSH_JOB_ID)).thenReturn("pushJobId");

    // Admin config
    when(admin.whetherEnableBatchPushFromAdmin(CLUSTER_NAME, STORE_NAME)).thenReturn(true);
    when(admin.calculateNumberOfPartitions(CLUSTER_NAME, STORE_NAME)).thenReturn(2);
    when(admin.getReplicationFactor(CLUSTER_NAME, STORE_NAME)).thenReturn(3);

    // Mock version and store
    Version mockVersion = mock(Version.class);
    when(mockVersion.getNumber()).thenReturn(2);
    when(mockVersion.kafkaTopicName()).thenReturn("testStore_v2");
    when(mockVersion.getPushStreamSourceAddress()).thenReturn("localhost:9092");

    Store mockStore = mock(Store.class);
    when(mockStore.getVersions()).thenReturn(Collections.singletonList(mockVersion));
    when(admin.getStore(CLUSTER_NAME, STORE_NAME)).thenReturn(mockStore);

    // Simulate version already exists
    when(admin.incrementVersionIdempotent(CLUSTER_NAME, STORE_NAME, "pushJobId", 2, 3)).thenReturn(mockVersion);

    // Execute
    Object result = emptyPushRoute.handle(request, response);
    VersionCreationResponse responseObj = OBJECT_MAPPER.readValue(result.toString(), VersionCreationResponse.class);

    // Assertions
    assertFalse(responseObj.isError());
    assertEquals(responseObj.getVersion(), 2);
    assertEquals(responseObj.getKafkaTopic(), "testStore_v2");
    assertEquals(responseObj.getKafkaBootstrapServers(), "localhost:9092");

    // SOP and EOP should NOT be written
    verify(admin, never()).writeEndOfPush(any(), any(), anyInt(), anyBoolean());
  }

  @Test
  public void testWriteEndOfPushWithPartitionRecordCounts() throws Exception {
    CreateVersion createVersion = new CreateVersion(false, Optional.of(NoOpDynamicAccessController.INSTANCE), false);
    Route writeEopRoute = createVersion.writeEndOfPush(admin);

    when(request.queryParams(NAME)).thenReturn(STORE_NAME);
    when(request.queryParams(CLUSTER)).thenReturn(CLUSTER_NAME);
    when(request.queryParams("version")).thenReturn("3");
    when(request.queryParams(PARTITION_RECORD_COUNTS)).thenReturn("{\"0\":100,\"1\":200,\"2\":50}");

    Object result = writeEopRoute.handle(request, response);
    assertNotNull(result);

    // Verify the new overload with partition counts was called
    Map<Integer, Long> expectedCounts = new HashMap<>();
    expectedCounts.put(0, 100L);
    expectedCounts.put(1, 200L);
    expectedCounts.put(2, 50L);
    verify(admin).writeEndOfPush(CLUSTER_NAME, STORE_NAME, 3, false, expectedCounts);
    verify(admin, never()).writeEndOfPush(CLUSTER_NAME, STORE_NAME, 3, false);
  }

  @Test
  public void testWriteEndOfPushWithoutPartitionRecordCounts() throws Exception {
    CreateVersion createVersion = new CreateVersion(false, Optional.of(NoOpDynamicAccessController.INSTANCE), false);
    Route writeEopRoute = createVersion.writeEndOfPush(admin);

    when(request.queryParams(NAME)).thenReturn(STORE_NAME);
    when(request.queryParams(CLUSTER)).thenReturn(CLUSTER_NAME);
    when(request.queryParams("version")).thenReturn("3");
    when(request.queryParams(PARTITION_RECORD_COUNTS)).thenReturn(null);

    Object result = writeEopRoute.handle(request, response);
    assertNotNull(result);

    // Route always calls the 5-arg overload now; absent partition counts -> empty map
    verify(admin).writeEndOfPush(CLUSTER_NAME, STORE_NAME, 3, false, Collections.emptyMap());
    verify(admin, never()).writeEndOfPush(anyString(), anyString(), anyInt(), anyBoolean());
  }

  @Test
  public void testWriteEndOfPushWithEmptyPartitionRecordCounts() throws Exception {
    CreateVersion createVersion = new CreateVersion(false, Optional.of(NoOpDynamicAccessController.INSTANCE), false);
    Route writeEopRoute = createVersion.writeEndOfPush(admin);

    when(request.queryParams(NAME)).thenReturn(STORE_NAME);
    when(request.queryParams(CLUSTER)).thenReturn(CLUSTER_NAME);
    when(request.queryParams("version")).thenReturn("3");
    when(request.queryParams(PARTITION_RECORD_COUNTS)).thenReturn("");

    Object result = writeEopRoute.handle(request, response);
    assertNotNull(result);

    // Empty string -> empty map -> still routes through the 5-arg overload
    verify(admin).writeEndOfPush(CLUSTER_NAME, STORE_NAME, 3, false, Collections.emptyMap());
    verify(admin, never()).writeEndOfPush(anyString(), anyString(), anyInt(), anyBoolean());
  }
}
