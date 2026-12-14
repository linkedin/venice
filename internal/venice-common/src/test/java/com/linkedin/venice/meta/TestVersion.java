package com.linkedin.venice.meta;

import static com.linkedin.venice.meta.Version.VENICE_COMPLIANCE_PUSH_ID_PREFIX;
import static com.linkedin.venice.meta.Version.VENICE_TTL_RE_PUSH_PUSH_ID_PREFIX;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.exceptions.VeniceNoHelixResourceException;
import com.linkedin.venice.meta.Version.PushType;
import com.linkedin.venice.stats.dimensions.VenicePushJobSource;
import com.linkedin.venice.utils.ObjectMapperFactory;
import com.linkedin.venice.utils.Utils;
import java.io.IOException;
import org.apache.http.HttpStatus;
import org.testng.Assert;
import org.testng.annotations.Test;


/**
 * Created by mwise on 5/9/16.
 */
public class TestVersion {
  private static final ObjectMapper OBJECT_MAPPER = ObjectMapperFactory.getInstance();

  private static final String OLD_SERIALIZED =
      "{\"storeName\":\"store-1492637190910-78714331\",\"number\":17,\"createdTime\":1492637190912,\"status\":\"STARTED\"}";
  private static final String EXTRA_FIELD_SERIALIZED =
      "{\"storeName\":\"store-1492637190910-12345678\",\"number\":17,\"createdTime\":1492637190912,\"status\":\"STARTED\",\"extraField\":\"12345\"}";
  private static final String MISSING_FIELD_SERIALIZED =
      "{\"storeName\":\"store-missing\",\"number\":17,\"createdTime\":1492637190912}"; // no status

  @Test
  public void identifiesValidTopicNames() {
    String goodTopic = "my_very_good_store_v4";
    assertTrue(Version.isVersionTopic(goodTopic), goodTopic + " should parse as a valid store-version topic");

    String badTopic = "__consumer_offsets";
    assertFalse(Version.isVersionTopic(badTopic), badTopic + " must not parse as a valid store-version topic");

    String badTopic2 = "myStore_v1_rt";
    assertFalse(Version.isVersionTopic(badTopic2), badTopic2 + " must not parse as a valid store-version topic");

    String badTopic3 = "myStore_v1_rt_sep";
    assertFalse(Version.isVersionTopic(badTopic3), badTopic3 + " must not parse as a valid store-version topic");
  }

  @Test
  public void serializes() throws IOException {
    String storeName = Utils.getUniqueString("store");
    int versionNumber = 17;
    Version version = new VersionImpl(storeName, versionNumber);
    String serialized = OBJECT_MAPPER.writeValueAsString(version);
    assertTrue(serialized.contains(storeName));
  }

  /**
   * This tests that the deserialization works with extra fields and with missing fields.  In other words it tests
   * that we can add fields to this object and still maintain cross version compatibility in our components
   * @throws IOException
   */
  @Test
  public void deserializeWithWrongFields() throws IOException {
    Version oldParsedVersion = OBJECT_MAPPER.readValue(OLD_SERIALIZED, Version.class);
    assertEquals(oldParsedVersion.getStoreName(), "store-1492637190910-78714331");

    Version newParsedVersion = OBJECT_MAPPER.readValue(EXTRA_FIELD_SERIALIZED, Version.class);
    assertEquals(newParsedVersion.getStoreName(), "store-1492637190910-12345678");

    Version legacyParsedVersion = OBJECT_MAPPER.readValue(MISSING_FIELD_SERIALIZED, Version.class);
    assertEquals(legacyParsedVersion.getStoreName(), "store-missing");
    assertNotNull(legacyParsedVersion.getPushJobId()); // missing final field can still deserialize, just gets
                                                       // arbitrary value from constructor
  }

  @Test
  public void testTargetRegionPromotedDefaultsFalse() {
    Version version = new VersionImpl("store", 1, "pushJob");
    assertFalse(version.isTargetRegionPromoted());
  }

  @Test
  public void testTargetRegionPromotedGetterSetter() {
    Version version = new VersionImpl("store", 1, "pushJob");
    version.setTargetRegionPromoted(true);
    assertTrue(version.isTargetRegionPromoted());

    version.setTargetRegionPromoted(false);
    assertFalse(version.isTargetRegionPromoted());
  }

  @Test
  public void testCloneVersionCopiesTargetRegionPromoted() {
    Version original = new VersionImpl("store", 1, "pushJob");
    original.setTargetRegionPromoted(true);

    Version clone = original.cloneVersion();
    assertTrue(clone.isTargetRegionPromoted());
  }

  @Test
  public void testTargetRegionPromotedDeserializesFromLegacyBlobWithoutField() throws IOException {
    // Blobs without the field should deserialize to false (Avro default).
    Version parsed = OBJECT_MAPPER.readValue(OLD_SERIALIZED, Version.class);
    assertFalse(parsed.isTargetRegionPromoted());
  }

  @Test
  public void testParseStoreFromRealTimeTopic() {
    String validRealTimeTopic = "abc_rt";
    String validSeparateRealTimeTopic = Utils.getSeparateRealTimeTopicName(validRealTimeTopic);
    assertEquals(Version.parseStoreFromRealTimeTopic(validRealTimeTopic), "abc");
    assertEquals(Version.parseStoreFromRealTimeTopic(validSeparateRealTimeTopic), "abc");

    String validRealTimeTopic2 = Utils.composeRealTimeTopic("abc", 1);
    String validSeparateRealTimeTopic2 = Utils.getSeparateRealTimeTopicName(validRealTimeTopic2);
    assertEquals(Version.parseStoreFromRealTimeTopic(validRealTimeTopic2), "abc");
    assertEquals(Version.parseStoreFromRealTimeTopic(validSeparateRealTimeTopic2), "abc");

    String validRealTimeTopic3 = Utils.composeRealTimeTopic("abc_v", 1);
    String validSeparateRealTimeTopic3 = Utils.getSeparateRealTimeTopicName(validRealTimeTopic3);
    assertEquals(Version.parseStoreFromRealTimeTopic(validRealTimeTopic3), "abc_v");
    assertEquals(Version.parseStoreFromRealTimeTopic(validSeparateRealTimeTopic3), "abc_v");

    String validRealTimeTopic4 = Utils.composeRealTimeTopic("abc_v1", 1);
    String validSeparateRealTimeTopic4 = Utils.getSeparateRealTimeTopicName(validRealTimeTopic4);
    assertEquals(Version.parseStoreFromRealTimeTopic(validRealTimeTopic4), "abc_v1");
    assertEquals(Version.parseStoreFromRealTimeTopic(validSeparateRealTimeTopic4), "abc_v1");

    String invalidRealTimeTopic = "abc";
    try {
      Version.parseStoreFromRealTimeTopic(invalidRealTimeTopic);
      Assert.fail("VeniceException should be thrown for invalid real-time topic");
    } catch (VeniceException e) {

    }
    String invalidSeparateRealTimeTopic = Utils.getSeparateRealTimeTopicName(invalidRealTimeTopic);
    try {
      Version.parseStoreFromRealTimeTopic(invalidSeparateRealTimeTopic);
      Assert.fail("VeniceException should be thrown for invalid real-time topic");
    } catch (VeniceException e) {

    }

    String invalidRealTimeTopic2 = "_v1_rt";
    try {
      Version.parseStoreFromRealTimeTopic(invalidRealTimeTopic2);
      Assert.fail("VeniceException should be thrown for invalid real-time topic");
    } catch (VeniceException e) {

    }

    String invalidSeparateRealTimeTopic2 = Utils.getSeparateRealTimeTopicName("_v1_rt");
    try {
      Version.parseStoreFromRealTimeTopic(invalidSeparateRealTimeTopic2);
      Assert.fail("VeniceException should be thrown for invalid real-time topic");
    } catch (VeniceException e) {

    }
  }

  private void verifyTopic(String topic, boolean isVT, boolean isRT, boolean isVersioned, boolean isSeparateTopic) {
    assertEquals(Version.isVersionTopic(topic), isVT, topic);
    assertEquals(Version.isRealTimeTopic(topic), isRT, topic);
    assertEquals(Version.isATopicThatIsVersioned(topic), isVersioned, topic);
    assertEquals(Version.isIncrementalPushTopic(topic), isSeparateTopic, topic);
  }

  @Test
  public void testIsTopic() {
    verifyTopic("abc_rt", false, true, false, false);
    verifyTopic("abc", false, false, false, false);
    verifyTopic("abc_v12df", false, false, false, false);
    verifyTopic("abc_v123", true, false, true, false);
    verifyTopic("abc_v1", true, false, true, false);
    verifyTopic("abc_v1_sr", false, false, false, false);
    verifyTopic("abc_mv", false, false, true, false);
    verifyTopic("abc_rt_v1", false, true, false, false);
    verifyTopic("abc_rt_v1_sep", false, true, false, true);
  }

  @Test
  public void testPushId() {
    String pushId = VENICE_TTL_RE_PUSH_PUSH_ID_PREFIX + System.currentTimeMillis();
    assertTrue(Version.isPushIdTTLRePush(pushId));
    String regularPushWithRePushId =
        Version.generateRegularPushWithTTLRePushId(Long.toString(System.currentTimeMillis()));
    assertTrue(Version.isPushIdRegularPushWithTTLRePush(regularPushWithRePushId));
    assertFalse(Version.isPushIdRegularPushWithTTLRePush(pushId));
  }

  @Test
  public void testCompliancePushId() {
    // Test generating compliance push ID
    String originalPushId = "123456_https://example.com/job";
    String compliancePushId = Version.generateCompliancePushId(originalPushId);
    assertEquals(compliancePushId, VENICE_COMPLIANCE_PUSH_ID_PREFIX + originalPushId);

    // Test detecting compliance push ID
    assertTrue(Version.isPushIdCompliancePush(compliancePushId));
    assertFalse(Version.isPushIdCompliancePush(originalPushId));
    assertFalse(Version.isPushIdCompliancePush(null));
    assertFalse(Version.isPushIdCompliancePush(""));

    // Test that compliance push is not detected as other types
    assertFalse(Version.isPushIdRePush(compliancePushId));
    assertFalse(Version.isPushIdTTLRePush(compliancePushId));
    assertFalse(Version.isPushIdRegularPushWithTTLRePush(compliancePushId));
  }

  @Test
  public void testIsKillableSystemPush() {
    String timestamp = Long.toString(System.currentTimeMillis());

    // Regular repush should be killable
    String rePushId = Version.generateRePushId(timestamp);
    assertTrue(Version.isKillableSystemPush(rePushId));
    assertTrue(Version.isPushIdRePush(rePushId));

    // TTL repush should NOT be killable
    String ttlRePushId = Version.generateTTLRePushId(timestamp);
    assertFalse(Version.isKillableSystemPush(ttlRePushId));
    assertTrue(Version.isPushIdTTLRePush(ttlRePushId));

    // Compliance push should be killable
    String compliancePushId = Version.generateCompliancePushId(timestamp);
    assertTrue(Version.isKillableSystemPush(compliancePushId));
    assertTrue(Version.isPushIdCompliancePush(compliancePushId));

    // Regular user push should NOT be killable
    String userPushId = timestamp + "_https://example.com/user-job";
    assertFalse(Version.isKillableSystemPush(userPushId));
    assertFalse(Version.isPushIdRePush(userPushId));
    assertFalse(Version.isPushIdTTLRePush(userPushId));
    assertFalse(Version.isPushIdCompliancePush(userPushId));

    // Regular push with TTL repush prefix should NOT be killable
    String regularPushWithTtl = Version.generateRegularPushWithTTLRePushId(timestamp);
    assertFalse(Version.isKillableSystemPush(regularPushWithTtl));

    // Null and empty should return false
    assertFalse(Version.isKillableSystemPush(null));
    assertFalse(Version.isKillableSystemPush(""));
  }

  @Test
  public void testCanIncomingPushKillExistingPush() {
    String timestamp = Long.toString(System.currentTimeMillis());
    String userPushId = timestamp + "_https://example.com/user-job";
    String rePushId = Version.generateRePushId(timestamp);
    String compliancePushId = Version.generateCompliancePushId(timestamp);
    String ttlRePushId = Version.generateTTLRePushId(timestamp);

    // User batch push can kill repush
    assertTrue(Version.canIncomingPushKillExistingPush(rePushId, userPushId, Version.PushType.BATCH));

    // User batch push can kill compliance push
    assertTrue(Version.canIncomingPushKillExistingPush(compliancePushId, userPushId, Version.PushType.BATCH));

    // User batch push cannot kill TTL repush
    assertFalse(Version.canIncomingPushKillExistingPush(ttlRePushId, userPushId, Version.PushType.BATCH));

    // User batch push cannot kill another user push
    String anotherUserPushId = (System.currentTimeMillis() + 1) + "_https://example.com/another-job";
    assertFalse(Version.canIncomingPushKillExistingPush(userPushId, anotherUserPushId, Version.PushType.BATCH));

    // Repush cannot kill user push (system push cannot kill user push)
    assertFalse(Version.canIncomingPushKillExistingPush(userPushId, rePushId, Version.PushType.BATCH));
    assertFalse(Version.canIncomingPushKillExistingPush(userPushId, rePushId, Version.PushType.INCREMENTAL));

    // Compliance push cannot kill user push (system push cannot kill user push)
    assertFalse(Version.canIncomingPushKillExistingPush(userPushId, compliancePushId, Version.PushType.BATCH));
    assertFalse(Version.canIncomingPushKillExistingPush(userPushId, compliancePushId, Version.PushType.INCREMENTAL));

    // Repush cannot kill compliance push (system push cannot kill system push)
    assertFalse(Version.canIncomingPushKillExistingPush(compliancePushId, rePushId, Version.PushType.BATCH));

    // Compliance push cannot kill repush (system push cannot kill system push)
    assertFalse(Version.canIncomingPushKillExistingPush(rePushId, compliancePushId, Version.PushType.BATCH));

    // Incremental push cannot kill any push
    assertFalse(Version.canIncomingPushKillExistingPush(rePushId, userPushId, Version.PushType.INCREMENTAL));
    assertFalse(Version.canIncomingPushKillExistingPush(compliancePushId, userPushId, Version.PushType.INCREMENTAL));
  }

  @Test
  public void testRemoveRTVersionSuffix() {
    String topic = "store_rt_v1";
    Assert.assertEquals(Version.removeRTVersionSuffix(topic), "store_rt");

    topic = "store_rt";
    Assert.assertEquals(Version.removeRTVersionSuffix(topic), "store_rt");
  }

  @Test
  public void testParseStoreFromKafkaTopicName() {
    String storeName = "abc";
    String topic = "abc_rt";
    assertEquals(Version.parseStoreFromKafkaTopicName(topic), storeName);
    topic = "abc_v1";
    assertEquals(Version.parseStoreFromKafkaTopicName(topic), storeName);
  }

  @Test
  public void testParseVersionFromKafkaTopicName() {
    int version = 1;
    String topic = "abc_v1";
    assertEquals(Version.parseVersionFromVersionTopicName(topic), version);
    assertEquals(Version.parseVersionFromKafkaTopicName(topic), version);
    assertEquals(Version.parseVersionFromKafkaTopicName("abc_v1_testView_mv"), version);
    expectThrows(IllegalArgumentException.class, () -> Version.parseVersionFromKafkaTopicName("abc_v1_sr"));
  }

  @Test
  public void testNoHelixResourceDistinguishesVersionTopics() {
    VeniceNoHelixResourceException noVersion = new VeniceNoHelixResourceException("abc_v0");
    assertEquals(noVersion.getHttpStatusCode(), HttpStatus.SC_BAD_REQUEST);
    assertTrue(noVersion.getMessage().contains("Please push data to that store"));

    VeniceNoHelixResourceException missingVersion = new VeniceNoHelixResourceException("abc_v1");
    assertEquals(missingVersion.getVersion(), 1);
    assertEquals(missingVersion.getHttpStatusCode(), HttpStatus.SC_INTERNAL_SERVER_ERROR);

    VeniceNoHelixResourceException retiredTopic = new VeniceNoHelixResourceException("abc_v1_sr");
    assertEquals(retiredTopic.getVersion(), -1);
    assertEquals(retiredTopic.getMessage(), "Resource 'abc_v1_sr' does not exist");
  }

  @Test
  public void testParseVersionFromVersionTopicPartition() {
    int version = 1;
    String topic = "abc_v1-0";
    assertEquals(Version.parseVersionFromVersionTopicPartition(topic), version);
    topic = "abc_v1-0_testView_mv";
    assertEquals(Version.parseVersionFromVersionTopicPartition(topic), version);
  }

  @Test
  void testVersionStatus() {
    for (VersionStatus status: VersionStatus.values()) {
      if (status == VersionStatus.KILLED) {
        assertTrue(VersionStatus.isVersionKilled(status));
      } else {
        assertFalse(VersionStatus.isVersionKilled(status));
      }
    }
  }

  @Test
  public void testExtractPushType() {
    // Case 1: Valid push types
    assertEquals(PushType.extractPushType("BATCH"), PushType.BATCH);
    assertEquals(PushType.extractPushType("STREAM"), PushType.STREAM);
    assertEquals(PushType.extractPushType("INCREMENTAL"), PushType.INCREMENTAL);

    // Case 2: Invalid push type
    for (String invalidType: new String[] { "INVALID_TYPE", "STREAM_REPROCESSING" }) {
      IllegalArgumentException invalidException =
          expectThrows(IllegalArgumentException.class, () -> PushType.extractPushType(invalidType));
      assertTrue(invalidException.getMessage().contains(invalidType));
      assertTrue(invalidException.getMessage().contains("Valid push types are"));
    }

    // Case 3: Case sensitivity
    String lowerCaseType = "batch";
    IllegalArgumentException caseException =
        expectThrows(IllegalArgumentException.class, () -> PushType.extractPushType(lowerCaseType));
    assertTrue(caseException.getMessage().contains(lowerCaseType));

    // Case 4: Empty string
    String emptyInput = "";
    IllegalArgumentException emptyException =
        expectThrows(IllegalArgumentException.class, () -> PushType.extractPushType(emptyInput));
    assertTrue(emptyException.getMessage().contains(emptyInput));

    // Case 5: Null input
    IllegalArgumentException exception =
        expectThrows(IllegalArgumentException.class, () -> PushType.extractPushType(null));
    assertNotNull(exception);
  }

  @Test
  public void testValueOfIntReturnsPushType() {
    // Case 1: Valid integer values
    assertEquals(PushType.valueOf(0), PushType.BATCH);
    assertEquals(PushType.valueOf(2), PushType.STREAM);
    assertEquals(PushType.valueOf(3), PushType.INCREMENTAL);
    VeniceException retiredException = expectThrows(VeniceException.class, () -> PushType.valueOf(1));
    assertTrue(retiredException.getMessage().contains("Invalid push type with int value: 1"));

    // Case 2: Invalid integer value (negative)
    int invalidNegative = -1;
    VeniceException negativeException = expectThrows(VeniceException.class, () -> PushType.valueOf(invalidNegative));
    assertTrue(negativeException.getMessage().contains("Invalid push type with int value: " + invalidNegative));

    // Case 3: Invalid integer value (positive out of range)
    int invalidPositive = 999;
    VeniceException positiveException = expectThrows(VeniceException.class, () -> PushType.valueOf(invalidPositive));
    assertTrue(positiveException.getMessage().contains("Invalid push type with int value: " + invalidPositive));

    // Case 4: Edge case - Valid minimum value
    assertEquals(PushType.valueOf(0), PushType.BATCH);

    // Case 5: Edge case - Valid maximum value
    assertEquals(PushType.valueOf(3), PushType.INCREMENTAL);
  }

  @Test
  public void testStorageModeFieldDefault() {
    Version version = new VersionImpl("store", 1, "pushId");
    assertEquals(version.getStorageMode(), StorageMode.INTERNAL);
  }

  @Test
  public void testStorageModeRoundTrip() {
    Version version = new VersionImpl("store", 1, "pushId");
    version.setStorageMode(StorageMode.DUAL_WRITE);
    assertEquals(version.getStorageMode(), StorageMode.DUAL_WRITE);
  }

  @Test
  public void testCloneVersionPreservesStorageMode() {
    Version version = new VersionImpl("store", 1, "pushId");
    version.setStorageMode(StorageMode.EXTERNAL);
    Version cloned = version.cloneVersion();
    assertEquals(cloned.getStorageMode(), StorageMode.EXTERNAL);
  }

  @Test
  public void testStorageModePersistsThroughAvroDataModel() {
    VersionImpl version = new VersionImpl("store", 1, "pushId");
    version.setStorageMode(StorageMode.DUAL_WRITE);
    assertEquals(version.dataModel().storageMode, StorageMode.DUAL_WRITE.getValue());
  }

  @Test
  public void testGetPushJobSourceClassifiesEachPrefix() {
    assertEquals(Version.getPushJobSource(Version.generateRePushId("base"), false), VenicePushJobSource.REPUSH);
    assertEquals(Version.getPushJobSource(Version.generateTTLRePushId("base"), false), VenicePushJobSource.TTL_REPUSH);
    assertEquals(
        Version.getPushJobSource(Version.generateCompliancePushId("base"), false),
        VenicePushJobSource.COMPLIANCE);
    assertEquals(Version.getPushJobSource("some-user-push-id", false), VenicePushJobSource.USER);
  }

  @Test
  public void testGetPushJobSourceTreatsRegularPushWithTtlRePushAsUser() {
    // This prefix contains "re_push" but marks a regular batch push against a TTL-repush-enabled store, so its
    // data did originate outside Venice. Misclassifying it would under-report real pushes.
    String regularPushWithTtlRePushId = Version.generateRegularPushWithTTLRePushId("base");
    assertEquals(Version.getPushJobSource(regularPushWithTtlRePushId, false), VenicePushJobSource.USER);
    assertFalse(Version.isPushIdRePush(regularPushWithTtlRePushId));
    assertFalse(Version.isPushIdTTLRePush(regularPushWithTtlRePushId));
  }

  @Test
  public void testGetPushJobSourceClassifiesEtlRepushWithoutAPrefix() {
    // An ETL repush is given no push id prefix by VenicePushJob, so without the source.etl signal it would be
    // indistinguishable from a push that brought in fresh data.
    assertEquals(Version.getPushJobSource("some-user-push-id", true), VenicePushJobSource.ETL_REPUSH);
    assertEquals(Version.getPushJobSource(null, true), VenicePushJobSource.ETL_REPUSH);
  }

  @Test
  public void testGetPushJobSourcePrefersPrefixOverEtlFlag() {
    // A prefixed push keeps what its prefix declares even when it also read ETL data.
    assertEquals(
        Version.getPushJobSource(Version.generateCompliancePushId("base"), true),
        VenicePushJobSource.COMPLIANCE);
    assertEquals(Version.getPushJobSource(Version.generateTTLRePushId("base"), true), VenicePushJobSource.TTL_REPUSH);
  }

  @Test
  public void testGetPushJobSourceHandlesMissingPushId() {
    assertEquals(Version.getPushJobSource(null, false), VenicePushJobSource.USER);
    assertEquals(Version.getPushJobSource("", false), VenicePushJobSource.USER);
  }

}
