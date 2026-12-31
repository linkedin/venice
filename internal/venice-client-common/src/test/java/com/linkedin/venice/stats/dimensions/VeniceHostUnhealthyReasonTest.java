package com.linkedin.venice.stats.dimensions;

import com.linkedin.venice.utils.CollectionUtils;
import java.util.Map;
import org.testng.annotations.Test;


public class VeniceHostUnhealthyReasonTest {
  @Test
  public void testDimensionInterface() {
    Map<VeniceHostUnhealthyReason, String> expectedValues =
        CollectionUtils.<VeniceHostUnhealthyReason, String>mapBuilder()
            .put(VeniceHostUnhealthyReason.OFFLINE_INSTANCE, "offline_instance")
            .put(VeniceHostUnhealthyReason.HEART_BEAT_FAILURE, "heart_beat_failure")
            .put(VeniceHostUnhealthyReason.DELAY_JOIN, "delay_join")
            .put(VeniceHostUnhealthyReason.TOO_MANY_PENDING_REQUEST, "too_many_pending_request")
            .build();
    new VeniceDimensionTestFixture<>(
        VeniceHostUnhealthyReason.class,
        VeniceMetricsDimensions.VENICE_HOST_UNHEALTHY_REASON,
        expectedValues).assertAll();
  }
}
