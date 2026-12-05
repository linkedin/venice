package com.linkedin.davinci.kafka.consumer;

import static com.linkedin.venice.utils.TestUtils.waitForNonDeterministicAssertion;
import static org.testng.Assert.assertNotNull;

import com.linkedin.venice.integration.utils.VeniceServerWrapper;
import java.util.concurrent.TimeUnit;


public class StoreIngestionTaskBackdoor {
  /**
   * Test utility to manipulate the internal state of the {@link StoreIngestionTask}. Do not use in production code.
   */
  public static void setPurgeTransientRecordBuffer(VeniceServerWrapper serverWrapper, String topicName, boolean value) {
    // The version can be current before every server creates its local ingestion task.
    waitForNonDeterministicAssertion(30, TimeUnit.SECONDS, () -> {
      StoreIngestionTask task =
          serverWrapper.getVeniceServer().getKafkaStoreIngestionService().getStoreIngestionTask(topicName);
      assertNotNull(task, "Ingestion task not yet created for " + topicName);
      task.setPurgeTransientRecordBuffer(value);
    });
  }
}
