package com.linkedin.venice.controller.stats;

import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_CLUSTER_NAME;
import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_STORE_NAME;
import static com.linkedin.venice.utils.Utils.setOf;

import com.linkedin.venice.controller.stats.CurrentVersionAgeStats.CurrentVersionAgeOtelMetricEntity;
import com.linkedin.venice.stats.metrics.MetricType;
import com.linkedin.venice.stats.metrics.MetricUnit;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityTestFixture;
import com.linkedin.venice.stats.metrics.ModuleMetricEntityTestFixture.MetricEntityExpectation;
import java.util.HashMap;
import java.util.Map;
import org.testng.annotations.Test;


public class CurrentVersionAgeOtelMetricEntityTest {
  private static Map<CurrentVersionAgeOtelMetricEntity, MetricEntityExpectation> expectedDefinitions() {
    Map<CurrentVersionAgeOtelMetricEntity, MetricEntityExpectation> map = new HashMap<>();
    map.put(
        CurrentVersionAgeOtelMetricEntity.STORE_CURRENT_VERSION_AGE,
        new MetricEntityExpectation(
            "store.current_version.age",
            MetricType.ASYNC_GAUGE,
            MetricUnit.MILLISECOND,
            "Time elapsed since the store's current version was created",
            setOf(VENICE_STORE_NAME, VENICE_CLUSTER_NAME)));
    return map;
  }

  @Test
  public void testMetricEntities() {
    new ModuleMetricEntityTestFixture<>(CurrentVersionAgeOtelMetricEntity.class, expectedDefinitions()).assertAll();
  }
}
