package com.linkedin.venice.stats.dimensions;

import static com.linkedin.venice.stats.dimensions.VeniceMetricsDimensions.VENICE_GLOBAL_RT_DIV_LOAD_OUTCOME;


/**
 * Dimension values for the {@link VeniceMetricsDimensions#VENICE_GLOBAL_RT_DIV_LOAD_OUTCOME} dimension,
 * representing the outcome of loading Global RT DIV state during F→L leader promotion.
 *
 * <p>FOUND means state and its checkpoint were restored. NOT_FOUND means no state was stored.
 * ERROR means the stored state could not be read, decoded, or applied.
 */
public enum VeniceGlobalRtDivLoadOutcome implements VeniceDimensionInterface {
  /** State and its checkpoint were restored */
  FOUND,
  /** No state was stored */
  NOT_FOUND,
  /** Failed to read, decode, or apply stored state */
  ERROR;

  /**
   * All instances of this enum share the same dimension name.
   * Refer to {@link VeniceDimensionInterface#getDimensionName()} for more details.
   */
  @Override
  public VeniceMetricsDimensions getDimensionName() {
    return VENICE_GLOBAL_RT_DIV_LOAD_OUTCOME;
  }
}
