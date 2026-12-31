package com.linkedin.venice.stats.dimensions;

/**
 * Reason the router found a storage host unhealthy. Each value matches the suffix of the router's Tehuti sensor
 * {@code unhealthy_host_<reason>}.
 */
public enum VeniceHostUnhealthyReason implements VeniceDimensionInterface {
  /** The host is not a live instance of the cluster. */
  OFFLINE_INSTANCE,
  /** The router's heartbeat to the host failed. */
  HEART_BEAT_FAILURE,
  /** The host joined recently and the router is still warming up connections to it. */
  DELAY_JOIN,
  /** The host has too many pending requests from the router. */
  TOO_MANY_PENDING_REQUEST;

  @Override
  public VeniceMetricsDimensions getDimensionName() {
    return VeniceMetricsDimensions.VENICE_HOST_UNHEALTHY_REASON;
  }
}
