package com.linkedin.venice.pubsub.api;

import com.linkedin.venice.utils.Utils;


public interface PubSubTopic {
  /**
   * @return the name of the topic
   */
  String getName();

  /**
   * @return the {@link PubSubTopicType} of the topic
   */
  PubSubTopicType getPubSubTopicType();

  /**
   * @return the store name that this topic is associated with.
   */
  String getStoreName();

  default boolean isRealTime() {
    return getPubSubTopicType() == PubSubTopicType.REALTIME_TOPIC;
  }

  default boolean isSeparateRealTimeTopic() {
    return getPubSubTopicType() == PubSubTopicType.REALTIME_TOPIC && getName().endsWith(Utils.SEPARATE_TOPIC_SUFFIX);
  }

  default boolean isVersionTopic() {
    return getPubSubTopicType() == PubSubTopicType.VERSION_TOPIC;
  }

  default boolean isViewTopic() {
    return getPubSubTopicType() == PubSubTopicType.VIEW_TOPIC;
  }
}
