package com.igot.cb.rtsapi.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The rts.response consumer (Tech Design 4.6.2): reads the WebSocket module's room events and writes Cassandra.
 * The Kafka client settings are in {@link KafkaConsumerConfiguration}.
 * <ul>
 * <li>enabled: run the consumer (false where there is no Kafka; then answers never reach Cassandra).</li>
 * <li>topic, groupId: rts.response / rts-api-persister. Every pod joins the group; Kafka shares the partitions.</li>
 * <li>concurrency: listener threads per pod (at most the topic's partitions are busy).</li>
 * <li>writeTimeout: how long one event's Cassandra writes may take; longer counts as failed (logged).</li>
 * <li>writeConcurrency: rts_response rows written at the same time for one event (one row per learner).</li>
 * </ul>
 */
@ConfigurationProperties(prefix = "rtsapi.response-consumer")
public record ResponseConsumerSettings(boolean enabled, String topic, String groupId, int concurrency,
        Duration writeTimeout, int writeConcurrency) {

    public ResponseConsumerSettings {
        topic = topic == null || topic.isBlank() ? "rts.response" : topic;
        groupId = groupId == null || groupId.isBlank() ? "rts-api-persister" : groupId;
        concurrency = concurrency <= 0 ? 3 : concurrency;
        writeTimeout = writeTimeout == null ? Duration.ofSeconds(30) : writeTimeout;
        writeConcurrency = writeConcurrency <= 0 ? 16 : writeConcurrency;
    }
}
