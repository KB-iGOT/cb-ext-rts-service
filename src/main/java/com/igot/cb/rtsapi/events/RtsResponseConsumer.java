package com.igot.cb.rtsapi.events;

import com.igot.cb.rtsapi.config.ResponseConsumerSettings;
import java.time.Duration;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * The rts.response consumer (Tech Design 4.6.2), group rts-api-persister: every pod runs it and Kafka shares the
 * partitions. One room's events share a key (programId|batchId|sessionId|rtsQuestionGroupId), so they arrive on one
 * partition and are written in order: the last question's answers before the end of the session.
 *
 * <p>Runs on Kafka listener threads, never on the Netty threads that serve the APIs and sockets, so it may wait for
 * Cassandra here. As in the other iGOT consumers, an event is read once: a failure (Cassandra down or slow, an event
 * that can't be saved) is logged with the event's key, partition and offset and the consumer moves on; offsets are
 * committed automatically ({@link com.igot.cb.rtsapi.config.KafkaConsumerConfiguration}). While the topic keeps the
 * event (retention), it can be read again from that partition and offset.
 */
@Component
@ConditionalOnProperty(name = "rtsapi.response-consumer.enabled", havingValue = "true")
public class RtsResponseConsumer {

    private static final Logger log = LoggerFactory.getLogger(RtsResponseConsumer.class);

    private final RtsResponseWriter writer;
    private final Duration timeout;

    public RtsResponseConsumer(RtsResponseWriter writer, ResponseConsumerSettings settings) {
        this.writer = writer;
        this.timeout = settings.writeTimeout();
        log.info("rts.response consumer on topic {} as group {} ({} threads)", settings.topic(), settings.groupId(),
                settings.concurrency());
    }

    @KafkaListener(id = "rts-response-consumer",
            topics = "${rtsapi.response-consumer.topic:rts.response}",
            groupId = "${rtsapi.response-consumer.group-id:rts-api-persister}")
    public void onEvent(ConsumerRecord<String, String> record) {
        log.debug("rts.response: {} partition {} offset {}", record.key(), record.partition(), record.offset());
        if (record.value() == null || record.value().isBlank()) {
            log.warn("rts.response: empty event {} skipped (partition {} offset {})", record.key(), record.partition(),
                    record.offset());
            return;
        }
        try {
            writer.write(record.value()).block(timeout);
        } catch (BadEventException e) {
            log.error("rts.response: event {} not saved, it can't be read (partition {} offset {}): {}", record.key(),
                    record.partition(), record.offset(), e.getMessage());
        } catch (Exception e) {
            log.error("rts.response: event {} not saved (partition {} offset {}): {}", record.key(),
                    record.partition(), record.offset(), e.toString(), e);
        }
    }
}
