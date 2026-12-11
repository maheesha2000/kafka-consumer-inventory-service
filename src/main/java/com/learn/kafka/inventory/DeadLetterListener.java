package com.learn.kafka.inventory;

import com.learn.kafka.inventory.event.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads orders-dlt as plain strings so it can show ANY payload, even one that is not valid JSON.
 * Spring adds headers that say why the record failed and where it came from.
 * In real systems a DLT is watched by alerts and replayed after a fix.
 */
@Component
public class DeadLetterListener {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterListener.class);

    private final List<String> recent = new ArrayList<>();

    @KafkaListener(id = "inventory-dlt", topics = Topics.ORDERS_DLT, groupId = "inventory-dlt-inspector",
            properties = "value.deserializer=org.apache.kafka.common.serialization.StringDeserializer")
    public void onDeadLetter(ConsumerRecord<String, String> record) {
        String reason = header(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE);
        String origin = header(record, KafkaHeaders.DLT_ORIGINAL_TOPIC) + "-"
                + header(record, KafkaHeaders.DLT_ORIGINAL_PARTITION) + "@"
                + header(record, KafkaHeaders.DLT_ORIGINAL_OFFSET);
        log.error("DEAD LETTER from {} key={} reason=[{}] payload={}", origin, record.key(), reason, record.value());
        synchronized (recent) {
            recent.add(origin + " " + reason);
            if (recent.size() > 50) {
                recent.removeFirst();
            }
        }
    }

    public List<String> recent() {
        synchronized (recent) {
            return List.copyOf(recent);
        }
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header h = record.headers().lastHeader(name);
        if (h == null) {
            return "?";
        }
        // Partition and offset headers are binary ints/longs; the rest are UTF-8 text.
        byte[] v = h.value();
        if (name.equals(KafkaHeaders.DLT_ORIGINAL_PARTITION) && v.length == 4) {
            return String.valueOf(java.nio.ByteBuffer.wrap(v).getInt());
        }
        if (name.equals(KafkaHeaders.DLT_ORIGINAL_OFFSET) && v.length == 8) {
            return String.valueOf(java.nio.ByteBuffer.wrap(v).getLong());
        }
        return new String(v, StandardCharsets.UTF_8);
    }
}
