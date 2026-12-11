package com.learn.kafka.inventory;

import com.learn.kafka.inventory.event.OrderEvent;
import com.learn.kafka.inventory.event.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Consumer group "inventory-service".
 *
 * <ul>
 *   <li>concurrency=3: three consumer threads in this one app. With 3 partitions each thread
 *       owns one partition. Start a second instance and the partitions are rebalanced.</li>
 *   <li>Manual commit: we call ack.acknowledge() only AFTER the work is done. If the app dies
 *       before that, the record is delivered again (at-least-once), so the service must be
 *       idempotent. See InventoryService.processedEventIds.</li>
 *   <li>If handle() throws, the DefaultErrorHandler (KafkaErrorHandlingConfig) retries and
 *       then publishes to orders-dlt.</li>
 * </ul>
 */
@Component
public class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final InventoryService inventoryService;

    public OrderEventsListener(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @KafkaListener(id = "inventory-orders", topics = Topics.ORDERS, groupId = "inventory-service",
            concurrency = "${app.consumer.concurrency:3}")
    public void onOrderEvent(ConsumerRecord<String, OrderEvent> record, Acknowledgment ack) {
        log.info("Received partition={} offset={} key={} type={}",
                record.partition(), record.offset(), record.key(), record.value().type());
        inventoryService.handle(record.value());
        ack.acknowledge();
    }
}
