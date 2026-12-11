package com.learn.kafka.inventory;

import com.learn.kafka.inventory.event.OrderEvent;
import com.learn.kafka.inventory.event.Topics;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.math.BigDecimal;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = {"app.retry.interval-ms=100", "app.consumer.concurrency=1"})
@EmbeddedKafka(partitions = 3, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class InventoryFlowTest {

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    InventoryService inventoryService;

    @Autowired
    DeadLetterListener deadLetterListener;

    @Test
    void reservesStockOnceEvenWhenTheSameEventIsDeliveredTwice() {
        int before = inventoryService.stockOf("SKU-2");
        OrderEvent event = OrderEvent.created("ORD-T1", "customer-1", "SKU-2", 5, BigDecimal.TEN);

        kafkaTemplate.send(Topics.ORDERS, event.orderId(), event);
        kafkaTemplate.send(Topics.ORDERS, event.orderId(), event); // duplicate delivery

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(inventoryService.snapshot().get("duplicatesSkipped")).isEqualTo(1));
        assertThat(inventoryService.stockOf("SKU-2")).isEqualTo(before - 5);
    }

    @Test
    void flakyFailureIsRetriedAndRecovers() {
        int before = inventoryService.stockOf("FLAKY-SKU");
        OrderEvent event = OrderEvent.created("ORD-T2", "customer-1", "FLAKY-SKU", 2, BigDecimal.TEN);

        kafkaTemplate.send(Topics.ORDERS, event.orderId(), event);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(inventoryService.stockOf("FLAKY-SKU")).isEqualTo(before - 2));
    }

    @Test
    void invalidOrderAndPoisonPillGoToTheDeadLetterTopic() {
        OrderEvent invalid = OrderEvent.created("ORD-T3", "customer-1", "SKU-1", 0, BigDecimal.TEN);
        kafkaTemplate.send(Topics.ORDERS, invalid.orderId(), invalid);
        kafkaTemplate.send(Topics.ORDERS, "ORD-T4", "this is not json".getBytes());

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(deadLetterListener.recent()).anyMatch(s -> s.contains("Invalid order ORD-T3"));
            assertThat(deadLetterListener.recent()).anyMatch(s -> s.contains("deserializ"));
        });
    }
}
