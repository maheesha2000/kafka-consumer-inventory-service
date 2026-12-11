package com.learn.kafka.inventory.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * This service's copy of the order event contract. It travels as JSON.
 *
 * Each service keeps its OWN copy (no shared library), so every service builds and deploys
 * on its own. The JSON field names are the real contract: change them in all services together
 * (see Lab 12 in docs/EXERCISES.md).
 *
 * @param eventId    unique per event; consumers use it to detect duplicates (idempotent consumer)
 * @param orderId    business id; used as the Kafka message KEY so all events of one order
 *                   land on the same partition and keep their order
 * @param type       what happened to the order
 * @param customerId who placed the order (also drives the notification failure simulation)
 * @param sku        product code (also drives the inventory failure simulation)
 * @param quantity   number of units
 * @param amount     order total
 * @param occurredAt when the producer created the event
 */
public record OrderEvent(
        String eventId,
        String orderId,
        OrderEventType type,
        String customerId,
        String sku,
        int quantity,
        BigDecimal amount,
        Instant occurredAt) {

    public static OrderEvent created(String orderId, String customerId, String sku, int quantity, BigDecimal amount) {
        return new OrderEvent(UUID.randomUUID().toString(), orderId, OrderEventType.CREATED,
                customerId, sku, quantity, amount, Instant.now());
    }

    /** A follow-up event (PAID, SHIPPED, CANCELLED) for an existing order. */
    public static OrderEvent lifecycle(String orderId, OrderEventType type, String customerId) {
        return new OrderEvent(UUID.randomUUID().toString(), orderId, type,
                customerId, null, 0, null, Instant.now());
    }
}
