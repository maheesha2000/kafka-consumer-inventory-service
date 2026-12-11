package com.learn.kafka.inventory.event;

/** Lifecycle of an order. Every event for one order uses the orderId as the Kafka key. */
public enum OrderEventType {
    CREATED,
    PAID,
    SHIPPED,
    CANCELLED
}
