package com.learn.kafka.inventory.event;

/** Topic names used across services. */
public final class Topics {

    /** Main topic. Every service reads or writes it. */
    public static final String ORDERS = "orders";

    /** Dead-letter topic used by inventory-service ("<topic>-dlt" is the Spring Kafka 4 default name). */
    public static final String ORDERS_DLT = "orders-dlt";

    private Topics() {
    }
}
