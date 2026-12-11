package com.learn.kafka.inventory;

/** A temporary failure (think: database timeout). Worth retrying. */
public class StockDatabaseUnavailableException extends RuntimeException {
    public StockDatabaseUnavailableException(String message) {
        super(message);
    }
}
