package com.learn.kafka.inventory;

/** Bad data. Retrying will never help, so the error handler sends it straight to the DLT. */
public class InvalidOrderException extends RuntimeException {
    public InvalidOrderException(String message) {
        super(message);
    }
}
