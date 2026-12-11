package com.learn.kafka.inventory;

import com.learn.kafka.inventory.event.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Business logic, kept in memory so the lab needs no database.
 *
 * Failure simulation (drive it from the order request):
 * <ul>
 *   <li>sku = "FLAKY-SKU": fails twice with a temporary error, then succeeds (retry recovers)</li>
 *   <li>sku = "DOWN-SKU": always fails with a temporary error (retries exhausted, goes to DLT)</li>
 *   <li>quantity &lt;= 0 or unknown sku: invalid data (no retry, straight to DLT)</li>
 * </ul>
 */
@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    record Reservation(String sku, int quantity) {
    }

    private final Map<String, AtomicInteger> stock = new ConcurrentHashMap<>();
    private final Map<String, Reservation> reservations = new ConcurrentHashMap<>();
    /** Event ids already handled. In production this would be a DB table with a unique key. */
    private final Set<String> processedEventIds = ConcurrentHashMap.newKeySet();
    private final Map<String, AtomicInteger> attemptsByEvent = new ConcurrentHashMap<>();
    private final AtomicInteger duplicatesSkipped = new AtomicInteger();

    private final long processingDelayMs;
    private final boolean idempotencyEnabled;

    public InventoryService(@Value("${app.processing-delay-ms:0}") long processingDelayMs,
                            @Value("${app.idempotency-enabled:true}") boolean idempotencyEnabled) {
        this.processingDelayMs = processingDelayMs;
        this.idempotencyEnabled = idempotencyEnabled;
        for (String sku : new String[]{"SKU-1", "SKU-2", "SKU-3", "FLAKY-SKU", "DOWN-SKU"}) {
            stock.put(sku, new AtomicInteger(1000));
        }
    }

    public void handle(OrderEvent event) {
        if (idempotencyEnabled && processedEventIds.contains(event.eventId())) {
            duplicatesSkipped.incrementAndGet();
            log.warn("Duplicate event {} for order {} skipped (already processed)", event.eventId(), event.orderId());
            return;
        }
        simulateSlowWork();

        switch (event.type()) {
            case CREATED -> reserve(event);
            case CANCELLED -> release(event);
            default -> log.info("Order {} is {}: nothing to do for inventory", event.orderId(), event.type());
        }
        processedEventIds.add(event.eventId());
    }

    private void reserve(OrderEvent event) {
        if (event.quantity() <= 0 || !stock.containsKey(event.sku())) {
            throw new InvalidOrderException("Invalid order " + event.orderId()
                    + ": sku=" + event.sku() + " quantity=" + event.quantity());
        }
        int attempt = attemptsByEvent.computeIfAbsent(event.eventId(), k -> new AtomicInteger()).incrementAndGet();
        if ("DOWN-SKU".equals(event.sku()) || ("FLAKY-SKU".equals(event.sku()) && attempt <= 2)) {
            throw new StockDatabaseUnavailableException("Stock DB timeout (attempt " + attempt + ") for order " + event.orderId());
        }

        AtomicInteger available = stock.get(event.sku());
        int left = available.addAndGet(-event.quantity());
        if (left < 0) {
            available.addAndGet(event.quantity());
            log.warn("OUT OF STOCK: order {} wants {} x {}", event.orderId(), event.quantity(), event.sku());
            return; // A business outcome, not an error. Real system: publish an OrderRejected event.
        }
        reservations.put(event.orderId(), new Reservation(event.sku(), event.quantity()));
        log.info("Reserved {} x {} for order {} (attempt {}). {} left", event.quantity(), event.sku(),
                event.orderId(), attempt, left);
    }

    private void release(OrderEvent event) {
        Reservation r = reservations.remove(event.orderId());
        if (r == null) {
            // This is what out-of-order delivery looks like: CANCELLED arrived before CREATED.
            log.warn("CANCELLED for unknown order {}: nothing reserved (out-of-order event?)", event.orderId());
            return;
        }
        stock.get(r.sku()).addAndGet(r.quantity());
        log.info("Released {} x {} for cancelled order {}", r.quantity(), r.sku(), event.orderId());
    }

    private void simulateSlowWork() {
        if (processingDelayMs > 0) {
            try {
                Thread.sleep(processingDelayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public int stockOf(String sku) {
        return stock.get(sku).get();
    }

    public Map<String, Object> snapshot() {
        Map<String, Integer> s = new TreeMap<>();
        stock.forEach((k, v) -> s.put(k, v.get()));
        return Map.of(
                "stock", s,
                "activeReservations", reservations.size(),
                "eventsProcessed", processedEventIds.size(),
                "duplicatesSkipped", duplicatesSkipped.get());
    }
}
