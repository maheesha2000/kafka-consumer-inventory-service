package com.learn.kafka.inventory;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/inventory")
public class InventoryController {

    private final InventoryService inventoryService;
    private final DeadLetterListener deadLetterListener;

    public InventoryController(InventoryService inventoryService, DeadLetterListener deadLetterListener) {
        this.inventoryService = inventoryService;
        this.deadLetterListener = deadLetterListener;
    }

    @GetMapping
    public Map<String, Object> inventory() {
        return inventoryService.snapshot();
    }

    @GetMapping("/dead-letters")
    public List<String> deadLetters() {
        return deadLetterListener.recent();
    }
}
