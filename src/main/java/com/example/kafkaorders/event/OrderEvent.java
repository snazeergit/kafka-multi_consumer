package com.example.kafkaorders.event;

import java.time.Instant;

public record OrderEvent(
        String orderId,
        String item,
        int quantity,
        Instant createdAt
) {
}
