package com.booking.kafkaorders.api;

import com.booking.kafkaorders.event.OrderEvent;
import com.booking.kafkaorders.messaging.OrderProducer;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/orders")
public class OrderController {
    private final OrderProducer producer;

    public OrderController(OrderProducer producer) {
        this.producer = producer;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public OrderEvent createOrder(@Valid @RequestBody CreateOrderRequest request) {
        OrderEvent event = new OrderEvent(
                UUID.randomUUID().toString(),
                request.item(),
                request.quantity(),
                Instant.now()
        );
        producer.publish(event);
        return event;
    }
}
