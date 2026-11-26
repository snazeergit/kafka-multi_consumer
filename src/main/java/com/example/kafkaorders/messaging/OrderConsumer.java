package com.example.kafkaorders.messaging;

import com.example.kafkaorders.event.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderConsumer {
    private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);

    @KafkaListener(topics = "orders")
    public void consume(OrderEvent event) {
        log.info("Consumed order: id={} item={} quantity={} createdAt={}",
                event.orderId(), event.item(), event.quantity(), event.createdAt());
    }
}
