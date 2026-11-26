package com.booking.kafkaorders.messaging;

import com.booking.kafkaorders.event.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class AnalyticsConsumer {
    private static final Logger log = LoggerFactory.getLogger(AnalyticsConsumer.class);

    @KafkaListener(topics = "orders_topic")
    public void consume(OrderEvent event,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset,
                        @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long receivedTimestamp) {
        log.info("Consumed order:   id= {} | topic={} | partition={} | offset={} | item={} | quantity={} | createdAt={} | receivedTimestamp={}",
                event.orderId(), topic, partition, offset, event.item(), event.quantity(), event.createdAt(), receivedTimestamp);
    }
}
