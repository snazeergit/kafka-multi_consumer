package com.booking.kafkaorders.messaging;

import com.booking.kafkaorders.event.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
/**
 * AnalyticsConsumer is a Kafka consumer that listens to the "orders_topic" topic and processes OrderEvent messages.
 * It belongs to the "analytics-service" consumer group, allowing multiple instances of this consumer to share the load.
 * However, only one instance of this consumer group will receive a message for a given partition, ensuring that messages are processed in a distributed manner.
 */
@Component
public class AnalyticsConsumer {
    private static final Logger log = LoggerFactory.getLogger(AnalyticsConsumer.class);

    //Analytics Consumer group | consumer -1
    @KafkaListener(topics = "orders_topic", groupId = "analytics-service")
    public void consume(OrderEvent event,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset,
                        @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long receivedTimestamp) {
        log.info("Consumed order:   id= {} | topic={} | partition={} | offset={} | item={} | quantity={} | createdAt={} | receivedTimestamp={}",
                event.orderId(), topic, partition, offset, event.item(), event.quantity(), event.createdAt(), receivedTimestamp);
    }

    //Analytics Consumer group | consumer -2
    @KafkaListener(topics = "orders_topic", groupId = "analytics-service")
    public void consume1(OrderEvent event,
                         @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                         @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                         @Header(KafkaHeaders.OFFSET) long offset,
                         @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long receivedTimestamp) {
        log.info("Consumed order:   id= {} | topic={} | partition={} | offset={} | item={} | quantity={} | createdAt={} | receivedTimestamp={}",
                event.orderId(), topic, partition, offset, event.item(), event.quantity(), event.createdAt(), receivedTimestamp);
    }
}
