package com.booking.kafkaorders.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {
    @Bean
    NewTopic ordersTopic() {
        return TopicBuilder.name("orders_topic")
                .partitions(2)
                .replicas(1)
                .build();
    }
}
