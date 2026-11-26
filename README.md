# Kafka Orders (Spring Boot)

A small learning app: `POST /orders` publishes an order event to Kafka topic `orders`; a Spring `@KafkaListener` consumes it and prints it in the application logs.

## Requirements

- Java 17+
- Maven 3.6+
- Docker

## Run it

1. Start a local Kafka broker (the official Apache Kafka image starts a single-node KRaft broker with the default configuration):

   ```bash
   docker run --rm --name kafka -p 9092:9092 apache/kafka:4.4.0
   ```

2. In another terminal, start Spring Boot:

   ```bash
   mvn spring-boot:run
   ```

3. Publish an order:

   ```bash
   curl -i -X POST http://localhost:8080/orders \
     -H 'Content-Type: application/json' \
     -d '{"item":"coffee","quantity":2}'
   ```

   The endpoint returns `202 Accepted` and the generated order event. The app logs the producer's topic/partition/offset and the consumer's received event.

## Try these learning exercises

- Send several orders and observe their offsets in the logs.
- Change `spring.kafka.consumer.group-id`, restart, and observe that a new consumer group reads the topic from the beginning (`auto-offset-reset=earliest`).
- Add another listener with the same group ID and observe how Kafka assigns partitions. With one partition, only one group member can consume at a time.
- Replace `createdAt` with another field and inspect the JSON payload in the logs.

## Configuration

Set `KAFKA_BOOTSTRAP_SERVERS` to override `localhost:9092`, for example when running the app in a container. Spring Boot manages the compatible Spring Kafka dependency version through its dependency management.
