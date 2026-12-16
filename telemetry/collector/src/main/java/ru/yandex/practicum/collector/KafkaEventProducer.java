package ru.yandex.practicum.collector;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutionException;

@Component
public class KafkaEventProducer implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(KafkaEventProducer.class);
    private final Producer<String, SpecificRecord> producer;
    private final String sensors;
    private final String hubs;

    public KafkaEventProducer(KafkaProperties properties,
                              @Value("${collector.topics.sensors}") String sensors,
                              @Value("${collector.topics.hubs}") String hubs) {
        this.producer = new KafkaProducer<>(properties.buildProducerProperties(null));
        this.sensors = sensors;
        this.hubs = hubs;
    }

    public void send(SensorEventAvro event) {
        publish(sensors, event.getHubId(), event.getTimestamp(), event);
    }

    public void send(HubEventAvro event) {
        publish(hubs, event.getHubId(), event.getTimestamp(), event);
    }

    private void publish(String topic, String hubId, Instant time, SpecificRecord event) {
        var message = new ProducerRecord<String, SpecificRecord>(topic, null, time.toEpochMilli(), hubId, event);
        try {
            var metadata = producer.send(message).get();
            log.info("Published {} to topic {}, partition {}, offset {}", event.getSchema().getName(),
                    metadata.topic(), metadata.partition(), metadata.offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw unavailable(topic, e);
        } catch (ExecutionException | KafkaException e) {
            throw unavailable(topic, e);
        }
    }

    private ResponseStatusException unavailable(String topic, Exception error) {
        log.warn("Failed to publish event to topic {}", topic, error);
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka publish failed", error);
    }

    @Override
    public void close() {
        try {
            producer.flush();
        } finally {
            producer.close(Duration.ofSeconds(10));
        }
    }
}
