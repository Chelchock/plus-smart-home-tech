package ru.yandex.practicum.collector;

import jakarta.validation.Valid;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/events")
public class EventController {
    private final KafkaTemplate<String, SpecificRecord> kafka;
    private final String sensors;
    private final String hubs;

    public EventController(KafkaTemplate<String, SpecificRecord> kafka,
                           @Value("${collector.topics.sensors}") String sensors,
                           @Value("${collector.topics.hubs}") String hubs) {
        this.kafka = kafka;
        this.sensors = sensors;
        this.hubs = hubs;
    }

    @PostMapping("/sensors")
    public CompletableFuture<Void> sensor(@Valid @RequestBody SensorEvent event) {
        var record = event.toAvro();
        return publish(sensors, event.hubId(), record.getTimestamp(), record);
    }

    @PostMapping("/hubs")
    public CompletableFuture<Void> hub(@Valid @RequestBody HubEvent event) {
        var record = event.toAvro();
        return publish(hubs, event.hubId(), record.getTimestamp(), record);
    }

    private CompletableFuture<Void> publish(String topic, String hubId, Instant time, SpecificRecord event) {
        var message = new ProducerRecord<String, SpecificRecord>(topic, null, time.toEpochMilli(), hubId, event);
        try {
            return kafka.send(message).<Void>thenApply(result -> null)
                    .exceptionally(error -> { throw unavailable(error); });
        } catch (org.apache.kafka.common.KafkaException | org.springframework.kafka.KafkaException error) {
            throw unavailable(error);
        }
    }

    private ResponseStatusException unavailable(Throwable error) {
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka publish failed", error);
    }
}
