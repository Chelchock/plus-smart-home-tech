package ru.yandex.practicum.collector;

import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/events")
public class EventController {
    private final KafkaEventProducer producer;

    public EventController(KafkaEventProducer producer) {
        this.producer = producer;
    }

    @PostMapping("/sensors")
    public void sensor(@Valid @RequestBody SensorEvent event) {
        producer.send(event.toAvro());
    }

    @PostMapping("/hubs")
    public void hub(@Valid @RequestBody HubEvent event) {
        producer.send(event.toAvro());
    }
}
