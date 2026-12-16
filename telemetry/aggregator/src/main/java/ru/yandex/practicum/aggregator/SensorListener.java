package ru.yandex.practicum.aggregator;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.concurrent.ExecutionException;

@Component
class SensorListener {
    private final SnapshotAggregator aggregator;
    private final KafkaTemplate<String, SensorsSnapshotAvro> producer;
    private final String topic;

    SensorListener(SnapshotAggregator aggregator, KafkaTemplate<String, SensorsSnapshotAvro> producer,
                   @Value("${aggregator.topics.snapshots}") String topic) {
        this.aggregator = aggregator;
        this.producer = producer;
        this.topic = topic;
    }

    @KafkaListener(topics = "${aggregator.topics.sensors}", concurrency = "1")
    public void consume(SensorEventAvro event) throws ExecutionException, InterruptedException {
        var pending = aggregator.prepare(event);
        if (pending.isEmpty()) {
            return;
        }
        var snapshot = pending.get();
        try {
            producer.send(topic, snapshot.getHubId(), snapshot).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        }
        aggregator.confirm(snapshot, event.getId());
    }
}
