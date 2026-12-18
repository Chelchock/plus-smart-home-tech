package ru.yandex.practicum.aggregator;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

@Component
class SensorListener {
    private final SnapshotAggregator aggregator;
    private final String topic;

    SensorListener(SnapshotAggregator aggregator, @Value("${aggregator.topics.snapshots}") String topic) {
        this.aggregator = aggregator;
        this.topic = topic;
    }

    void process(ConsumerRecords<String, SensorEventAvro> records,
                 Consumer<String, SensorEventAvro> consumer,
                 Producer<String, SensorsSnapshotAvro> producer) {
        if (records.isEmpty()) {
            return;
        }

        Map<String, SensorsSnapshotAvro> pending = new HashMap<>();
        var failure = new AtomicReference<Exception>();
        for (var record : records) {
            var event = record.value();
            var current = pending.get(event.getHubId());
            var next = current == null ? aggregator.prepare(event) : aggregator.prepare(event, current);
            if (next.isEmpty()) {
                continue;
            }

            var snapshot = next.get();
            pending.put(event.getHubId(), snapshot);
            producer.send(new ProducerRecord<>(topic, snapshot.getHubId(), snapshot), (metadata, error) -> {
                if (error != null) {
                    failure.compareAndSet(null, error);
                }
            });
        }

        if (!pending.isEmpty()) {
            producer.flush();
            if (failure.get() != null) {
                throw new KafkaException("Failed to publish snapshot batch", failure.get());
            }
        }
        pending.values().forEach(aggregator::confirm);
        consumer.commitSync();
    }
}
