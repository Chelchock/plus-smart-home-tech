package ru.yandex.practicum.aggregator;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Component
class SnapshotAggregator {
    private final Map<String, SensorsSnapshotAvro> snapshots = new HashMap<>();

    Optional<SensorsSnapshotAvro> prepare(SensorEventAvro event) {
        return prepare(event, snapshots.get(event.getHubId()));
    }

    Optional<SensorsSnapshotAvro> prepare(SensorEventAvro event, SensorsSnapshotAvro current) {
        var previous = current == null ? null : current.getSensorsState().get(event.getId());
        if (previous != null && (previous.getTimestamp().isAfter(event.getTimestamp())
                || previous.getData().equals(event.getPayload()))) {
            return Optional.empty();
        }

        Map<String, SensorStateAvro> states = current == null
                ? new HashMap<>() : new HashMap<>(current.getSensorsState());
        states.put(event.getId(), new SensorStateAvro(event.getTimestamp(), event.getPayload()));
        return Optional.of(new SensorsSnapshotAvro(event.getHubId(), event.getTimestamp(), states));
    }

    void confirm(SensorsSnapshotAvro snapshot) {
        snapshots.put(snapshot.getHubId(), snapshot);
    }
}
