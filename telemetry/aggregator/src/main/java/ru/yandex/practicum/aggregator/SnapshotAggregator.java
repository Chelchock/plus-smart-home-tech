package ru.yandex.practicum.aggregator;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Component
class SnapshotAggregator {
    private record SensorKey(String hubId, String sensorId) {
    }

    private final Map<SensorKey, Instant> lastSeen = new HashMap<>();
    private final Map<String, SensorsSnapshotAvro> snapshots = new HashMap<>();

    Optional<SensorsSnapshotAvro> prepare(SensorEventAvro event) {
        var key = new SensorKey(event.getHubId(), event.getId());
        var current = snapshots.get(event.getHubId());
        var previous = current == null ? null : current.getSensorsState().get(event.getId());
        if (previous != null) {
            if (!event.getTimestamp().isAfter(lastSeen.getOrDefault(key, previous.getTimestamp()))) {
                return Optional.empty();
            }
            if (previous.getData().equals(event.getPayload())) {
                // Remember the latest observation so a delayed reading cannot roll it back.
                lastSeen.put(key, event.getTimestamp());
                return Optional.empty();
            }
        }

        Map<String, SensorStateAvro> states = current == null
                ? new HashMap<>() : new HashMap<>(current.getSensorsState());
        states.put(event.getId(), new SensorStateAvro(event.getTimestamp(), event.getPayload()));
        Instant time = current == null ? event.getTimestamp() : current.getTimestamp();
        if (event.getTimestamp().isAfter(time)) {
            time = event.getTimestamp();
        }
        return Optional.of(new SensorsSnapshotAvro(event.getHubId(), time, states));
    }

    void confirm(SensorsSnapshotAvro snapshot, String sensorId) {
        lastSeen.remove(new SensorKey(snapshot.getHubId(), sensorId));
        snapshots.put(snapshot.getHubId(), snapshot);
    }
}
