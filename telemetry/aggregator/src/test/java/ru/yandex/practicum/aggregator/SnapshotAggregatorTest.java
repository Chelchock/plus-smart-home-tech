package ru.yandex.practicum.aggregator;

import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotAggregatorTest {
    private final SnapshotAggregator aggregator = new SnapshotAggregator();

    private SensorEventAvro event(long second, boolean state) {
        return new SensorEventAvro("light", "home", Instant.ofEpochSecond(second), new SwitchSensorAvro(state));
    }

    @Test
    void skipsDuplicatesAndOutOfOrderReadings() {
        var first = aggregator.prepare(event(1, false)).orElseThrow();
        aggregator.confirm(first, "light");
        assertThat(aggregator.prepare(event(1, false))).isEmpty();
        assertThat(aggregator.prepare(event(3, false))).isEmpty();
        assertThat(aggregator.prepare(event(2, true))).isEmpty();
        assertThat(aggregator.prepare(event(4, true))).isPresent();
        assertThat(first.getSensorsState().get("light").getData()).isEqualTo(new SwitchSensorAvro(false));
    }

    @Test
    void retriesAnUnconfirmedChange() {
        aggregator.confirm(aggregator.prepare(event(1, false)).orElseThrow(), "light");
        var change = event(2, true);
        var pending = aggregator.prepare(change).orElseThrow();
        assertThat(aggregator.prepare(change)).contains(pending);
        aggregator.confirm(pending, "light");
        assertThat(aggregator.prepare(change)).isEmpty();
    }
}
