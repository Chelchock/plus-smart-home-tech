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
        aggregator.confirm(first);
        assertThat(aggregator.prepare(event(1, false))).isEmpty();
        assertThat(aggregator.prepare(event(3, false))).isEmpty();
        assertThat(aggregator.prepare(event(0, true))).isEmpty();
        assertThat(aggregator.prepare(event(2, true))).isPresent();
        assertThat(aggregator.prepare(event(4, true))).isPresent();
        assertThat(first.getSensorsState().get("light").getData()).isEqualTo(new SwitchSensorAvro(false));
    }

    @Test
    void acceptsChangedReadingInSameMillisecond() {
        aggregator.confirm(aggregator.prepare(event(1, false)).orElseThrow());
        var changed = aggregator.prepare(event(1, true)).orElseThrow();
        assertThat(changed.getSensorsState().get("light").getData()).isEqualTo(new SwitchSensorAvro(true));
        aggregator.confirm(changed);
        assertThat(aggregator.prepare(event(1, true))).isEmpty();
    }

    @Test
    void retriesAnUnconfirmedChange() {
        aggregator.confirm(aggregator.prepare(event(1, false)).orElseThrow());
        var change = event(2, true);
        var pending = aggregator.prepare(change).orElseThrow();
        assertThat(aggregator.prepare(change)).contains(pending);
        aggregator.confirm(pending);
        assertThat(aggregator.prepare(change)).isEmpty();
    }
}
