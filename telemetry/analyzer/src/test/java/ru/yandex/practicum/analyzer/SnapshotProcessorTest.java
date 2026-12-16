package ru.yandex.practicum.analyzer;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotProcessorTest {
    @ParameterizedTest
    @CsvSource({
            "TEMPERATURE, LOWER_THAN, 22, true",
            "TEMPERATURE, GREATER_THAN, 21, false",
            "CO2LEVEL, EQUALS, 800, true",
            "HUMIDITY, GREATER_THAN, 50, true",
            "SWITCH, EQUALS, 0, false"
    })
    void checksClimateReading(ConditionTypeAvro type, ConditionOperationAvro operation, int value, boolean expected) {
        var condition = new Condition();
        condition.sensorId = "climate";
        condition.type = type;
        condition.operation = operation;
        condition.value = value;
        var state = new SensorStateAvro(Instant.EPOCH, new ClimateSensorAvro(21, 60, 800));
        var snapshot = new SensorsSnapshotAvro("home", Instant.EPOCH, Map.of("climate", state));
        assertThat(SnapshotProcessor.matches(condition, snapshot)).isEqualTo(expected);
    }
}
