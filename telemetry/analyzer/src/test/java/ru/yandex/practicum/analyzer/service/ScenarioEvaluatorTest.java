package ru.yandex.practicum.analyzer.service;

import ru.yandex.practicum.analyzer.model.Condition;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ScenarioEvaluatorTest {
    @ParameterizedTest
    @CsvSource({
            "TEMPERATURE, LOWER_THAN, 22, true",
            "TEMPERATURE, GREATER_THAN, 21, false",
            "CO2LEVEL, EQUALS, 800, true",
            "HUMIDITY, GREATER_THAN, 50, true",
            "SWITCH, EQUALS, 0, false"
    })
    void checksClimateReading(ConditionTypeAvro type, ConditionOperationAvro operation, int value, boolean expected) {
        var condition = new Condition(null, "climate", type, operation, value);
        var state = new SensorStateAvro(Instant.EPOCH, new ClimateSensorAvro(21, 60, 800));
        var snapshot = new SensorsSnapshotAvro("home", Instant.EPOCH, Map.of("climate", state));
        assertThat(ScenarioEvaluator.matches(condition, snapshot)).isEqualTo(expected);
    }
}
