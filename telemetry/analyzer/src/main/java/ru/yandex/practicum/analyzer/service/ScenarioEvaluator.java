package ru.yandex.practicum.analyzer.service;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.util.ArrayList;
import java.util.List;

@Service
public class ScenarioEvaluator {
    private final ScenarioRepository scenarios;

    public ScenarioEvaluator(ScenarioRepository scenarios) {
        this.scenarios = scenarios;
    }

    public record Command(String scenarioName, Action action) {
    }

    @Transactional(readOnly = true)
    public List<Command> evaluate(SensorsSnapshotAvro snapshot) {
        var commands = new ArrayList<Command>();
        for (var scenario : scenarios.findByHubId(snapshot.getHubId())) {
            var conditions = scenario.getConditions();
            if (!conditions.isEmpty() && conditions.stream().allMatch(c -> matches(c, snapshot))) {
                scenario.getActions().forEach(action -> commands.add(new Command(scenario.getName(), action)));
            }
        }
        return commands;
    }

    static boolean matches(Condition condition, SensorsSnapshotAvro snapshot) {
        var state = snapshot.getSensorsState().get(condition.getSensorId());
        if (state == null || condition.getValue() == null) {
            return false;
        }
        Object data = state.getData();
        Integer actual = switch (condition.getType()) {
            case MOTION -> data instanceof MotionSensorAvro s ? (s.getMotion() ? 1 : 0) : null;
            case SWITCH -> data instanceof SwitchSensorAvro s ? (s.getState() ? 1 : 0) : null;
            case LUMINOSITY -> data instanceof LightSensorAvro s ? s.getLuminosity() : null;
            case HUMIDITY -> data instanceof ClimateSensorAvro s ? s.getHumidity() : null;
            case CO2LEVEL -> data instanceof ClimateSensorAvro s ? s.getCo2Level() : null;
            case TEMPERATURE -> switch (data) {
                case ClimateSensorAvro s -> s.getTemperatureC();
                case TemperatureSensorAvro s -> s.getTemperatureC();
                default -> null;
            };
        };
        return actual != null && switch (condition.getOperation()) {
            case EQUALS -> actual.equals(condition.getValue());
            case GREATER_THAN -> actual > condition.getValue();
            case LOWER_THAN -> actual < condition.getValue();
        };
    }
}
