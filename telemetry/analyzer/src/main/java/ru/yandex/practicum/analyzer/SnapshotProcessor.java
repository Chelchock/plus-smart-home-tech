package ru.yandex.practicum.analyzer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Component
class SnapshotProcessor {
    private final ScenarioRepository scenarios;
    private final HubRouterClient router;

    SnapshotProcessor(ScenarioRepository scenarios, HubRouterClient router) {
        this.scenarios = scenarios;
        this.router = router;
    }

    @KafkaListener(topics = "${analyzer.topics.snapshots}", groupId = "${analyzer.groups.snapshots}",
            properties = "value.deserializer=ru.yandex.practicum.kafka.deserializer.SensorsSnapshotDeserializer")
    public void process(SensorsSnapshotAvro snapshot) {
        for (var scenario : scenarios.findByHubId(snapshot.getHubId())) {
            if (!scenario.conditions.isEmpty() && scenario.conditions.stream().allMatch(c -> matches(c, snapshot))) {
                scenario.actions.forEach(action -> router.execute(snapshot.getHubId(), scenario.name, action));
            }
        }
    }

    static boolean matches(Condition condition, SensorsSnapshotAvro snapshot) {
        var state = snapshot.getSensorsState().get(condition.sensorId);
        if (state == null || condition.value == null) {
            return false;
        }
        Object data = state.getData();
        Integer actual = switch (condition.type) {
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
        return actual != null && switch (condition.operation) {
            case EQUALS -> actual.equals(condition.value);
            case GREATER_THAN -> actual > condition.value;
            case LOWER_THAN -> actual < condition.value;
        };
    }
}
