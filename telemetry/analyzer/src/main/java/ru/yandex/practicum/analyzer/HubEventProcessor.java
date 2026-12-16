package ru.yandex.practicum.analyzer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.util.HashSet;

@Service
class HubEventProcessor {
    private final SensorRepository sensors;
    private final ScenarioRepository scenarios;

    HubEventProcessor(SensorRepository sensors, ScenarioRepository scenarios) {
        this.sensors = sensors;
        this.scenarios = scenarios;
    }

    @Transactional
    @KafkaListener(topics = "${analyzer.topics.hubs}", groupId = "${analyzer.groups.hubs}",
            properties = "value.deserializer=ru.yandex.practicum.kafka.deserializer.HubEventDeserializer")
    public void process(HubEventAvro event) {
        String hub = event.getHubId();
        switch (event.getPayload()) {
            case DeviceAddedEventAvro added -> {
                if (!sensors.existsById(added.getId())) {
                    var sensor = new Sensor();
                    sensor.id = added.getId();
                    sensor.hubId = hub;
                    sensor.type = added.getType();
                    sensors.save(sensor);
                }
            }
            case DeviceRemovedEventAvro removed -> sensors.findById(removed.getId())
                    .filter(sensor -> hub.equals(sensor.hubId))
                    .ifPresent(sensor -> {
                        scenarios.deleteAll(scenarios.referencing(hub, sensor.id));
                        scenarios.flush();
                        sensors.delete(sensor);
                    });
            case ScenarioAddedEventAvro added -> saveScenario(hub, added);
            case ScenarioRemovedEventAvro removed ->
                    scenarios.findByHubIdAndName(hub, removed.getName()).ifPresent(scenarios::delete);
            default -> throw new IllegalArgumentException("Unknown hub event");
        }
    }

    private void saveScenario(String hub, ScenarioAddedEventAvro event) {
        var ids = new HashSet<String>();
        event.getConditions().forEach(c -> ids.add(c.getSensorId()));
        event.getActions().forEach(a -> ids.add(a.getSensorId()));
        if (ids.isEmpty() || sensors.countByHubIdAndIdIn(hub, ids) != ids.size()) {
            throw new IllegalArgumentException("Unknown or foreign device in scenario " + event.getName());
        }

        var scenario = scenarios.findByHubIdAndName(hub, event.getName()).orElseGet(Scenario::new);
        scenario.hubId = hub;
        scenario.name = event.getName();
        scenario.conditions.clear();
        scenario.actions.clear();
        for (var input : event.getConditions()) {
            var condition = new Condition();
            condition.scenario = scenario;
            condition.sensorId = input.getSensorId();
            condition.type = input.getType();
            condition.operation = input.getOperation();
            condition.value = switch (input.getValue()) {
                case null -> throw new IllegalArgumentException("Missing condition value");
                case Boolean b -> b ? 1 : 0;
                case Integer i -> i;
                default -> throw new IllegalArgumentException("Condition requires a value");
            };
            scenario.conditions.add(condition);
        }
        for (var input : event.getActions()) {
            var action = new Action();
            action.scenario = scenario;
            action.sensorId = input.getSensorId();
            action.type = input.getType();
            action.value = input.getValue();
            scenario.actions.add(action);
        }
        scenarios.save(scenario);
    }
}
