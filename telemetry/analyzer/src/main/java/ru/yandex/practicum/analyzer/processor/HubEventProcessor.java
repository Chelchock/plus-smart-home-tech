package ru.yandex.practicum.analyzer.processor;

import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.util.HashSet;

@Service
public class HubEventProcessor {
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
                var existing = sensors.findById(added.getId());
                if (existing.isEmpty()) {
                    sensors.save(new Sensor(added.getId(), hub, added.getType()));
                } else if (!hub.equals(existing.get().getHubId())) {
                    throw new IllegalArgumentException("Device " + added.getId() + " belongs to another hub");
                }
            }
            case DeviceRemovedEventAvro removed -> sensors.findById(removed.getId())
                    .filter(sensor -> hub.equals(sensor.getHubId()))
                    .ifPresent(sensor -> {
                        scenarios.deleteAll(scenarios.referencing(hub, sensor.getId()));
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

        var scenario = scenarios.findByHubIdAndName(hub, event.getName())
                .orElseGet(() -> new Scenario(hub, event.getName()));
        scenario.getConditions().clear();
        scenario.getActions().clear();
        for (var input : event.getConditions()) {
            Integer value = switch (input.getValue()) {
                case null -> throw new IllegalArgumentException("Missing condition value");
                case Boolean b -> b ? 1 : 0;
                case Integer i -> i;
                default -> throw new IllegalArgumentException("Condition requires a value");
            };
            scenario.getConditions().add(new Condition(scenario, input.getSensorId(),
                    input.getType(), input.getOperation(), value));
        }
        for (var input : event.getActions()) {
            scenario.getActions().add(new Action(scenario, input.getSensorId(), input.getType(), input.getValue()));
        }
        scenarios.save(scenario);
    }
}
