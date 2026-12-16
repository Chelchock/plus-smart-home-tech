package ru.yandex.practicum.collector;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import java.util.List;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = HubEvent.DeviceAdded.class, name = "DEVICE_ADDED"),
        @JsonSubTypes.Type(value = HubEvent.DeviceRemoved.class, name = "DEVICE_REMOVED"),
        @JsonSubTypes.Type(value = HubEvent.ScenarioAdded.class, name = "SCENARIO_ADDED"),
        @JsonSubTypes.Type(value = HubEvent.ScenarioRemoved.class, name = "SCENARIO_REMOVED")
})
public sealed interface HubEvent {
    String hubId();

    Instant timestamp();

    SpecificRecord payload();

    default HubEventAvro toAvro() {
        return new HubEventAvro(hubId(), timestamp() == null ? Instant.now() : timestamp(), payload());
    }

    record DeviceAdded(@NotBlank String hubId, Instant timestamp,
            @NotBlank String id, @NotNull DeviceTypeAvro deviceType) implements HubEvent {
        @Override
        public SpecificRecord payload() {
            return new DeviceAddedEventAvro(id, deviceType);
        }
    }

    record DeviceRemoved(@NotBlank String hubId, Instant timestamp,
            @NotBlank String id) implements HubEvent {
        @Override
        public SpecificRecord payload() {
            return new DeviceRemovedEventAvro(id);
        }
    }

    record ScenarioAdded(@NotBlank String hubId, Instant timestamp,
            @NotBlank String name,
                         @NotNull List<@NotNull @Valid Condition> conditions,
                         @NotNull List<@NotNull @Valid Action> actions) implements HubEvent {
        @Override
        public SpecificRecord payload() {
            return new ScenarioAddedEventAvro(name, conditions.stream().map(Condition::toAvro).toList(),
                    actions.stream().map(Action::toAvro).toList());
        }
    }

    record ScenarioRemoved(@NotBlank String hubId, Instant timestamp,
            @NotBlank String name) implements HubEvent {
        @Override
        public SpecificRecord payload() {
            return new ScenarioRemovedEventAvro(name);
        }
    }

    record Condition(@NotBlank String sensorId, @NotNull ConditionTypeAvro type,
                     @NotNull ConditionOperationAvro operation, Object value) {
        @AssertTrue(message = "Condition value must be an integer, boolean or null")
        @JsonIgnore
        public boolean isValueSupported() {
            return value == null || value instanceof Integer || value instanceof Boolean;
        }

        ScenarioConditionAvro toAvro() {
            return new ScenarioConditionAvro(sensorId, type, operation, value);
        }
    }

    record Action(@NotBlank String sensorId, @NotNull ActionTypeAvro type, Integer value) {
        DeviceActionAvro toAvro() {
            return new DeviceActionAvro(sensorId, type, value);
        }
    }
}
