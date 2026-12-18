package ru.yandex.practicum.collector;

import com.google.protobuf.Timestamp;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;

final class EventMapper {
    private EventMapper() {
    }

    static SensorEventAvro toAvro(SensorEventProto event) {
        SpecificRecord payload = switch (event.getPayloadCase()) {
            case MOTION_SENSOR -> {
                var sensor = event.getMotionSensor();
                yield new MotionSensorAvro(sensor.getLinkQuality(), sensor.getMotion(), sensor.getVoltage());
            }
            case TEMPERATURE_SENSOR -> {
                var sensor = event.getTemperatureSensor();
                yield new TemperatureSensorAvro(sensor.getTemperatureC(), sensor.getTemperatureF());
            }
            case LIGHT_SENSOR -> {
                var sensor = event.getLightSensor();
                yield new LightSensorAvro(sensor.getLinkQuality(), sensor.getLuminosity());
            }
            case CLIMATE_SENSOR -> {
                var sensor = event.getClimateSensor();
                yield new ClimateSensorAvro(sensor.getTemperatureC(), sensor.getHumidity(), sensor.getCo2Level());
            }
            case SWITCH_SENSOR -> new SwitchSensorAvro(event.getSwitchSensor().getState());
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Sensor payload is required");
        };
        return new SensorEventAvro(required(event.getId()), required(event.getHubId()),
                timestamp(event.hasTimestamp(), event.getTimestamp()), payload);
    }

    static HubEventAvro toAvro(HubEventProto event) {
        SpecificRecord payload = switch (event.getPayloadCase()) {
            case DEVICE_ADDED -> {
                var device = event.getDeviceAdded();
                yield new DeviceAddedEventAvro(required(device.getId()), DeviceTypeAvro.valueOf(device.getType().name()));
            }
            case DEVICE_REMOVED -> new DeviceRemovedEventAvro(required(event.getDeviceRemoved().getId()));
            case SCENARIO_ADDED -> {
                var scenario = event.getScenarioAdded();
                yield new ScenarioAddedEventAvro(required(scenario.getName()),
                        scenario.getConditionList().stream().map(EventMapper::condition).toList(),
                        scenario.getActionList().stream().map(EventMapper::action).toList());
            }
            case SCENARIO_REMOVED -> new ScenarioRemovedEventAvro(required(event.getScenarioRemoved().getName()));
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Hub payload is required");
        };
        return new HubEventAvro(required(event.getHubId()), timestamp(event.hasTimestamp(), event.getTimestamp()), payload);
    }

    private static ScenarioConditionAvro condition(ScenarioConditionProto condition) {
        Object value = switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        };
        return new ScenarioConditionAvro(required(condition.getSensorId()),
                ConditionTypeAvro.valueOf(condition.getType().name()),
                ConditionOperationAvro.valueOf(condition.getOperation().name()), value);
    }

    private static DeviceActionAvro action(DeviceActionProto action) {
        return new DeviceActionAvro(required(action.getSensorId()), ActionTypeAvro.valueOf(action.getType().name()),
                action.hasValue() ? action.getValue() : null);
    }

    private static Instant timestamp(boolean present, Timestamp time) {
        if (!present) {
            return Instant.now();
        }
        if (time.getSeconds() < 0 || time.getSeconds() > 253402300799L
                || time.getNanos() < 0 || time.getNanos() >= 1_000_000_000) {
            throw new IllegalArgumentException("Invalid event timestamp");
        }
        return Instant.ofEpochSecond(time.getSeconds(), time.getNanos());
    }

    private static String required(String value) {
        if (value.isBlank()) {
            throw new IllegalArgumentException("Identifier or name must not be blank");
        }
        return value;
    }
}
