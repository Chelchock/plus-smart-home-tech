package ru.yandex.practicum.analyzer;

import ru.yandex.practicum.analyzer.processor.HubEventProcessor;
import ru.yandex.practicum.analyzer.processor.SnapshotProcessor;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.mock.mockito.MockBean;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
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
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false", "logging.level.root=WARN"})
class AnalyzerTest {
    static EmbeddedPostgres postgres;

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) throws IOException {
        postgres = EmbeddedPostgres.start();
        registry.add("spring.datasource.url", () -> postgres.getJdbcUrl("postgres", "postgres"));
        registry.add("spring.datasource.username", () -> "postgres");
    }

    @AfterAll
    static void stop() throws IOException {
        if (postgres != null) {
            postgres.close();
        }
    }

    @Autowired HubEventProcessor hubs;
    @Autowired SnapshotProcessor snapshots;
    @Autowired SensorRepository sensors;
    @Autowired ScenarioRepository scenarios;
    @Autowired ConditionRepository conditions;
    @Autowired ActionRepository actions;
    @MockBean HubRouterClient router;

    private void send(Object payload) {
        hubs.process(new HubEventAvro("home", Instant.now(), payload));
    }

    private ScenarioAddedEventAvro rule(String target) {
        return new ScenarioAddedEventAvro("night", List.of(
                new ScenarioConditionAvro("motion", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, true),
                new ScenarioConditionAvro("light", ConditionTypeAvro.LUMINOSITY, ConditionOperationAvro.LOWER_THAN, 40)),
                List.of(new DeviceActionAvro(target, ActionTypeAvro.ACTIVATE, null)));
    }

    @Test
    void rejectsAnotherHubWithoutReassigningDevice() {
        var device = new DeviceAddedEventAvro("shared", DeviceTypeAvro.LIGHT_SENSOR);
        send(device);
        send(device);
        assertThatThrownBy(() -> hubs.process(new HubEventAvro("office", Instant.now(), device)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(sensors.findById("shared").orElseThrow().getHubId()).isEqualTo("home");
    }

    @Test
    void managesScenarioAndChecksEveryCondition() {
        send(new DeviceAddedEventAvro("motion", DeviceTypeAvro.MOTION_SENSOR));
        send(new DeviceAddedEventAvro("light", DeviceTypeAvro.LIGHT_SENSOR));
        send(new DeviceAddedEventAvro("lamp", DeviceTypeAvro.SWITCH_SENSOR));
        hubs.process(new HubEventAvro("office", Instant.now(), new DeviceAddedEventAvro("other", DeviceTypeAvro.SWITCH_SENSOR)));
        assertThatThrownBy(() -> send(rule("other"))).isInstanceOf(IllegalArgumentException.class);
        send(rule("lamp"));
        send(rule("lamp"));
        assertThat(conditions.count()).isEqualTo(2);
        assertThat(actions.count()).isOne();
        Instant now = Instant.now();
        var motion = new SensorStateAvro(now, new MotionSensorAvro(50, true, 3));
        snapshots.process(new SensorsSnapshotAvro("home", now, Map.of("motion", motion)));
        verifyNoInteractions(router);
        snapshots.process(new SensorsSnapshotAvro("home", now, Map.of("motion", motion,
                "light", new SensorStateAvro(now, new LightSensorAvro(50, 20)))));
        verify(router).execute(eq("home"), eq("night"), argThat(a -> a.getSensorId().equals("lamp")));
        send(new ScenarioRemovedEventAvro("night"));
        assertThat(actions.count()).isZero();
        send(rule("lamp"));
        send(new DeviceRemovedEventAvro("motion"));
        assertThat(scenarios.count()).isZero();
        assertThat(conditions.count()).isZero();
        assertThat(actions.count()).isZero();
    }
}
