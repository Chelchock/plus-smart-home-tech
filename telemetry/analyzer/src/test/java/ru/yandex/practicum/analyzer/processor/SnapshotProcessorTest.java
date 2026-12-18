package ru.yandex.practicum.analyzer.processor;

import io.grpc.Status;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.service.ScenarioEvaluator;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SnapshotProcessorTest {
    @Test
    void continuesAfterRouterTimeout() {
        var evaluator = mock(ScenarioEvaluator.class);
        var router = mock(HubRouterClient.class);
        var snapshot = new SensorsSnapshotAvro("home", Instant.now(), Map.of());
        var first = new Action(null, "light", ActionTypeAvro.INVERSE, null);
        var second = new Action(null, "fan", ActionTypeAvro.ACTIVATE, null);
        when(evaluator.evaluate(snapshot)).thenReturn(List.of(
                new ScenarioEvaluator.Command("night", first), new ScenarioEvaluator.Command("night", second)));
        doThrow(Status.DEADLINE_EXCEEDED.asRuntimeException()).when(router).execute("home", "night", first);

        new SnapshotProcessor(evaluator, router).process(snapshot);

        verify(router).execute("home", "night", first);
        verify(router).execute("home", "night", second);
    }
}
