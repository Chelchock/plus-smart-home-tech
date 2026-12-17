package ru.yandex.practicum.analyzer.processor;

import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import ru.yandex.practicum.analyzer.service.ScenarioEvaluator;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Component
public class SnapshotProcessor {
    private static final Logger log = LoggerFactory.getLogger(SnapshotProcessor.class);
    private final ScenarioEvaluator evaluator;
    private final HubRouterClient router;

    SnapshotProcessor(ScenarioEvaluator evaluator, HubRouterClient router) {
        this.evaluator = evaluator;
        this.router = router;
    }

    @KafkaListener(topics = "${analyzer.topics.snapshots}", groupId = "${analyzer.groups.snapshots}",
            properties = "value.deserializer=ru.yandex.practicum.kafka.deserializer.SensorsSnapshotDeserializer")
    public void process(SensorsSnapshotAvro snapshot) {
        for (var command : evaluator.evaluate(snapshot)) {
            try {
                router.execute(snapshot.getHubId(), command.scenarioName(), command.action());
            } catch (StatusRuntimeException e) {
                // Replaying the whole snapshot could apply INVERSE twice.
                log.warn("Hub Router failed: hub={}, scenario={}, device={}, status={}",
                        snapshot.getHubId(), command.scenarioName(), command.action().getSensorId(), e.getStatus());
            }
        }
    }
}
