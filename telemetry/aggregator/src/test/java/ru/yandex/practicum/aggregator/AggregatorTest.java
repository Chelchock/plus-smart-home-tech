package ru.yandex.practicum.aggregator;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import ru.yandex.practicum.kafka.deserializer.SensorsSnapshotDeserializer;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "logging.level.root=WARN")
@EmbeddedKafka(partitions = 1, kraft = true, topics = {"telemetry.sensors.v1", "telemetry.snapshots.v1"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class AggregatorTest {
    private static final String OUTPUT = "telemetry.snapshots.v1";

    @Autowired
    private EmbeddedKafkaBroker broker;
    @Autowired
    private KafkaSettings properties;
    private KafkaProducer<String, SensorEventAvro> producer;

    @Test
    void publishesOnlyChangedSnapshotsAndKeepsHubsSeparate() throws Exception {
        var props = KafkaTestUtils.consumerProps("snapshot-test", "false", broker);
        producer = new KafkaProducer<>(properties.producerConfig());
        try (var sender = producer;
             var consumer = new KafkaConsumer<>(props, new StringDeserializer(), new SensorsSnapshotDeserializer())) {
            broker.consumeFromAnEmbeddedTopic(consumer, OUTPUT);
            var time = Instant.parse("2026-03-01T10:00:00Z");
            send("home", "s1", time, new SwitchSensorAvro(false));
            var first = KafkaTestUtils.getSingleRecord(consumer, OUTPUT);
            assertThat(first.key()).isEqualTo("home");
            assertThat(first.value().getSensorsState()).containsOnlyKeys("s1");

            send("home", "s1", time.plusSeconds(1), new SwitchSensorAvro(false));
            send("home", "s1", time.minusSeconds(1), new SwitchSensorAvro(true));
            send("office", "s1", time, new LightSensorAvro(50, 20));
            var office = KafkaTestUtils.getSingleRecord(consumer, OUTPUT);
            assertThat(office.key()).isEqualTo("office");
            assertThat(office.value().getSensorsState().get("s1").getData()).isEqualTo(new LightSensorAvro(50, 20));

            send("home", "s2", time.plusSeconds(2), new TemperatureSensorAvro(20, 68));
            var home = KafkaTestUtils.getSingleRecord(consumer, OUTPUT).value();
            assertThat(home.getHubId()).isEqualTo("home");
            assertThat(home.getTimestamp()).isEqualTo(time.plusSeconds(2));
            assertThat(home.getSensorsState()).containsOnlyKeys("s1", "s2");
            assertThat(home.getSensorsState().get("s1").getData()).isEqualTo(new SwitchSensorAvro(false));
            assertThat(consumer.poll(Duration.ofMillis(200)).isEmpty()).isTrue();
        }
    }

    private void send(String hub, String id, Instant timestamp, Object payload) throws Exception {
        producer.send(new ProducerRecord<>("telemetry.sensors.v1", hub, new SensorEventAvro(id, hub, timestamp, payload)));
    }
}
