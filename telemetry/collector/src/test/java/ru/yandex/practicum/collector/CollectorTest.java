package ru.yandex.practicum.collector;

import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import net.devh.boot.grpc.server.config.GrpcServerProperties;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.ClimateSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.ConditionOperationProto;
import ru.yandex.practicum.grpc.telemetry.event.ConditionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceRemovedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.LightSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.MotionSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioRemovedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SwitchSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.TemperatureSensorProto;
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
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {"grpc.server.port=0", "logging.level.root=WARN"})
@EmbeddedKafka(partitions = 1, kraft = true, topics = {"telemetry.sensors.v1", "telemetry.hubs.v1"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CollectorTest {
    private static final Instant TIME = Instant.parse("2026-01-02T03:04:05.123Z");
    @Autowired
    private GrpcServerProperties server;
    private ManagedChannel channel;
    private CollectorControllerGrpc.CollectorControllerBlockingStub client;
    @Autowired
    private EmbeddedKafkaBroker broker;
    private KafkaConsumer<String, byte[]> consumer;

    @BeforeAll
    void connect() {
        channel = ManagedChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
        client = CollectorControllerGrpc.newBlockingStub(channel);
        consumer = new KafkaConsumer<>(KafkaTestUtils.consumerProps("collector-test", "false", broker),
                new StringDeserializer(), new ByteArrayDeserializer());
        broker.consumeFromAllEmbeddedTopics(consumer);
    }

    @AfterAll
    void close() {
        if (channel != null) {
            channel.shutdownNow();
        }
        if (consumer != null) {
            consumer.close();
        }
    }

    private static final Timestamp STAMP = Timestamp.newBuilder().setSeconds(TIME.getEpochSecond())
            .setNanos(TIME.getNano()).build();

    private <T extends SpecificRecord> T read(String path, Class<T> type) throws Exception {
        var record = KafkaTestUtils.getSingleRecord(consumer, "telemetry." + path + ".v1");
        assertThat(record.key()).isEqualTo("h1");
        assertThat(record.timestamp()).isEqualTo(TIME.toEpochMilli());
        var decoder = DecoderFactory.get().binaryDecoder(record.value(), null);
        return new SpecificDatumReader<>(type).read(null, decoder);
    }

    private void sensor(SensorEventProto.Builder event, SpecificRecord payload) throws Exception {
        client.collectSensorEvent(event.setId("s1").setHubId("h1").setTimestamp(STAMP).build());
        assertThat(read("sensors", SensorEventAvro.class)).isEqualTo(new SensorEventAvro("s1", "h1", TIME, payload));
    }

    private void hub(HubEventProto.Builder event, SpecificRecord payload) throws Exception {
        client.collectHubEvent(event.setHubId("h1").setTimestamp(STAMP).build());
        assertThat(read("hubs", HubEventAvro.class)).isEqualTo(new HubEventAvro("h1", TIME, payload));
    }

    @Test
    void sensorReadings() throws Exception {
        sensor(SensorEventProto.newBuilder().setClimateSensor(ClimateSensorProto.newBuilder()
                .setTemperatureC(21).setHumidity(40).setCo2Level(500)), new ClimateSensorAvro(21, 40, 500));
        sensor(SensorEventProto.newBuilder().setLightSensor(LightSensorProto.newBuilder()
                .setLinkQuality(70).setLuminosity(45)), new LightSensorAvro(70, 45));
        sensor(SensorEventProto.newBuilder().setMotionSensor(MotionSensorProto.newBuilder()
                .setLinkQuality(80).setMotion(true).setVoltage(3)), new MotionSensorAvro(80, true, 3));
        sensor(SensorEventProto.newBuilder().setSwitchSensor(SwitchSensorProto.newBuilder().setState(false)),
                new SwitchSensorAvro(false));
        sensor(SensorEventProto.newBuilder().setTemperatureSensor(TemperatureSensorProto.newBuilder()
                .setTemperatureF(32)), new TemperatureSensorAvro(0, 32));
    }

    @Test
    void hubChanges() throws Exception {
        hub(HubEventProto.newBuilder().setDeviceAdded(DeviceAddedEventProto.newBuilder().setId("s1")
                .setType(DeviceTypeProto.LIGHT_SENSOR)), new DeviceAddedEventAvro("s1", DeviceTypeAvro.LIGHT_SENSOR));
        hub(HubEventProto.newBuilder().setDeviceRemoved(DeviceRemovedEventProto.newBuilder().setId("s1")),
                new DeviceRemovedEventAvro("s1"));
        hub(HubEventProto.newBuilder().setScenarioAdded(ScenarioAddedEventProto.newBuilder().setName("night")
                .addCondition(ScenarioConditionProto.newBuilder().setSensorId("s1").setBoolValue(false))
                .addCondition(ScenarioConditionProto.newBuilder().setSensorId("s2").setType(ConditionTypeProto.LUMINOSITY)
                        .setOperation(ConditionOperationProto.LOWER_THAN).setIntValue(10))
                .addAction(DeviceActionProto.newBuilder().setSensorId("lamp"))
                .addAction(DeviceActionProto.newBuilder().setSensorId("fan").setType(ActionTypeProto.SET_VALUE).setValue(0))),
                new ScenarioAddedEventAvro("night", List.of(
                        new ScenarioConditionAvro("s1", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, false),
                        new ScenarioConditionAvro("s2", ConditionTypeAvro.LUMINOSITY, ConditionOperationAvro.LOWER_THAN, 10)),
                        List.of(new DeviceActionAvro("lamp", ActionTypeAvro.ACTIVATE, null),
                                new DeviceActionAvro("fan", ActionTypeAvro.SET_VALUE, 0))));
        hub(HubEventProto.newBuilder().setScenarioRemoved(ScenarioRemovedEventProto.newBuilder().setName("night")),
                new ScenarioRemovedEventAvro("night"));
    }

    @Test
    void rejectsMissingPayload() {
        var error = Assertions.assertThrows(StatusRuntimeException.class, () ->
                client.collectSensorEvent(SensorEventProto.newBuilder().setHubId("h1").setId("s1").build()));
        assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void rejectsBlankHub() {
        var error = Assertions.assertThrows(StatusRuntimeException.class, () ->
                client.collectHubEvent(HubEventProto.newBuilder().setHubId(" ")
                        .setDeviceRemoved(DeviceRemovedEventProto.newBuilder().setId("s1")).build()));
        assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }
}
