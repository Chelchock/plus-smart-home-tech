package ru.yandex.practicum.collector;

import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.*;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "logging.level.root=WARN")
@EmbeddedKafka(partitions = 1, kraft = true, topics = {"telemetry.sensors.v1", "telemetry.hubs.v1"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CollectorTest {
    private static final Instant TIME = Instant.parse("2026-01-02T03:04:05.123Z");
    @Autowired
    private TestRestTemplate http;
    @Autowired
    private EmbeddedKafkaBroker broker;
    private KafkaConsumer<String, byte[]> consumer;

    @BeforeAll
    void connect() {
        consumer = new KafkaConsumer<>(KafkaTestUtils.consumerProps("collector-test", "false", broker),
                new StringDeserializer(), new ByteArrayDeserializer());
        broker.consumeFromAllEmbeddedTopics(consumer);
    }

    @AfterAll
    void close() {
        if (consumer != null) {
            consumer.close();
        }
    }

    private HttpStatusCode post(String path, String json) {
        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return http.postForEntity("/events/" + path, new HttpEntity<>(json, headers), String.class).getStatusCode();
    }

    private <T extends SpecificRecord> T collect(String path, String fields, Class<T> type) throws Exception {
        String body = """
                {"hubId":"h1","timestamp":"%s",%s}
                """.formatted(TIME, fields);
        assertThat(post(path, body)).isEqualTo(HttpStatus.OK);
        var record = KafkaTestUtils.getSingleRecord(consumer, "telemetry." + path + ".v1");
        assertThat(record.key()).isEqualTo("h1");
        assertThat(record.timestamp()).isEqualTo(TIME.toEpochMilli());
        var decoder = DecoderFactory.get().binaryDecoder(record.value(), null);
        return new SpecificDatumReader<>(type).read(null, decoder);
    }

    @Test
    void sensorReadings() throws Exception {
        sensor("CLIMATE", "\"temperatureC\":21,\"humidity\":40,\"co2Level\":500", new ClimateSensorAvro(21, 40, 500));
        sensor("LIGHT", "\"linkQuality\":70,\"luminosity\":45", new LightSensorAvro(70, 45));
        sensor("MOTION", "\"linkQuality\":80,\"motion\":true,\"voltage\":3", new MotionSensorAvro(80, true, 3));
        sensor("SWITCH", "\"state\":false", new SwitchSensorAvro(false));
        sensor("TEMPERATURE", "\"temperatureC\":0,\"temperatureF\":32", new TemperatureSensorAvro(0, 32));
    }

    private void sensor(String type, String values, SpecificRecord payload) throws Exception {
        var event = collect("sensors", "\"id\":\"s1\",\"type\":\"" + type + "_SENSOR_EVENT\"," + values, SensorEventAvro.class);
        assertThat(event).isEqualTo(new SensorEventAvro("s1", "h1", TIME, payload));
    }

    @Test
    void hubChanges() throws Exception {
        hub("\"type\":\"DEVICE_ADDED\",\"id\":\"s1\",\"deviceType\":\"LIGHT_SENSOR\"",
                new DeviceAddedEventAvro("s1", DeviceTypeAvro.LIGHT_SENSOR));
        hub("\"type\":\"DEVICE_REMOVED\",\"id\":\"s1\"", new DeviceRemovedEventAvro("s1"));
        hub("""
                "type":"SCENARIO_ADDED","name":"night",
                "conditions":[{"sensorId":"s1","type":"MOTION","operation":"EQUALS","value":true},
                              {"sensorId":"s2","type":"LUMINOSITY","operation":"LOWER_THAN","value":10}],
                "actions":[{"sensorId":"lamp","type":"ACTIVATE"}]
                """, new ScenarioAddedEventAvro("night", List.of(
                new ScenarioConditionAvro("s1", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, true),
                new ScenarioConditionAvro("s2", ConditionTypeAvro.LUMINOSITY, ConditionOperationAvro.LOWER_THAN, 10)),
                List.of(new DeviceActionAvro("lamp", ActionTypeAvro.ACTIVATE, null))));
        hub("\"type\":\"SCENARIO_REMOVED\",\"name\":\"night\"", new ScenarioRemovedEventAvro("night"));
    }

    private void hub(String fields, SpecificRecord payload) throws Exception {
        assertThat(collect("hubs", fields, HubEventAvro.class)).isEqualTo(new HubEventAvro("h1", TIME, payload));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "sensors|{\"type\":\"SWITCH_SENSOR_EVENT\",\"id\":\"s\",\"hubId\":\"h\"}",
            "sensors|{\"type\":\"UNKNOWN\"}",
            "hubs|{\"type\":\"DEVICE_REMOVED\",\"id\":\"s\",\"hubId\":\" \"}",
            "hubs|{\"type\":\"SCENARIO_ADDED\",\"name\":\"a\",\"hubId\":\"h\",\"conditions\":[{}],\"actions\":[]}"
    })
    void invalidEvents(String path, String body) {
        assertThat(post(path, body)).isEqualTo(HttpStatus.BAD_REQUEST);
    }
}
