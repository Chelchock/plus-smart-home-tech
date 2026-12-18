package ru.yandex.practicum.aggregator;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Duration;
import java.util.List;

@Component
class KafkaWorker {
    private static final Logger log = LoggerFactory.getLogger(KafkaWorker.class);
    private final KafkaSettings properties;
    private final SensorListener listener;
    private final String topic;
    private final Thread worker = new Thread(this::run, "aggregator-consumer");
    private volatile boolean stopping;
    private volatile KafkaConsumer<String, SensorEventAvro> active;

    KafkaWorker(KafkaSettings properties, SensorListener listener, @Value("${aggregator.topics.sensors}") String topic) {
        this.properties = properties;
        this.listener = listener;
        this.topic = topic;
    }

    @PostConstruct
    void start() {
        worker.start();
    }

    private void run() {
        while (!stopping) {
            try (var consumer = new KafkaConsumer<String, SensorEventAvro>(properties.consumerConfig());
                 var producer = new KafkaProducer<String, SensorsSnapshotAvro>(properties.producerConfig())) {
                active = consumer;
                consumer.subscribe(List.of(topic));
                while (!stopping) {
                    listener.process(consumer.poll(Duration.ofMillis(250)), consumer, producer);
                }
            } catch (WakeupException e) {
                if (!stopping) {
                    throw e;
                }
            } catch (KafkaException e) {
                log.error("Kafka batch failed, restarting consumer", e);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            } finally {
                active = null;
            }
        }
    }

    @PreDestroy
    void stop() throws InterruptedException {
        stopping = true;
        var consumer = active;
        if (consumer != null) {
            consumer.wakeup();
        }
        worker.join(30000);
    }
}
