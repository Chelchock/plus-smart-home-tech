package ru.yandex.practicum.aggregator;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Captor;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SensorListenerTest {
    @Mock Consumer<String, SensorEventAvro> consumer;
    @Mock Producer<String, SensorsSnapshotAvro> producer;
    @Captor ArgumentCaptor<ProducerRecord<String, SensorsSnapshotAvro>> sent;
    private final SensorListener listener = new SensorListener(new SnapshotAggregator(), "snapshots");

    private ConsumerRecords<String, SensorEventAvro> batch() {
        var first = new SensorEventAvro("a", "home", Instant.EPOCH, new SwitchSensorAvro(true));
        var second = new SensorEventAvro("b", "home", Instant.EPOCH, new SwitchSensorAvro(false));
        return new ConsumerRecords<>(Map.of(new TopicPartition("sensors", 0), List.of(
                new ConsumerRecord<>("sensors", 0, 0, "home", first),
                new ConsumerRecord<>("sensors", 0, 1, "home", first),
                new ConsumerRecord<>("sensors", 0, 2, "home", second))));
    }

    @Test
    void flushesOnceBeforeCommittingAndSkipsRepeats() {
        listener.process(batch(), consumer, producer);
        var order = inOrder(producer, consumer);
        order.verify(producer, times(2)).send(sent.capture(), any());
        order.verify(producer).flush();
        order.verify(consumer).commitSync();
        assertThat(sent.getAllValues().getFirst().value().getSensorsState()).containsOnlyKeys("a");
        assertThat(sent.getValue().value().getSensorsState()).containsOnlyKeys("a", "b");

        listener.process(batch(), consumer, producer);
        verify(consumer, times(2)).commitSync();
        verifyNoMoreInteractions(producer);
    }

    @Test
    void failedCallbackLeavesBatchAvailableForRetry() {
        doAnswer(call -> {
            call.getArgument(1, Callback.class).onCompletion(null, new KafkaException("broker failure"));
            return null;
        }).when(producer).send(any(), any());

        assertThatThrownBy(() -> listener.process(batch(), consumer, producer)).isInstanceOf(KafkaException.class);
        verify(consumer, never()).commitSync();
        reset(producer);
        listener.process(batch(), consumer, producer);
        verify(producer, times(2)).send(any(), any());
        verify(consumer).commitSync();
    }
}
