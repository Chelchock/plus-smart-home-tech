package ru.yandex.practicum.collector;

import com.google.protobuf.Empty;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import net.devh.boot.grpc.server.service.GrpcService;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

@GrpcService
public class EventController extends CollectorControllerGrpc.CollectorControllerImplBase {
    private static final Logger log = LoggerFactory.getLogger(EventController.class);
    private final KafkaEventProducer producer;

    public EventController(KafkaEventProducer producer) {
        this.producer = producer;
    }

    @Override
    public void collectSensorEvent(SensorEventProto request, StreamObserver<Empty> observer) {
        collect(() -> producer.send(EventMapper.toAvro(request)), observer);
    }

    @Override
    public void collectHubEvent(HubEventProto request, StreamObserver<Empty> observer) {
        collect(() -> producer.send(EventMapper.toAvro(request)), observer);
    }

    private void collect(Runnable publish, StreamObserver<Empty> observer) {
        try {
            publish.run();
        } catch (IllegalArgumentException e) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
            return;
        } catch (KafkaException e) {
            observer.onError(Status.UNAVAILABLE.withDescription("Kafka publish failed").asRuntimeException());
            return;
        } catch (RuntimeException e) {
            log.error("Failed to collect event", e);
            observer.onError(Status.INTERNAL.withDescription("Failed to collect event").asRuntimeException());
            return;
        }
        observer.onNext(Empty.getDefaultInstance());
        observer.onCompleted();
    }
}
