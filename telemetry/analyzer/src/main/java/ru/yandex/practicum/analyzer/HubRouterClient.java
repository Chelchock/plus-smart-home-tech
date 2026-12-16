package ru.yandex.practicum.analyzer;

import com.google.protobuf.Timestamp;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Component
class HubRouterClient {
    @GrpcClient("hub-router")
    private HubRouterControllerBlockingStub client;

    void execute(String hub, String scenario, Action action) {
        var command = DeviceActionProto.newBuilder()
                .setSensorId(action.sensorId)
                .setType(ActionTypeProto.valueOf(action.type.name()));
        if (action.value != null) {
            command.setValue(action.value);
        }
        var now = Instant.now();
        var request = DeviceActionRequest.newBuilder()
                .setHubId(hub)
                .setScenarioName(scenario)
                .setAction(command)
                .setTimestamp(Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()))
                .build();
        client.withDeadlineAfter(5, TimeUnit.SECONDS).handleDeviceAction(request);
    }
}
