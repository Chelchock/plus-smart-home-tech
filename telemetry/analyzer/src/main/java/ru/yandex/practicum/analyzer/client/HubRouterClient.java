package ru.yandex.practicum.analyzer.client;

import ru.yandex.practicum.analyzer.model.Action;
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
public class HubRouterClient {
    @GrpcClient("hub-router")
    private HubRouterControllerBlockingStub client;

    public void execute(String hub, String scenario, Action action) {
        var command = DeviceActionProto.newBuilder()
                .setSensorId(action.getSensorId())
                .setType(ActionTypeProto.valueOf(action.getType().name()));
        if (action.getValue() != null) {
            command.setValue(action.getValue());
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
