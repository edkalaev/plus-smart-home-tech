package ru.yandex.practicum.analyzer.client;

import com.google.protobuf.Timestamp;
import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.dto.DeviceCommand;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;

import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class HubRouterClient {
    private static final long DEADLINE_SECONDS = 5;

    private final HubRouterControllerBlockingStub hubRouterClient;

    public HubRouterClient(@GrpcClient("hub-router") HubRouterControllerBlockingStub hubRouterClient) {
        this.hubRouterClient = hubRouterClient;
    }

    public void sendAction(DeviceCommand command) {
        DeviceActionProto.Builder action = DeviceActionProto.newBuilder()
                .setSensorId(command.sensorId())
                .setType(ActionTypeProto.valueOf(command.type().name()));
        if (command.value() != null) {
            action.setValue(command.value());
        }

        DeviceActionRequest request = DeviceActionRequest.newBuilder()
                .setHubId(command.hubId())
                .setScenarioName(command.scenarioName())
                .setAction(action)
                .setTimestamp(Timestamp.newBuilder()
                        .setSeconds(command.timestamp().getEpochSecond())
                        .setNanos(command.timestamp().getNano()))
                .build();

        try {
            hubRouterClient.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS)
                    .handleDeviceAction(request);
        } catch (StatusRuntimeException e) {
            log.error("Hub Router RPC failed: hubId={}, scenarioName={}, sensorId={}, type={}, status={}",
                    command.hubId(), command.scenarioName(), command.sensorId(), command.type(), e.getStatus());
            throw e;
        }
    }
}
