package ru.yandex.practicum.analyzer.client;

import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.dto.DeviceCommand;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class HubRouterClient {
    private static final long DEADLINE_SECONDS = 5;
    private static final int MAX_ATTEMPTS = 3;
    private static final long INITIAL_BACKOFF_MS = 100;

    private final CountDownLatch stopping = new CountDownLatch(1);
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

        // The same absolute deadline covers all attempts and backoff for this command.
        var stub = hubRouterClient.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS);
        long backoff = INITIAL_BACKOFF_MS;
        for (int attempt = 1; ; attempt++) {
            try {
                log.debug("Sending Hub Router RPC command={} attempt={}", command, attempt);
                stub.handleDeviceAction(request);
                log.debug("Hub Router RPC succeeded command={} attempt={}", command, attempt);
                return;
            } catch (StatusRuntimeException e) {
                boolean safe = switch (command.type()) {
                    case ACTIVATE, DEACTIVATE, SET_VALUE -> true;
                    case INVERSE -> false;
                };
                if (!safe || e.getStatus().getCode() != Status.Code.UNAVAILABLE
                        || attempt == MAX_ATTEMPTS || !awaitRetry(backoff)) {
                    log.error("Hub Router RPC failed: command={} attempt={} status={}", command, attempt, e.getStatus());
                    throw e;
                }
                log.warn("Retrying Hub Router command={} after {} ms", command, backoff);
                backoff *= 2;
            }
        }
    }

    boolean awaitRetry(long delayMillis) {
        try {
            return !stopping.await(delayMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    public void stopRetries() {
        stopping.countDown();
    }
}
