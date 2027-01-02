package ru.yandex.practicum.analyzer.client;

import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.analyzer.dto.DeviceCommand;
import ru.yandex.practicum.analyzer.model.enums.ActionType;
import ru.yandex.practicum.analyzer.service.ScenarioCommandService;
import ru.yandex.practicum.analyzer.service.SnapshotService;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class HubRouterClientTest {
    private static final Instant TIME = Instant.ofEpochSecond(1_700_000_000L, 123_456_789);

    @Mock
    private HubRouterControllerBlockingStub stub;
    @Mock
    private HubRouterControllerBlockingStub deadlineStub;
    private HubRouterClient client;

    @BeforeEach
    void setUp() {
        when(stub.withDeadlineAfter(5, TimeUnit.SECONDS)).thenReturn(deadlineStub);
        client = new HubRouterClient(stub);
    }

    @ParameterizedTest
    @CsvSource({
            "ACTIVATE,",
            "DEACTIVATE,",
            "INVERSE,",
            "SET_VALUE, 0",
            "SET_VALUE, 42",
            "SET_VALUE, -7"
    })
    void sendsOneActionWithDeadline(ActionType type, Integer value) {
        DeviceCommand command = new DeviceCommand("hub-1", "Вечер", "sensor-2", type, value, TIME);
        when(deadlineStub.handleDeviceAction(any())).thenReturn(Empty.getDefaultInstance());

        client.sendAction(command);

        ArgumentCaptor<DeviceActionRequest> captor = ArgumentCaptor.forClass(DeviceActionRequest.class);
        verify(stub).withDeadlineAfter(5, TimeUnit.SECONDS);
        verify(deadlineStub).handleDeviceAction(captor.capture());
        verifyNoMoreInteractions(stub, deadlineStub);

        DeviceActionRequest request = captor.getValue();
        assertThat(request.getHubId()).isEqualTo(command.hubId());
        assertThat(request.getScenarioName()).isEqualTo(command.scenarioName());
        assertThat(request.hasAction()).isTrue();
        assertThat(request.getAction().getSensorId()).isEqualTo(command.sensorId());
        assertThat(request.getAction().getType()).isEqualTo(ActionTypeProto.valueOf(type.name()));
        assertThat(request.getAction().hasValue()).isEqualTo(value != null);
        if (value != null) {
            assertThat(request.getAction().getValue()).isEqualTo(value);
        }

        assertThat(request.hasTimestamp()).isTrue();
        Timestamp timestamp = request.getTimestamp();
        assertThat(timestamp.getSeconds()).isEqualTo(TIME.getEpochSecond());
        assertThat(timestamp.getNanos()).isEqualTo(TIME.getNano());
        assertThat(Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos())).isEqualTo(TIME);
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {"UNAVAILABLE", "DEADLINE_EXCEEDED"})
    void propagatesOriginalErrorWithoutRetryingInverse(Status.Code code) {
        DeviceCommand command = new DeviceCommand("hub-1", "Вечер", "sensor-2", ActionType.INVERSE, null, TIME);
        StatusRuntimeException error = code.toStatus().asRuntimeException();
        when(deadlineStub.handleDeviceAction(any())).thenThrow(error);

        assertThatThrownBy(() -> client.sendAction(command)).isSameAs(error);

        verify(stub).withDeadlineAfter(5, TimeUnit.SECONDS);
        verify(deadlineStub).handleDeviceAction(any());
        verifyNoMoreInteractions(stub, deadlineStub);
    }

    @Test
    void retriesOnlyUnavailableCommandWithSameDeadlineAndContinuesSnapshot() {
        var commands = mock(ScenarioCommandService.class);
        var snapshot = new SensorsSnapshotAvro("hub", TIME, Map.of());
        when(commands.findCommands(snapshot)).thenReturn(List.of(
                new DeviceCommand("hub", "night", "first", ActionType.INVERSE, null, TIME),
                new DeviceCommand("hub", "night", "second", ActionType.SET_VALUE, 42, TIME),
                new DeviceCommand("hub", "night", "third", ActionType.DEACTIVATE, null, TIME)));
        when(deadlineStub.handleDeviceAction(any())).thenReturn(Empty.getDefaultInstance())
                .thenThrow(Status.UNAVAILABLE.asRuntimeException()).thenReturn(Empty.getDefaultInstance());

        new SnapshotService(commands, client).process(snapshot);

        verify(commands).findCommands(snapshot);
        verify(stub, times(3)).withDeadlineAfter(5, TimeUnit.SECONDS);
        var requests = ArgumentCaptor.forClass(DeviceActionRequest.class);
        verify(deadlineStub, times(4)).handleDeviceAction(requests.capture());
        assertThat(requests.getAllValues()).extracting(r -> r.getAction().getSensorId())
                .containsExactly("first", "second", "second", "third");
        assertThat(requests.getAllValues().get(2)).isEqualTo(requests.getAllValues().get(1));
    }

    @Test
    void exhaustsThreeAttemptsWithIncreasingBackoff() {
        var retrying = spy(client);
        doReturn(true).when(retrying).awaitRetry(100);
        doReturn(true).when(retrying).awaitRetry(200);
        var command = new DeviceCommand("hub", "night", "lamp", ActionType.ACTIVATE, null, TIME);
        var failure = Status.UNAVAILABLE.asRuntimeException();
        when(deadlineStub.handleDeviceAction(any())).thenThrow(failure);

        assertThatThrownBy(() -> retrying.sendAction(command)).isSameAs(failure);

        var order = inOrder(retrying, deadlineStub);
        order.verify(deadlineStub).handleDeviceAction(any());
        order.verify(retrying).awaitRetry(100);
        order.verify(deadlineStub).handleDeviceAction(any());
        order.verify(retrying).awaitRetry(200);
        order.verify(deadlineStub).handleDeviceAction(any());
        verify(stub).withDeadlineAfter(5, TimeUnit.SECONDS);
        verifyNoMoreInteractions(stub, deadlineStub);
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {"INVALID_ARGUMENT", "PERMISSION_DENIED", "DEADLINE_EXCEEDED"})
    void doesNotRetryPermanentFailureOrExpiredDeadline(Status.Code code) {
        var command = new DeviceCommand("hub", "night", "lamp", ActionType.DEACTIVATE, null, TIME);
        var failure = code.toStatus().asRuntimeException();
        when(deadlineStub.handleDeviceAction(any())).thenThrow(failure);

        assertThatThrownBy(() -> client.sendAction(command)).isSameAs(failure);

        verify(deadlineStub).handleDeviceAction(any());
        verifyNoMoreInteractions(deadlineStub);
    }

    @Test
    void stopUnblocksBackoffWithoutResending() throws Exception {
        var retrying = spy(client);
        var waiting = new CountDownLatch(1);
        doAnswer(call -> {
            waiting.countDown();
            return retrying.awaitRetry(60_000);
        }).when(retrying).awaitRetry(100);
        var command = new DeviceCommand("hub", "night", "lamp", ActionType.ACTIVATE, null, TIME);
        var failure = Status.UNAVAILABLE.asRuntimeException();
        when(deadlineStub.handleDeviceAction(any())).thenThrow(failure);
        var task = new FutureTask<Void>(() -> {
            retrying.sendAction(command);
            return null;
        });
        Thread.ofPlatform().daemon().start(task);
        assertThat(waiting.await(5, TimeUnit.SECONDS)).isTrue();
        new SnapshotService(mock(), retrying).stopRetries();

        assertThatThrownBy(() -> task.get(5, TimeUnit.SECONDS)).hasCause(failure);
        verify(deadlineStub).handleDeviceAction(any());
        verifyNoMoreInteractions(deadlineStub);
    }
}
