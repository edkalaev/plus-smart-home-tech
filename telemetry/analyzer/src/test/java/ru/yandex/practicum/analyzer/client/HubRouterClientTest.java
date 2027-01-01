package ru.yandex.practicum.analyzer.client;

import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.analyzer.dto.DeviceCommand;
import ru.yandex.practicum.analyzer.model.enums.ActionType;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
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
}
