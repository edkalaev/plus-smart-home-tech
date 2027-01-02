package ru.yandex.practicum.analyzer.service;

import io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import ru.yandex.practicum.analyzer.dto.DeviceCommand;
import ru.yandex.practicum.analyzer.model.enums.ActionType;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class SnapshotServiceTest {
    private final ScenarioCommandService commands = mock(ScenarioCommandService.class);
    private final HubRouterClient client = mock(HubRouterClient.class);
    private final SnapshotService service = new SnapshotService(commands, client);
    private final SensorsSnapshotAvro snapshot = new SensorsSnapshotAvro("hub", Instant.EPOCH, Map.of());
    private final DeviceCommand first = command("first");
    private final DeviceCommand second = command("second");

    @Test
    void sendsNothingForEmptyList() {
        when(commands.findCommands(snapshot)).thenReturn(List.of());

        service.process(snapshot);

        verifyNoInteractions(client);
    }

    @Test
    void recalculatesAndSendsCommandsInOrderForEverySnapshot() {
        when(commands.findCommands(snapshot)).thenReturn(List.of(first, second));

        service.process(snapshot);
        service.process(snapshot);

        verify(commands, times(2)).findCommands(snapshot);
        var order = inOrder(client);
        order.verify(client).sendAction(first);
        order.verify(client).sendAction(second);
        order.verify(client).sendAction(first);
        order.verify(client).sendAction(second);
        verifyNoMoreInteractions(client);
    }

    @Test
    void propagatesRouterFailureWithoutRetryOrSendingRemainingCommands() {
        var failure = Status.UNAVAILABLE.asRuntimeException();
        when(commands.findCommands(snapshot)).thenReturn(List.of(first, second, command("third")));
        doThrow(failure).when(client).sendAction(second);

        assertThatThrownBy(() -> service.process(snapshot)).isSameAs(failure);

        verify(client).sendAction(first);
        verify(client).sendAction(second);
        verifyNoMoreInteractions(client);
    }

    @Test
    void propagatesDatabaseFailureBeforeSending() {
        var failure = new DataAccessResourceFailureException("Database unavailable");
        when(commands.findCommands(snapshot)).thenThrow(failure);

        assertThatThrownBy(() -> service.process(snapshot)).isSameAs(failure);

        verifyNoInteractions(client);
    }

    private DeviceCommand command(String sensorId) {
        return new DeviceCommand("hub", "night", sensorId, ActionType.ACTIVATE, null, Instant.EPOCH);
    }
}
