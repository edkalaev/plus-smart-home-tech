package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import ru.yandex.practicum.analyzer.dto.DeviceCommand;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Service
@RequiredArgsConstructor
public class SnapshotService {
    private final ScenarioCommandService commandService;
    private final HubRouterClient hubRouterClient;

    public void process(SensorsSnapshotAvro snapshot) {
        for (DeviceCommand command : commandService.findCommands(snapshot)) {
            hubRouterClient.sendAction(command);
        }
    }

    public void stopRetries() {
        hubRouterClient.stopRetries();
    }
}
