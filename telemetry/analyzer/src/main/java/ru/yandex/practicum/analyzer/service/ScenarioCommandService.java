package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.dto.DeviceCommand;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Service
@RequiredArgsConstructor
public class ScenarioCommandService {
    private final ScenarioRepository scenarios;
    private final ScenarioEvaluator evaluator;

    @Transactional(
            readOnly = true,
            isolation = Isolation.REPEATABLE_READ
    )
    public List<DeviceCommand> findCommands(SensorsSnapshotAvro snapshot) {
        List<Long> matchingIds = scenarios.findWithConditionsByHubId(snapshot.getHubId()).stream()
                .filter(scenario -> evaluator.matches(scenario, snapshot))
                .map(Scenario::getId)
                .toList();
        if (matchingIds.isEmpty()) {
            return List.of();
        }

        List<Scenario> matching = scenarios.findWithActionsByIdIn(matchingIds);
        Instant timestamp = Instant.now();
        List<DeviceCommand> commands = new ArrayList<>();
        for (Scenario scenario : matching) {
            for (ScenarioAction link : scenario.getActions()) {
                Action action = link.getAction();
                commands.add(new DeviceCommand(scenario.getHubId(), scenario.getName(), link.getId().getSensorId(),
                        action.getType(), action.getValue(), timestamp));
            }
        }
        return commands;
    }
}
