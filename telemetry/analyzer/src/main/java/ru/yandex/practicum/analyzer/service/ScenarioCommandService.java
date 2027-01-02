package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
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

@Slf4j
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
        log.debug("Loading scenarios hubId={} snapshotTimestamp={}", snapshot.getHubId(), snapshot.getTimestamp());
        List<Scenario> loaded = scenarios.findWithConditionsByHubId(snapshot.getHubId());
        if (log.isDebugEnabled()) {
            log.debug("Loaded scenarios hubId={} count={} names={}", snapshot.getHubId(), loaded.size(),
                    loaded.stream().map(Scenario::getName).toList());
        }
        List<Long> matchingIds = loaded.stream()
                .filter(scenario -> evaluator.matches(scenario, snapshot))
                .map(Scenario::getId)
                .toList();
        if (matchingIds.isEmpty()) {
            log.debug("Evaluated snapshot hubId={} snapshotTimestamp={} matched=0 commands=0",
                    snapshot.getHubId(), snapshot.getTimestamp());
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
        log.debug("Evaluated snapshot hubId={} snapshotTimestamp={} matched={} commands={}",
                snapshot.getHubId(), snapshot.getTimestamp(), matchingIds.size(), commands.size());
        return commands;
    }
}
