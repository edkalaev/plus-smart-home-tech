package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.model.enums.ActionType;
import ru.yandex.practicum.analyzer.model.enums.ConditionOperation;
import ru.yandex.practicum.analyzer.model.enums.ConditionType;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioActionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Service
@RequiredArgsConstructor
public class ScenarioService {
    private final SensorRepository sensors;
    private final ScenarioRepository scenarios;
    private final ConditionRepository conditions;
    private final ActionRepository actions;
    private final ScenarioConditionRepository scenarioConditions;
    private final ScenarioActionRepository scenarioActions;
    private final ScenarioDeletionService scenarioDeletionService;

    @Transactional
    public void addScenario(String hubId, ScenarioAddedEventAvro event) {
        String name = event.getName();
        Map<String, Sensor> devices = loadSensors(hubId, event);
        List<Condition> newConditions = event.getConditions().stream().map(this::toCondition).toList();
        List<Action> newActions = event.getActions().stream().map(this::toAction).toList();

        Scenario scenario = scenarios.findByHubIdAndName(hubId, name).orElse(null);
        if (scenario == null) {
            scenario = scenarios.save(new Scenario(hubId, name));
        } else {
            scenarioDeletionService.clearConfiguration(List.of(scenario.getId()));
        }

        conditions.saveAll(newConditions);
        actions.saveAll(newActions);
        List<ScenarioCondition> conditionLinks = new ArrayList<>();
        for (int i = 0; i < newConditions.size(); i++) {
            Sensor sensor = devices.get(event.getConditions().get(i).getSensorId());
            conditionLinks.add(new ScenarioCondition(scenario, sensor, newConditions.get(i)));
        }
        List<ScenarioAction> actionLinks = new ArrayList<>();
        for (int i = 0; i < newActions.size(); i++) {
            Sensor sensor = devices.get(event.getActions().get(i).getSensorId());
            actionLinks.add(new ScenarioAction(scenario, sensor, newActions.get(i)));
        }
        scenarioConditions.saveAll(conditionLinks);
        scenarioActions.saveAll(actionLinks);
    }

    @Transactional
    public void removeScenario(String hubId, ScenarioRemovedEventAvro event) {
        scenarios.findByHubIdAndName(hubId, event.getName())
                .ifPresent(scenario -> scenarioDeletionService.deleteScenarios(List.of(scenario.getId())));
    }

    private Map<String, Sensor> loadSensors(String hubId, ScenarioAddedEventAvro event) {
        Set<String> ids = new HashSet<>();
        event.getConditions().forEach(condition -> ids.add(condition.getSensorId()));
        event.getActions().forEach(action -> ids.add(action.getSensorId()));
        if (ids.isEmpty()) {
            return Map.of();
        }

        Map<String, Sensor> devices = new HashMap<>();
        for (Sensor sensor : sensors.findAllById(ids)) {
            if (!hubId.equals(sensor.getHubId())) {
                throw new ScenarioSensorException(ScenarioSensorException.Reason.FOREIGN_HUB,
                        hubId, event.getName(), sensor.getId());
            }
            devices.put(sensor.getId(), sensor);
        }
        ids.removeAll(devices.keySet());
        if (!ids.isEmpty()) {
            throw new ScenarioSensorException(ScenarioSensorException.Reason.MISSING,
                    hubId, event.getName(), ids.iterator().next());
        }
        return devices;
    }

    private Condition toCondition(ScenarioConditionAvro condition) {
        return new Condition(ConditionType.valueOf(condition.getType().name()),
                ConditionOperation.valueOf(condition.getOperation().name()), toInteger(condition.getValue()));
    }

    private Integer toInteger(Object value) {
        return switch (value) {
            case null -> null;
            case Integer number -> number;
            case Boolean flag -> flag ? 1 : 0;
            default -> throw new IllegalArgumentException("Unsupported condition value type: " + value.getClass());
        };
    }

    private Action toAction(DeviceActionAvro action) {
        return new Action(ActionType.valueOf(action.getType().name()), action.getValue());
    }
}
