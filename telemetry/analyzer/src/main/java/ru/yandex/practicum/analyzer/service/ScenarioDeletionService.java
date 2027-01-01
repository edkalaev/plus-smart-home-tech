package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioActionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
public class ScenarioDeletionService {
    private final ScenarioRepository scenarios;
    private final ScenarioConditionRepository scenarioConditions;
    private final ScenarioActionRepository scenarioActions;
    private final ConditionRepository conditions;
    private final ActionRepository actions;

    @Transactional
    public void deleteScenarios(List<Long> scenarioIds) {
        if (scenarioIds.isEmpty()) {
            return;
        }

        clearConfiguration(scenarioIds);
        scenarios.deleteByIds(scenarioIds);
    }

    @Transactional
    void clearConfiguration(List<Long> scenarioIds) {
        List<Long> conditionIds = scenarioConditions.findConditionIds(scenarioIds);
        List<Long> actionIds = scenarioActions.findActionIds(scenarioIds);
        scenarioConditions.deleteByScenarioIds(scenarioIds);
        scenarioActions.deleteByScenarioIds(scenarioIds);

        if (!conditionIds.isEmpty()) {
            conditions.deleteUnusedByIds(conditionIds);
        }
        if (!actionIds.isEmpty()) {
            actions.deleteUnusedByIds(actionIds);
        }
    }
}
