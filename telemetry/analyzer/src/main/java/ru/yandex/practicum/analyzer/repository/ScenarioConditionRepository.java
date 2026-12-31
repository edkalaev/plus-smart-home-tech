package ru.yandex.practicum.analyzer.repository;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.model.id.ScenarioConditionId;

public interface ScenarioConditionRepository extends JpaRepository<ScenarioCondition, ScenarioConditionId> {

    @Query("select distinct l.id.conditionId from ScenarioCondition l where l.id.scenarioId in :scenarioIds")
    List<Long> findConditionIds(List<Long> scenarioIds);

    @Modifying
    @Query("delete from ScenarioCondition l where l.id.scenarioId in :scenarioIds")
    void deleteByScenarioIds(List<Long> scenarioIds);
}
