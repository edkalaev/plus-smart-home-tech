package ru.yandex.practicum.analyzer.repository;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.model.id.ScenarioActionId;

public interface ScenarioActionRepository extends JpaRepository<ScenarioAction, ScenarioActionId> {

    @Query("select distinct l.id.actionId from ScenarioAction l where l.id.scenarioId in :scenarioIds")
    List<Long> findActionIds(List<Long> scenarioIds);

    @Modifying
    @Query("delete from ScenarioAction l where l.id.scenarioId in :scenarioIds")
    void deleteByScenarioIds(List<Long> scenarioIds);
}
