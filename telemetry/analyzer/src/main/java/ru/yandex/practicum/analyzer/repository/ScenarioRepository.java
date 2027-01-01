package ru.yandex.practicum.analyzer.repository;

import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import ru.yandex.practicum.analyzer.model.Scenario;

public interface ScenarioRepository extends JpaRepository<Scenario, Long> {

    List<Scenario> findByHubId(String hubId);

    @Query("""
            select s from Scenario s
            left join fetch s.conditions c
            left join fetch c.condition
            where s.hubId = :hubId
            """)
    List<Scenario> findWithConditionsByHubId(String hubId);

    @Query("""
            select s from Scenario s
            left join fetch s.actions a
            left join fetch a.action
            where s.id in :scenarioIds
            """)
    List<Scenario> findWithActionsByIdIn(List<Long> scenarioIds);

    Optional<Scenario> findByHubIdAndName(String hubId, String name);

    @Query("""
            select s.id from Scenario s
            where s.hubId = :hubId and (
                exists (select 1 from ScenarioCondition c where c.scenario = s and c.id.sensorId = :sensorId)
                or exists (select 1 from ScenarioAction a where a.scenario = s and a.id.sensorId = :sensorId)
            )
            """)
    List<Long> findIdsBySensor(String hubId, String sensorId);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("delete from Scenario s where s.id in :scenarioIds")
    void deleteByIds(List<Long> scenarioIds);
}
