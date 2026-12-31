package ru.yandex.practicum.analyzer.repository;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import ru.yandex.practicum.analyzer.model.Condition;

public interface ConditionRepository extends JpaRepository<Condition, Long> {

    @Modifying
    @Query("""
            delete from Condition e where e.id in :ids
            and not exists (select 1 from ScenarioCondition l where l.id.conditionId = e.id)
            """)
    void deleteUnusedByIds(List<Long> ids);
}
