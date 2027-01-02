package ru.yandex.practicum.analyzer.repository;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import ru.yandex.practicum.analyzer.model.Action;

public interface ActionRepository extends JpaRepository<Action, Long> {

    @Modifying
    @Query("""
            delete from Action e where e.id in :ids
            and not exists (select 1 from ScenarioAction l where l.id.actionId = e.id)
            """)
    void deleteUnusedByIds(List<Long> ids);
}
