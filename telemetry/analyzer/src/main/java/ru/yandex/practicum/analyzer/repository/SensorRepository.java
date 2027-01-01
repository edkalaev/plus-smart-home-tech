package ru.yandex.practicum.analyzer.repository;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ru.yandex.practicum.analyzer.model.Sensor;

public interface SensorRepository extends JpaRepository<Sensor, String> {

    boolean existsByIdInAndHubId(Collection<String> ids, String hubId);

    List<Sensor> findAllByIdInAndHubId(Collection<String> ids, String hubId);

    Optional<Sensor> findByIdAndHubId(String id, String hubId);

    @Modifying(flushAutomatically = true)
    @Query(value = """
            INSERT INTO sensors (id, hub_id) VALUES (:#{#sensor.id}, :#{#sensor.hubId})
            ON CONFLICT (id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(@Param("sensor") Sensor sensor);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("delete from Sensor s where s.id = :id and s.hubId = :hubId")
    void deleteByIdAndHubId(String id, String hubId);
}
