package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;

@Service
@RequiredArgsConstructor
@Slf4j
public class SensorService {
    private final SensorRepository sensors;
    private final ScenarioRepository scenarios;
    private final ScenarioDeletionService scenarioDeletionService;

    @Transactional
    public void addSensor(String hubId, DeviceAddedEventAvro event) {
        String id = event.getId();
        if (sensors.insertIfAbsent(new Sensor(id, hubId)) == 1) {
            log.info("Added sensor {} to hub {}", id, hubId);
            return;
        }

        Sensor existing = sensors.findById(id).orElseThrow();
        if (hubId.equals(existing.getHubId())) {
            log.debug("Sensor {} already registered in hub {}", id, hubId);
        } else {
            log.warn("Rejected sensor {} for hub {} because it belongs to hub {}", id, hubId, existing.getHubId());
        }
    }

    @Transactional
    public void removeSensor(String hubId, DeviceRemovedEventAvro event) {
        String id = event.getId();
        if (sensors.findByIdAndHubId(id, hubId).isEmpty()) {
            log.debug("Sensor {} not found in hub {}", id, hubId);
            return;
        }

        scenarioDeletionService.deleteScenarios(scenarios.findIdsBySensor(hubId, id));
        sensors.deleteByIdAndHubId(id, hubId);
        log.info("Removed sensor {} from hub {}", id, hubId);
    }
}
