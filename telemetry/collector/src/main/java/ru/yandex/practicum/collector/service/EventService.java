package ru.yandex.practicum.collector.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.exception.DuplicateScenarioException;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.hub.ScenarioAddedEvent;
import ru.yandex.practicum.collector.model.hub.ScenarioRemovedEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

@Service
@RequiredArgsConstructor
public class EventService {
    private final SensorEventMapper sensorEventMapper;
    private final HubEventMapper hubEventMapper;
    private final KafkaEventProducer kafkaEventProducer;
    private final ConcurrentHashMap<ScenarioKey, CompletableFuture<Void>> scenarios = new ConcurrentHashMap<>();

    private record ScenarioKey(String hubId, String name) {
    }

    public CompletableFuture<Void> collectSensorEvent(SensorEvent event) {
        SensorEventAvro avro = sensorEventMapper.toAvro(event);
        return kafkaEventProducer.sendSensorEvent(avro).thenApply(metadata -> null);
    }

    public CompletableFuture<Void> collectHubEvent(HubEvent event) {
        return switch (event) {
            case ScenarioAddedEvent added -> addScenario(added);
            case ScenarioRemovedEvent removed -> removeScenario(removed);
            default -> sendHubEvent(event);
        };
    }

    private CompletableFuture<Void> addScenario(ScenarioAddedEvent event) {
        ScenarioKey key = new ScenarioKey(event.getHubId(), event.getName());
        CompletableFuture<Void> reservation = new CompletableFuture<>();
        if (scenarios.putIfAbsent(key, reservation) != null) {
            throw new DuplicateScenarioException(key.hubId(), key.name());
        }

        try {
            return sendHubEvent(event).whenComplete((ignored, error) -> {
                if (error != null) {
                    scenarios.remove(key, reservation);
                }
                reservation.complete(null);
            });
        } catch (RuntimeException e) {
            scenarios.remove(key, reservation);
            reservation.complete(null);
            throw e;
        }
    }

    private CompletableFuture<Void> removeScenario(ScenarioRemovedEvent event) {
        ScenarioKey key = new ScenarioKey(event.getHubId(), event.getName());
        CompletableFuture<Void> reservation = scenarios.get(key);
        if (reservation == null) {
            return sendHubEvent(event);
        }

        // Дожидаемся завершения добавления без блокировки потока, даже если оно завершилось ошибкой.
        return reservation.thenCompose(ignored -> sendHubEvent(event))
                .thenRun(() -> scenarios.remove(key, reservation));
    }

    private CompletableFuture<Void> sendHubEvent(HubEvent event) {
        HubEventAvro avro = hubEventMapper.toAvro(event);
        return kafkaEventProducer.sendHubEvent(avro).thenApply(metadata -> null);
    }
}
