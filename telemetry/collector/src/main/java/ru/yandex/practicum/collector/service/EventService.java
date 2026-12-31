package ru.yandex.practicum.collector.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.exception.DuplicateScenarioException;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

@Service
@RequiredArgsConstructor
public class EventService {
    private final KafkaEventProducer kafkaEventProducer;
    private final ConcurrentHashMap<ScenarioKey, CompletableFuture<Void>> scenarios = new ConcurrentHashMap<>();

    private record ScenarioKey(String hubId, String name) {
    }

    public CompletableFuture<Void> collectHubEventAvro(HubEventAvro event) {
        return switch (event.getPayload()) {
            case ScenarioAddedEventAvro added ->
                    addScenario(event, new ScenarioKey(event.getHubId(), added.getName()));
            case ScenarioRemovedEventAvro removed ->
                    removeScenario(event, new ScenarioKey(event.getHubId(), removed.getName()));
            default -> sendHubEvent(event);
        };
    }

    private CompletableFuture<Void> addScenario(HubEventAvro event, ScenarioKey key) {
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

    private CompletableFuture<Void> removeScenario(HubEventAvro event, ScenarioKey key) {
        CompletableFuture<Void> reservation = scenarios.get(key);
        if (reservation == null) {
            return sendHubEvent(event);
        }

        // Дожидаемся завершения добавления без блокировки потока, даже если оно завершилось ошибкой.
        return reservation.thenCompose(ignored -> sendHubEvent(event))
                .thenRun(() -> scenarios.remove(key, reservation));
    }

    private CompletableFuture<Void> sendHubEvent(HubEventAvro event) {
        return kafkaEventProducer.sendHubEvent(event).thenApply(metadata -> null);
    }
}
