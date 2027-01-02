package ru.yandex.practicum.analyzer.dto;

import ru.yandex.practicum.analyzer.model.enums.ActionType;

import java.time.Instant;

public record DeviceCommand(
        String hubId,
        String scenarioName,
        String sensorId,
        ActionType type,
        Integer value,
        Instant timestamp
) {
}
