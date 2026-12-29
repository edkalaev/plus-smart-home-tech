package ru.yandex.practicum.collector.exception;

public class DuplicateScenarioException extends RuntimeException {
    public DuplicateScenarioException(String hubId, String name) {
        super("Scenario '" + name + "' already exists in hub '" + hubId + "'");
    }
}
