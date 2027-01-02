package ru.yandex.practicum.analyzer.service;

public final class ScenarioSensorException extends IllegalArgumentException {
    public enum Reason { MISSING, FOREIGN_HUB }

    private final Reason reason;

    public ScenarioSensorException(Reason reason, String hubId, String scenario, String sensorId) {
        super("hubId=%s scenarioName=%s sensorId=%s reason=%s".formatted(hubId, scenario, sensorId, reason));
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
