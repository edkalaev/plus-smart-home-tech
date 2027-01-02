package ru.yandex.practicum.collector.controller;

import com.google.protobuf.Timestamp;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.ConditionOperationProto;
import ru.yandex.practicum.grpc.telemetry.event.ConditionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

final class EventValidator {
    // google.protobuf.Timestamp covers years 0001 through 9999 UTC.
    private static final long MIN_SECONDS = -62_135_596_800L;
    private static final long MAX_SECONDS = 253_402_300_799L;

    private EventValidator() {
    }

    static void validate(SensorEventProto event) {
        validateHeader(event.getHubId(), event.hasTimestamp(), event.getTimestamp());
        require(!event.getId().isBlank(), "sensor id");
    }

    static void validate(HubEventProto event) {
        validateHeader(event.getHubId(), event.hasTimestamp(), event.getTimestamp());
        if (event.hasDeviceAdded()) {
            var device = event.getDeviceAdded();
            require(!device.getId().isBlank(), "device id");
            require(device.getType() != DeviceTypeProto.UNRECOGNIZED, "device type");
        }
        if (event.hasDeviceRemoved()) {
            require(!event.getDeviceRemoved().getId().isBlank(), "device id");
        }
        if (event.hasScenarioRemoved()) {
            require(!event.getScenarioRemoved().getName().isBlank(), "scenario name");
        }
        if (event.hasScenarioAdded()) {
            var scenario = event.getScenarioAdded();
            require(!scenario.getName().isBlank(), "scenario name");
            for (var condition : scenario.getConditionList()) {
                require(!condition.getSensorId().isBlank(), "condition sensorId");
                require(condition.getType() != ConditionTypeProto.UNRECOGNIZED, "condition type");
                require(condition.getOperation() != ConditionOperationProto.UNRECOGNIZED, "condition operation");
            }
            for (var action : scenario.getActionList()) {
                require(!action.getSensorId().isBlank(), "action sensorId");
                require(action.getType() != ActionTypeProto.UNRECOGNIZED, "action type");
            }
        }
    }

    private static void validateHeader(String hubId, boolean hasTimestamp, Timestamp timestamp) {
        require(!hubId.isBlank(), "hubId");
        require(hasTimestamp && timestamp.getSeconds() >= MIN_SECONDS && timestamp.getSeconds() <= MAX_SECONDS
                && timestamp.getNanos() >= 0 && timestamp.getNanos() < 1_000_000_000, "timestamp");
    }

    private static void require(boolean valid, String field) {
        if (!valid) {
            throw new InvalidEventException("Missing or invalid " + field);
        }
    }

    static class InvalidEventException extends RuntimeException {
        InvalidEventException(String message) {
            super(message);
        }
    }
}
