package ru.yandex.practicum.analyzer.service;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.model.enums.ConditionOperation;
import ru.yandex.practicum.analyzer.model.enums.ConditionType;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.util.Map;

@Component
public class ScenarioEvaluator {
    public boolean matches(Scenario scenario, SensorsSnapshotAvro snapshot) {
        if (scenario == null || snapshot == null || scenario.getHubId() == null
                || !scenario.getHubId().equals(snapshot.getHubId())) {
            return false;
        }

        Map<String, SensorStateAvro> states = snapshot.getSensorsState();
        if (states == null || states.isEmpty() || scenario.getConditions().isEmpty()) {
            return false;
        }

        return scenario.getConditions().stream().allMatch(link -> matchesCondition(link, states));
    }

    private boolean matchesCondition(ScenarioCondition link, Map<String, SensorStateAvro> states) {
        Condition condition = link.getCondition();
        String sensorId = link.getId().getSensorId();
        if (sensorId == null || condition == null || condition.getType() == null
                || condition.getOperation() == null || condition.getValue() == null) {
            return false;
        }

        SensorStateAvro state = states.get(sensorId);
        if (state == null) {
            return false;
        }

        Integer actual = reading(condition.getType(), state.getData());
        return actual != null && compare(actual, condition.getOperation(), condition.getValue());
    }

    private Integer reading(ConditionType type, Object data) {
        return switch (data) {
            case MotionSensorAvro sensor when type == ConditionType.MOTION -> sensor.getMotion() ? 1 : 0;
            case SwitchSensorAvro sensor when type == ConditionType.SWITCH -> sensor.getState() ? 1 : 0;
            case LightSensorAvro sensor when type == ConditionType.LUMINOSITY -> sensor.getLuminosity();
            case TemperatureSensorAvro sensor when type == ConditionType.TEMPERATURE -> sensor.getTemperatureC();
            case ClimateSensorAvro sensor when type == ConditionType.TEMPERATURE -> sensor.getTemperatureC();
            case ClimateSensorAvro sensor when type == ConditionType.CO2LEVEL -> sensor.getCo2Level();
            case ClimateSensorAvro sensor when type == ConditionType.HUMIDITY -> sensor.getHumidity();
            case null, default -> null;
        };
    }

    private boolean compare(int actual, ConditionOperation operation, int expected) {
        return switch (operation) {
            case EQUALS -> actual == expected;
            case GREATER_THAN -> actual > expected;
            case LOWER_THAN -> actual < expected;
        };
    }
}
