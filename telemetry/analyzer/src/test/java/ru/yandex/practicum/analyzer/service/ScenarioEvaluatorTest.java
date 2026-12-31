package ru.yandex.practicum.analyzer.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.model.enums.ConditionOperation;
import ru.yandex.practicum.analyzer.model.enums.ConditionType;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static ru.yandex.practicum.analyzer.model.enums.ConditionOperation.EQUALS;
import static ru.yandex.practicum.analyzer.model.enums.ConditionOperation.GREATER_THAN;
import static ru.yandex.practicum.analyzer.model.enums.ConditionOperation.LOWER_THAN;
import static ru.yandex.practicum.analyzer.model.enums.ConditionType.CO2LEVEL;
import static ru.yandex.practicum.analyzer.model.enums.ConditionType.HUMIDITY;
import static ru.yandex.practicum.analyzer.model.enums.ConditionType.LUMINOSITY;
import static ru.yandex.practicum.analyzer.model.enums.ConditionType.MOTION;
import static ru.yandex.practicum.analyzer.model.enums.ConditionType.SWITCH;
import static ru.yandex.practicum.analyzer.model.enums.ConditionType.TEMPERATURE;

class ScenarioEvaluatorTest {
    private final ScenarioEvaluator evaluator = new ScenarioEvaluator();
    private final Scenario scenario = new Scenario("hub", "test");

    @ParameterizedTest
    @MethodSource("readings")
    void matchesExpectedReading(ConditionType type, Object data, int expected) {
        addCondition("sensor", type, EQUALS, expected);

        assertThat(evaluator.matches(scenario, snapshot(data))).isTrue();
    }

    private static Stream<Arguments> readings() {
        ClimateSensorAvro climate = new ClimateSensorAvro(21, 45, 1000);
        return Stream.of(
                arguments(MOTION, new MotionSensorAvro(90, true, 3), 1),
                arguments(MOTION, new MotionSensorAvro(90, false, 3), 0),
                arguments(SWITCH, new SwitchSensorAvro(true), 1),
                arguments(SWITCH, new SwitchSensorAvro(false), 0),
                arguments(LUMINOSITY, new LightSensorAvro(90, 0), 0),
                arguments(TEMPERATURE, new TemperatureSensorAvro(-10, 14), -10),
                arguments(TEMPERATURE, climate, 21),
                arguments(HUMIDITY, climate, 45),
                arguments(CO2LEVEL, climate, 1000)
        );
    }

    @ParameterizedTest
    @CsvSource({
            "EQUALS,       1000, true",
            "EQUALS,       2000, false",
            "GREATER_THAN, 2000, true",
            "GREATER_THAN, 1000, false",
            "GREATER_THAN,  500, false",
            "LOWER_THAN,    500, true",
            "LOWER_THAN,   1000, false",
            "LOWER_THAN,   2000, false"
    })
    void comparesActualWithThreshold(ConditionOperation operation, int actual, boolean expected) {
        addCondition("sensor", CO2LEVEL, operation, 1000);

        assertThat(evaluator.matches(scenario, snapshot(new ClimateSensorAvro(21, 45, actual))))
                .isEqualTo(expected);
    }

    @ParameterizedTest
    @CsvSource({
            ", EQUALS, 0",
            "SWITCH, , 0",
            "SWITCH, EQUALS, "
    })
    void rejectsIncompleteCondition(ConditionType type, ConditionOperation operation, Integer value) {
        addCondition("sensor", type, operation, value);

        assertThat(evaluator.matches(scenario, snapshot(new SwitchSensorAvro(false)))).isFalse();
    }

    @ParameterizedTest
    @MethodSource("missingOrIncompatibleStates")
    void rejectsUnavailableReading(Map<String, SensorStateAvro> states) {
        addCondition("sensor", MOTION, EQUALS, 0);

        assertThat(evaluator.matches(scenario, new SensorsSnapshotAvro("hub", Instant.EPOCH, states))).isFalse();
    }

    private static Stream<Arguments> missingOrIncompatibleStates() {
        return Stream.of(
                arguments((Object) null),
                arguments(Map.of()),
                arguments(Map.of("other", state(new MotionSensorAvro(90, false, 3)))),
                arguments(Map.of("sensor", state(null))),
                arguments(Map.of("sensor", state(new SwitchSensorAvro(false))))
        );
    }

    @Test
    void rejectsEmptyScenario() {
        assertThat(evaluator.matches(scenario, snapshot(new SwitchSensorAvro(true)))).isFalse();
    }

    @Test
    void rejectsAnotherHub() {
        addCondition("sensor", SWITCH, EQUALS, 1);
        SensorsSnapshotAvro snapshot = snapshot(new SwitchSensorAvro(true));
        snapshot.setHubId("other");

        assertThat(evaluator.matches(scenario, snapshot)).isFalse();
    }

    @ParameterizedTest
    @CsvSource({"15, true", "10, false", "20, false"})
    void checksBothBoundsForOneSensor(int temperature, boolean expected) {
        addCondition("sensor", TEMPERATURE, GREATER_THAN, 10);
        addCondition("sensor", TEMPERATURE, LOWER_THAN, 20);

        assertThat(evaluator.matches(scenario, snapshot(new TemperatureSensorAvro(temperature, 60))))
                .isEqualTo(expected);
    }

    @ParameterizedTest
    @CsvSource({"kitchen, true", "bedroom, false"})
    void usesSpecifiedSensorId(String sensorId, boolean expected) {
        addCondition(sensorId, TEMPERATURE, LOWER_THAN, 20);
        SensorsSnapshotAvro snapshot = new SensorsSnapshotAvro("hub", Instant.EPOCH, Map.of(
                "kitchen", state(new TemperatureSensorAvro(15, 59)),
                "bedroom", state(new TemperatureSensorAvro(25, 77))));

        assertThat(evaluator.matches(scenario, snapshot)).isEqualTo(expected);
    }

    @ParameterizedTest(name = "включение света — освещённость {0}, движение {1} → {2}")
    @CsvSource({"15, true, true", "15, false, false", "25, true, false", "20, true, false"})
    void turnsOnLightOnlyWhenDarkAndMotionDetected(int luminosity, boolean motion, boolean expected) {
        addCondition("light", LUMINOSITY, LOWER_THAN, 20);
        addCondition("motion", MOTION, EQUALS, 1);
        SensorsSnapshotAvro snapshot = new SensorsSnapshotAvro("hub", Instant.EPOCH, Map.of(
                "light", state(new LightSensorAvro(90, luminosity)),
                "motion", state(new MotionSensorAvro(90, motion, 3))));

        assertThat(evaluator.matches(scenario, snapshot)).isEqualTo(expected);
    }

    @Test
    void repeatedEvaluationPreservesInputs() {
        addCondition("sensor", HUMIDITY, EQUALS, 45);
        ScenarioCondition link = scenario.getConditions().getFirst();
        SensorsSnapshotAvro snapshot = snapshot(new ClimateSensorAvro(21, 45, 1000));
        SensorsSnapshotAvro original = SensorsSnapshotAvro.newBuilder(snapshot).build();

        assertThat(evaluator.matches(scenario, snapshot)).isTrue();
        assertThat(evaluator.matches(scenario, snapshot)).isTrue();
        assertThat(snapshot).usingRecursiveComparison().isEqualTo(original);
        assertThat(scenario.getConditions()).containsExactly(link);
    }

    private void addCondition(String sensorId, ConditionType type, ConditionOperation operation, Integer value) {
        Sensor sensor = new Sensor(sensorId, scenario.getHubId());
        Condition condition = new Condition(type, operation, value);
        scenario.getConditions().add(new ScenarioCondition(scenario, sensor, condition));
    }

    private SensorsSnapshotAvro snapshot(Object data) {
        return new SensorsSnapshotAvro("hub", Instant.EPOCH, Map.of("sensor", state(data)));
    }

    private static SensorStateAvro state(Object data) {
        return new SensorStateAvro(Instant.EPOCH, data);
    }
}
