package ru.yandex.practicum.analyzer.service;

import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.model.enums.ActionType;
import ru.yandex.practicum.analyzer.model.enums.ConditionOperation;
import ru.yandex.practicum.analyzer.model.enums.ConditionType;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioActionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({ScenarioService.class, ScenarioDeletionService.class})
@EnabledIfEnvironmentVariable(named = "RUN_POSTGRES_TESTS", matches = "true")
class ScenarioServiceTest {
    @Autowired
    private EntityManager entityManager;
    @Autowired
    private ScenarioService service;
    @Autowired
    private SensorRepository sensors;
    @Autowired
    private ScenarioRepository scenarios;
    @Autowired
    private ConditionRepository conditions;
    @Autowired
    private ActionRepository actions;
    @Autowired
    private ScenarioConditionRepository scenarioConditions;
    @Autowired
    private ScenarioActionRepository scenarioActions;

    private final String hub = UUID.randomUUID().toString();
    private final String otherHub = UUID.randomUUID().toString();
    private final String id = UUID.randomUUID().toString();
    private final String otherId = UUID.randomUUID().toString();
    private final String name = " Night ";
    private final ScenarioRemovedEventAvro removed = new ScenarioRemovedEventAvro(name);

    @Test
    void storesAllTypesOperationsAndValuesWithoutLosingDuplicateConditions() {
        sensors.saveAll(List.of(new Sensor(id, hub), new Sensor(otherId, hub)));
        var motion = new ScenarioConditionAvro(id, ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, true);
        var event = new ScenarioAddedEventAvro(name, List.of(
                motion, motion,
                new ScenarioConditionAvro(id, ConditionTypeAvro.SWITCH, ConditionOperationAvro.EQUALS, false),
                new ScenarioConditionAvro(id, ConditionTypeAvro.LUMINOSITY, ConditionOperationAvro.GREATER_THAN, 0),
                new ScenarioConditionAvro(otherId, ConditionTypeAvro.TEMPERATURE, ConditionOperationAvro.LOWER_THAN, -7),
                new ScenarioConditionAvro(otherId, ConditionTypeAvro.CO2LEVEL, ConditionOperationAvro.GREATER_THAN, 800),
                new ScenarioConditionAvro(otherId, ConditionTypeAvro.HUMIDITY, ConditionOperationAvro.EQUALS, null)
        ), List.of(
                new DeviceActionAvro(id, ActionTypeAvro.ACTIVATE, null),
                new DeviceActionAvro(id, ActionTypeAvro.DEACTIVATE, 0),
                new DeviceActionAvro(id, ActionTypeAvro.INVERSE, null),
                new DeviceActionAvro(otherId, ActionTypeAvro.SET_VALUE, -3),
                new DeviceActionAvro(otherId, ActionTypeAvro.SET_VALUE, 20)
        ));

        service.addScenario(hub, event);
        flushAndClear();

        Scenario scenario = load();
        assertThat(scenario.getId()).isNotNull();
        assertThat(scenario.getConditions()).extracting(link -> link.getSensor().getId(),
                        link -> link.getCondition().getType(), link -> link.getCondition().getOperation(),
                        link -> link.getCondition().getValue())
                .containsExactlyInAnyOrder(
                        tuple(id, ConditionType.MOTION, ConditionOperation.EQUALS, 1),
                        tuple(id, ConditionType.MOTION, ConditionOperation.EQUALS, 1),
                        tuple(id, ConditionType.SWITCH, ConditionOperation.EQUALS, 0),
                        tuple(id, ConditionType.LUMINOSITY, ConditionOperation.GREATER_THAN, 0),
                        tuple(otherId, ConditionType.TEMPERATURE, ConditionOperation.LOWER_THAN, -7),
                        tuple(otherId, ConditionType.CO2LEVEL, ConditionOperation.GREATER_THAN, 800),
                        tuple(otherId, ConditionType.HUMIDITY, ConditionOperation.EQUALS, null));
        assertThat(scenario.getActions()).extracting(link -> link.getSensor().getId(),
                        link -> link.getAction().getType(), link -> link.getAction().getValue())
                .containsExactlyInAnyOrder(
                        tuple(id, ActionType.ACTIVATE, null),
                        tuple(id, ActionType.DEACTIVATE, 0),
                        tuple(id, ActionType.INVERSE, null),
                        tuple(otherId, ActionType.SET_VALUE, -3),
                        tuple(otherId, ActionType.SET_VALUE, 20));
    }

    @Test
    void acceptsEmptyConfigurationWithoutRegisteredSensors() {
        service.addScenario(hub, new ScenarioAddedEventAvro(name, List.of(), List.of()));
        flushAndClear();

        Scenario scenario = load();
        assertThat(scenario.getConditions()).isEmpty();
        assertThat(scenario.getActions()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void replacesConfigurationInPlaceWithoutAccumulatingRows(boolean replay) {
        sensors.saveAll(List.of(new Sensor(id, hub), new Sensor(otherId, hub)));
        var original = event(name, id, 10);
        service.addScenario(hub, original);
        flushAndClear();
        Scenario before = load();
        var oldCondition = before.getConditions().getFirst().getId();
        var oldAction = before.getActions().getFirst().getId();

        String device = replay ? id : otherId;
        int value = replay ? 10 : -5;
        service.addScenario(hub, replay ? original : event(name, device, value));
        flushAndClear();

        assertThat(scenarios.findByHubId(hub)).extracting(Scenario::getId).containsExactly(before.getId());
        assertConfiguration(load(), device, value);
        assertThat(conditions.findById(oldCondition.getConditionId())).isEmpty();
        assertThat(actions.findById(oldAction.getActionId())).isEmpty();
        assertThat(scenarioConditions.findById(oldCondition)).isEmpty();
        assertThat(scenarioActions.findById(oldAction)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rejectsMissingOrForeignSensorEvenWhenAnotherSensorIsValid(boolean foreign) {
        sensors.save(new Sensor(id, hub));
        if (foreign) {
            sensors.save(new Sensor(otherId, otherHub));
        }
        flushAndClear();
        long conditionCount = conditions.count();
        long actionCount = actions.count();
        var invalid = new ScenarioAddedEventAvro(name, event(name, id, 1).getConditions(),
                event(name, otherId, 2).getActions());

        assertThatThrownBy(() -> service.addScenario(hub, invalid))
                .isInstanceOfSatisfying(ScenarioSensorException.class, exception ->
                        assertThat(exception.reason()).isEqualTo(foreign
                                ? ScenarioSensorException.Reason.FOREIGN_HUB : ScenarioSensorException.Reason.MISSING))
                .hasMessageContaining(hub).hasMessageContaining(otherId);
        flushAndClear();

        assertThat(scenarios.findByHubId(hub)).isEmpty();
        assertThat(conditions.count()).isEqualTo(conditionCount);
        assertThat(actions.count()).isEqualTo(actionCount);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rejectsInvalidUpdateBeforeRemovingExistingLinks(boolean missingSensor) {
        sensors.save(new Sensor(id, hub));
        service.addScenario(hub, event(name, id, 10));
        flushAndClear();
        Scenario before = load();
        var oldCondition = before.getConditions().getFirst().getId();
        var oldAction = before.getActions().getFirst().getId();
        var invalid = event(name, id, 25);
        if (missingSensor) {
            invalid.getConditions().getFirst().setSensorId(otherId);
        } else {
            invalid.getConditions().getFirst().setValue("invalid");
        }

        assertThatThrownBy(() -> service.addScenario(hub, invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(missingSensor ? otherId : "String");
        flushAndClear();

        Scenario after = load();
        assertThat(after.getId()).isEqualTo(before.getId());
        assertThat(after.getConditions()).extracting(ScenarioCondition::getId).containsExactly(oldCondition);
        assertThat(after.getActions()).extracting(ScenarioAction::getId).containsExactly(oldAction);
        assertConfiguration(after, id, 10);
    }

    @Test
    void removesOnlyRequestedScenarioTwiceAndAllowsRecreation() {
        sensors.saveAll(List.of(new Sensor(id, hub), new Sensor(otherId, otherHub)));
        service.addScenario(hub, event(name, id, 1));
        service.addScenario(hub, event("day", id, 2));
        service.addScenario(otherHub, event(name, otherId, 3));
        flushAndClear();
        Scenario before = load();
        var oldCondition = before.getConditions().getFirst().getId();
        var oldAction = before.getActions().getFirst().getId();

        service.removeScenario(hub, removed);
        flushAndClear();
        assertThat(scenarios.findById(before.getId())).isEmpty();
        assertThat(scenarioConditions.findById(oldCondition)).isEmpty();
        assertThat(scenarioActions.findById(oldAction)).isEmpty();
        assertThat(conditions.findById(oldCondition.getConditionId())).isEmpty();
        assertThat(actions.findById(oldAction.getActionId())).isEmpty();

        service.removeScenario(hub, removed);
        flushAndClear();
        assertThat(scenarios.findByHubIdAndName(hub, name)).isEmpty();
        assertThat(sensors.findByIdAndHubId(id, hub)).isPresent();
        assertThat(sensors.findByIdAndHubId(otherId, otherHub)).isPresent();
        assertConfiguration(scenarios.findByHubIdAndName(hub, "day").orElseThrow(), id, 2);
        assertConfiguration(scenarios.findByHubIdAndName(otherHub, name).orElseThrow(), otherId, 3);

        service.addScenario(hub, event(name, id, 4));
        flushAndClear();
        assertConfiguration(load(), id, 4);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void keepsSharedConditionAndActionOnUpdateOrRemoval(boolean update) {
        sensors.save(new Sensor(id, hub));
        service.addScenario(hub, event(name, id, 7));
        flushAndClear();
        Scenario original = load();
        Scenario independent = scenarios.save(new Scenario(hub, "day"));
        Sensor sensor = sensors.findById(id).orElseThrow();
        var keptCondition = scenarioConditions.save(new ScenarioCondition(
                independent, sensor, original.getConditions().getFirst().getCondition()));
        var keptAction = scenarioActions.save(new ScenarioAction(
                independent, sensor, original.getActions().getFirst().getAction()));
        flushAndClear();

        if (update) {
            service.addScenario(hub, new ScenarioAddedEventAvro(name, List.of(), List.of()));
        } else {
            service.removeScenario(hub, removed);
        }
        flushAndClear();

        assertThat(scenarioConditions.findById(keptCondition.getId())).isPresent();
        assertThat(scenarioActions.findById(keptAction.getId())).isPresent();
        assertConfiguration(scenarios.findById(independent.getId()).orElseThrow(), id, 7);
        assertThat(scenarioConditions.findConditionIds(List.of(original.getId()))).isEmpty();
        assertThat(scenarioActions.findActionIds(List.of(original.getId()))).isEmpty();
    }

    private ScenarioAddedEventAvro event(String scenarioName, String sensorId, int value) {
        return new ScenarioAddedEventAvro(scenarioName,
                List.of(new ScenarioConditionAvro(sensorId, ConditionTypeAvro.TEMPERATURE,
                        ConditionOperationAvro.LOWER_THAN, value)),
                List.of(new DeviceActionAvro(sensorId, ActionTypeAvro.SET_VALUE, value)));
    }

    private Scenario load() {
        return scenarios.findByHubIdAndName(hub, name).orElseThrow();
    }

    private void assertConfiguration(Scenario scenario, String sensorId, int value) {
        assertThat(scenario.getConditions()).singleElement().satisfies(link -> {
            assertThat(link.getSensor().getId()).isEqualTo(sensorId);
            assertThat(link.getCondition().getValue()).isEqualTo(value);
        });
        assertThat(scenario.getActions()).singleElement().satisfies(link -> {
            assertThat(link.getSensor().getId()).isEqualTo(sensorId);
            assertThat(link.getAction().getValue()).isEqualTo(value);
        });
    }

    private void flushAndClear() {
        entityManager.flush();
        entityManager.clear();
    }
}
