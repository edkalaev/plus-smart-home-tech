package ru.yandex.practicum.analyzer.service;

import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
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
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({SensorService.class, ScenarioDeletionService.class})
@EnabledIfEnvironmentVariable(named = "RUN_POSTGRES_TESTS", matches = "true")
class SensorServiceTest {
    @Autowired
    private EntityManager entityManager;
    @Autowired
    private SensorService service;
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
    private final DeviceAddedEventAvro added = new DeviceAddedEventAvro(id, DeviceTypeAvro.SWITCH_SENSOR);
    private final DeviceRemovedEventAvro removed = new DeviceRemovedEventAvro(id);

    @Test
    void registersSensorAndIgnoresRepeatedAddition() {
        service.addSensor(hub, added);
        flushAndClear();
        assertSensor(id, hub);

        service.addSensor(hub, added);
        flushAndClear();
        assertSensor(id, hub);
    }

    @Test
    void rejectsConflictingRegistrationButAcceptsAnotherIdInOtherHub() {
        String otherId = UUID.randomUUID().toString();
        service.addSensor(hub, added);
        flushAndClear();

        service.addSensor(otherHub, added);
        service.addSensor(otherHub, new DeviceAddedEventAvro(otherId, DeviceTypeAvro.MOTION_SENSOR));
        flushAndClear();

        assertSensor(id, hub);
        assertSensor(otherId, otherHub);
    }

    @Test
    void removesUnlinkedSensorTwiceAndAllowsRegistrationAgain() {
        service.addSensor(hub, added);
        flushAndClear();

        service.removeSensor(hub, removed);
        flushAndClear();
        assertThat(sensors.findById(id)).isEmpty();

        service.removeSensor(hub, removed);
        flushAndClear();
        assertThat(sensors.findById(id)).isEmpty();

        service.addSensor(hub, added);
        flushAndClear();
        assertSensor(id, hub);
    }

    @Test
    void ignoresRemovalFromWrongHubIncludingLinkedScenario() {
        Sensor sensor = sensors.save(new Sensor(id, hub));
        Scenario scenario = scenarios.save(new Scenario(hub, "night"));
        ScenarioAction link = scenarioActions.save(new ScenarioAction(scenario, sensor, saveAction()));
        flushAndClear();

        service.removeSensor(otherHub, removed);
        flushAndClear();

        assertSensor(id, hub);
        assertThat(scenarios.findById(scenario.getId())).isPresent();
        assertThat(scenarioActions.findById(link.getId())).isPresent();
    }

    @ParameterizedTest(name = "sensor in condition = {0}, in action = {1}")
    @CsvSource({"true,false", "false,true", "true,true"})
    void removesWholeScenarioRegardlessOfSensorRole(boolean inCondition, boolean inAction) {
        Sensor sensor = sensors.save(new Sensor(id, hub));
        Sensor other = saveSensor(hub);
        Scenario scenario = scenarios.save(new Scenario(hub, "night"));
        Condition condition = saveCondition();
        Action action = saveAction();
        ScenarioCondition first = scenarioConditions.save(
                new ScenarioCondition(scenario, inCondition ? sensor : other, condition));
        ScenarioAction second = scenarioActions.save(new ScenarioAction(scenario, inAction ? sensor : other, action));
        flushAndClear();

        service.removeSensor(hub, removed);
        flushAndClear();

        assertThat(sensors.findById(id)).isEmpty();
        assertSensor(other.getId(), hub);
        assertThat(scenarios.findById(scenario.getId())).isEmpty();
        assertThat(scenarioConditions.findById(first.getId())).isEmpty();
        assertThat(scenarioActions.findById(second.getId())).isEmpty();
        assertThat(conditions.findById(condition.getId())).isEmpty();
        assertThat(actions.findById(action.getId())).isEmpty();
    }

    @Test
    void removesAllDependentScenariosOnceAndPreservesSharedRowsAndUnrelatedData() {
        Sensor sensor = sensors.save(new Sensor(id, hub));
        Sensor other = saveSensor(hub);
        Sensor remote = saveSensor(otherHub);
        Scenario morning = scenarios.save(new Scenario(hub, "morning"));
        Scenario night = scenarios.save(new Scenario(hub, "night"));
        Scenario independent = scenarios.save(new Scenario(hub, "day"));
        Scenario foreign = scenarios.save(new Scenario(otherHub, "morning"));
        Condition sharedCondition = saveCondition();
        Action sharedAction = saveAction();
        Condition privateCondition = saveCondition();
        Action privateAction = saveAction();
        Condition unrelatedCondition = saveCondition();
        Action unrelatedAction = saveAction();

        scenarioConditions.save(new ScenarioCondition(morning, sensor, privateCondition));
        scenarioConditions.save(new ScenarioCondition(morning, sensor, sharedCondition));
        scenarioActions.save(new ScenarioAction(morning, other, privateAction));
        scenarioConditions.save(new ScenarioCondition(night, other, privateCondition));
        scenarioActions.save(new ScenarioAction(night, sensor, sharedAction));
        ScenarioCondition keptCondition = scenarioConditions.save(
                new ScenarioCondition(independent, other, sharedCondition));
        ScenarioAction keptAction = scenarioActions.save(new ScenarioAction(independent, other, sharedAction));
        ScenarioAction remoteAction = scenarioActions.save(new ScenarioAction(foreign, remote, saveAction()));
        flushAndClear();

        service.removeSensor(hub, removed);
        flushAndClear();
        assertThat(sensors.findById(id)).isEmpty();
        assertThat(scenarios.findById(morning.getId())).isEmpty();
        assertThat(scenarios.findById(night.getId())).isEmpty();
        assertThat(conditions.findById(privateCondition.getId())).isEmpty();
        assertThat(actions.findById(privateAction.getId())).isEmpty();

        service.removeSensor(hub, removed);
        flushAndClear();
        assertThat(sensors.findById(id)).isEmpty();
        assertSensor(other.getId(), hub);
        assertSensor(remote.getId(), otherHub);
        assertThat(scenarios.findByHubId(hub)).extracting(Scenario::getId).containsExactly(independent.getId());
        assertThat(scenarios.findByHubId(otherHub)).extracting(Scenario::getId).containsExactly(foreign.getId());
        assertThat(scenarioConditions.findById(keptCondition.getId())).isPresent();
        assertThat(scenarioActions.findById(keptAction.getId())).isPresent();
        assertThat(scenarioActions.findById(remoteAction.getId())).isPresent();
        assertThat(conditions.findById(sharedCondition.getId())).isPresent();
        assertThat(actions.findById(sharedAction.getId())).isPresent();
        assertThat(conditions.findById(unrelatedCondition.getId())).isPresent();
        assertThat(actions.findById(unrelatedAction.getId())).isPresent();
    }

    private void assertSensor(String sensorId, String hubId) {
        Sensor sensor = sensors.findById(sensorId).orElseThrow();
        assertThat(sensor.getId()).isEqualTo(sensorId);
        assertThat(sensor.getHubId()).isEqualTo(hubId);
    }

    private Sensor saveSensor(String hubId) {
        return sensors.save(new Sensor(UUID.randomUUID().toString(), hubId));
    }

    private Condition saveCondition() {
        return conditions.save(new Condition(ConditionType.SWITCH, ConditionOperation.EQUALS, 1));
    }

    private Action saveAction() {
        return actions.save(new Action(ActionType.ACTIVATE, null));
    }

    private void flushAndClear() {
        entityManager.flush();
        entityManager.clear();
    }
}
