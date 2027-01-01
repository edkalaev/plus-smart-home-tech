package ru.yandex.practicum.analyzer.repository;

import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.jdbc.core.JdbcTemplate;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.model.enums.ActionType;
import ru.yandex.practicum.analyzer.model.enums.ConditionOperation;
import ru.yandex.practicum.analyzer.model.enums.ConditionType;
import ru.yandex.practicum.analyzer.model.id.ScenarioActionId;
import ru.yandex.practicum.analyzer.model.id.ScenarioConditionId;

import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@EnabledIfEnvironmentVariable(named = "RUN_POSTGRES_TESTS", matches = "true")
class AnalyzerRepositoryTest {
    @Autowired
    private EntityManager entityManager;
    @Autowired
    private JdbcTemplate jdbc;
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

    @Test
    void findsSensorsByIdAndHubAndChecksForAnyMatchingId() {
        String id = saveSensor(hub).getId();
        String otherId = saveSensor(otherHub).getId();
        flushAndClear();

        Sensor sensor = sensors.findByIdAndHubId(id, hub).orElseThrow();
        assertThat(sensor.getId()).isEqualTo(id);
        assertThat(sensor.getHubId()).isEqualTo(hub);
        assertThat(sensors.findByIdAndHubId(id, otherHub)).isEmpty();
        assertThat(sensors.existsByIdInAndHubId(List.of(id, otherId), hub)).isTrue();
        assertThat(sensors.existsByIdInAndHubId(List.of(otherId), hub)).isFalse();
    }

    @Test
    void scopesScenarioNamesAndListsToEachHub() {
        Scenario morning = scenarios.save(new Scenario(hub, "morning"));
        Scenario night = scenarios.save(new Scenario(hub, "night"));
        Scenario other = scenarios.save(new Scenario(otherHub, "morning"));
        assertThat(morning.getId()).isNotNull();
        flushAndClear();

        Scenario loaded = scenarios.findByHubIdAndName(hub, "morning").orElseThrow();
        assertThat(loaded.getId()).isEqualTo(morning.getId());
        assertThat(loaded.getHubId()).isEqualTo(hub);
        assertThat(loaded.getName()).isEqualTo("morning");
        assertThat(scenarios.findByHubId(hub)).extracting(Scenario::getId)
                .containsExactlyInAnyOrder(morning.getId(), night.getId());
        assertThat(scenarios.findByHubId(otherHub)).extracting(Scenario::getId).containsExactly(other.getId());
        assertThat(scenarios.findByHubIdAndName(otherHub, "night")).isEmpty();
    }

    @Test
    void storesConditionEnumsAsStringsAndDistinguishesZeroFromNull() {
        Condition zero = conditions.save(new Condition(ConditionType.CO2LEVEL, ConditionOperation.GREATER_THAN, 0));
        Condition absent = conditions.save(new Condition(ConditionType.MOTION, ConditionOperation.EQUALS, null));
        assertThat(zero.getId()).isNotNull();
        flushAndClear();

        assertThat(jdbc.queryForMap("SELECT type, operation FROM conditions WHERE id = ?", zero.getId()))
                .containsEntry("type", "CO2LEVEL").containsEntry("operation", "GREATER_THAN");
        Condition loaded = conditions.findById(zero.getId()).orElseThrow();
        assertThat(loaded.getType()).isEqualTo(ConditionType.CO2LEVEL);
        assertThat(loaded.getOperation()).isEqualTo(ConditionOperation.GREATER_THAN);
        assertThat(loaded.getValue()).isZero();
        assertThat(conditions.findById(absent.getId()).orElseThrow().getValue()).isNull();
    }

    @Test
    void storesActionTypeAsStringAndDistinguishesZeroFromNull() {
        Action zero = actions.save(new Action(ActionType.SET_VALUE, 0));
        Action absent = actions.save(new Action(ActionType.INVERSE, null));
        assertThat(zero.getId()).isNotNull();
        flushAndClear();

        assertThat(jdbc.queryForObject("SELECT type FROM actions WHERE id = ?", String.class, zero.getId()))
                .isEqualTo("SET_VALUE");
        Action loaded = actions.findById(zero.getId()).orElseThrow();
        assertThat(loaded.getType()).isEqualTo(ActionType.SET_VALUE);
        assertThat(loaded.getValue()).isZero();
        assertThat(actions.findById(absent.getId()).orElseThrow().getValue()).isNull();
    }

    @Test
    void readsBothLinksByAllThreeKeyParts() {
        Scenario scenario = scenarios.save(new Scenario(hub, "night"));
        Sensor sensor = saveSensor(hub);
        Condition condition = conditions.save(new Condition(ConditionType.SWITCH, ConditionOperation.EQUALS, 1));
        Action action = actions.save(new Action(ActionType.DEACTIVATE, null));
        scenarioConditions.save(new ScenarioCondition(scenario, sensor, condition));
        scenarioActions.save(new ScenarioAction(scenario, sensor, action));
        flushAndClear();

        var conditionId = new ScenarioConditionId(scenario.getId(), sensor.getId(), condition.getId());
        ScenarioCondition first = scenarioConditions.findById(conditionId).orElseThrow();
        assertThat(first.getScenario().getName()).isEqualTo("night");
        assertThat(first.getSensor().getId()).isEqualTo(sensor.getId());
        assertThat(first.getCondition().getValue()).isEqualTo(1);

        var actionId = new ScenarioActionId(scenario.getId(), sensor.getId(), action.getId());
        ScenarioAction second = scenarioActions.findById(actionId).orElseThrow();
        assertThat(second.getScenario().getId()).isEqualTo(scenario.getId());
        assertThat(second.getSensor().getId()).isEqualTo(sensor.getId());
        assertThat(second.getAction().getType()).isEqualTo(ActionType.DEACTIVATE);
    }

    @Test
    void loadsMultipleConditionsAndActionsForOneSensor() {
        Scenario scenario = scenarios.save(new Scenario(hub, "climate"));
        Sensor sensor = saveSensor(hub);
        Condition min = conditions.save(new Condition(ConditionType.TEMPERATURE, ConditionOperation.GREATER_THAN, 18));
        Condition max = conditions.save(new Condition(ConditionType.TEMPERATURE, ConditionOperation.LOWER_THAN, 25));
        scenarioConditions.save(new ScenarioCondition(scenario, sensor, min));
        scenarioConditions.save(new ScenarioCondition(scenario, sensor, max));
        Action activate = actions.save(new Action(ActionType.ACTIVATE, null));
        Action set = actions.save(new Action(ActionType.SET_VALUE, 20));
        scenarioActions.save(new ScenarioAction(scenario, sensor, activate));
        scenarioActions.save(new ScenarioAction(scenario, sensor, set));
        flushAndClear();

        Scenario loaded = scenarios.findById(scenario.getId()).orElseThrow();
        assertThat(loaded.getConditions()).extracting(link -> link.getCondition().getValue())
                .containsExactlyInAnyOrder(18, 25);
        assertThat(loaded.getActions()).extracting(link -> link.getAction().getType())
                .containsExactlyInAnyOrder(ActionType.ACTIVATE, ActionType.SET_VALUE);
    }

    @Test
    void rejectsDuplicateScenarioNameWithinHub() {
        scenarios.saveAndFlush(new Scenario(hub, "night"));

        assertThatThrownBy(() -> scenarios.saveAndFlush(new Scenario(hub, "night")))
                .rootCause().isInstanceOfSatisfying(SQLException.class,
                        error -> assertThat(error.getSQLState()).isEqualTo("23505"));
    }

    @Test
    void rejectsConditionForSensorFromAnotherHub() {
        Scenario scenario = scenarios.save(new Scenario(hub, "night"));
        Sensor sensor = saveSensor(otherHub);
        Condition condition = conditions.save(new Condition(ConditionType.MOTION, ConditionOperation.EQUALS, 1));
        entityManager.flush();

        assertThatThrownBy(() -> scenarioConditions.saveAndFlush(new ScenarioCondition(scenario, sensor, condition)))
                .rootCause().isInstanceOfSatisfying(SQLException.class, this::assertHubMismatch);
    }

    @Test
    void rejectsActionForSensorFromAnotherHub() {
        Scenario scenario = scenarios.save(new Scenario(hub, "night"));
        Sensor sensor = saveSensor(otherHub);
        Action action = actions.save(new Action(ActionType.ACTIVATE, null));
        entityManager.flush();

        assertThatThrownBy(() -> scenarioActions.saveAndFlush(new ScenarioAction(scenario, sensor, action)))
                .rootCause().isInstanceOfSatisfying(SQLException.class, this::assertHubMismatch);
    }

    private void assertHubMismatch(SQLException error) {
        assertThat(error.getSQLState()).isEqualTo("P0001");
        assertThat(error.getMessage()).contains("Hub IDs do not match");
    }

    private Sensor saveSensor(String hubId) {
        return sensors.save(new Sensor(UUID.randomUUID().toString(), hubId));
    }

    private void flushAndClear() {
        entityManager.flush();
        entityManager.clear();
    }
}
