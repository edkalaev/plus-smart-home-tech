package ru.yandex.practicum.analyzer.service;

import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import ru.yandex.practicum.analyzer.dto.DeviceCommand;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.model.enums.ActionType;
import ru.yandex.practicum.analyzer.model.enums.ConditionOperation;
import ru.yandex.practicum.analyzer.model.enums.ConditionType;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ScenarioCommandServiceTest {
    private final ScenarioRepository scenarios = mock(ScenarioRepository.class);
    private final ScenarioCommandService service = new ScenarioCommandService(scenarios, new ScenarioEvaluator());
    private final SensorsSnapshotAvro snapshot = new SensorsSnapshotAvro("hub", Instant.EPOCH, Map.of(
            "thermometer", new SensorStateAvro(Instant.EPOCH, new TemperatureSensorAvro(20, 68))));

    @Test
    void skipsActionsWhenHubHasNoScenarios() {
        when(scenarios.findWithConditionsByHubId("hub")).thenReturn(List.of());

        assertThat(service.findCommands(snapshot)).isEmpty();
        verify(scenarios).findWithConditionsByHubId("hub");
        verify(scenarios, never()).findWithActionsByIdIn(anyList());
    }

    @Test
    void skipsActionsWhenNoScenarioMatchesEvenWithPartialMatch() {
        Scenario cold = scenario(1L, "cold", 10);
        Scenario partial = scenario(2L, "partial", 25);
        addUpperLimit(partial, 15);
        when(scenarios.findWithConditionsByHubId("hub")).thenReturn(List.of(cold, partial));

        assertThat(service.findCommands(snapshot)).isEmpty();
        verify(scenarios, never()).findWithActionsByIdIn(anyList());
    }

    @Test
    void buildsEveryActionForDevicesWithoutReadingsWhenAllConditionsMatch() {
        Scenario cold = scenario(1L, "cold", 25);
        addUpperLimit(cold, 22);
        addAction(cold, "heater", ActionType.ACTIVATE, null);
        addAction(cold, "fan", ActionType.SET_VALUE, 0);
        when(scenarios.findWithConditionsByHubId("hub")).thenReturn(List.of(cold));
        when(scenarios.findWithActionsByIdIn(List.of(1L))).thenReturn(List.of(cold));

        Instant before = Instant.now();
        List<DeviceCommand> commands = service.findCommands(snapshot);
        Instant after = Instant.now();

        assertThat(commands).hasSize(2);
        Instant timestamp = commands.getFirst().timestamp();
        assertThat(timestamp).isBetween(before, after);
        assertThat(commands).containsExactlyInAnyOrder(
                new DeviceCommand("hub", "cold", "heater", ActionType.ACTIVATE, null, timestamp),
                new DeviceCommand("hub", "cold", "fan", ActionType.SET_VALUE, 0, timestamp));
    }

    @Test
    void loadsActionsOnlyForMatchingScenariosOfThisHub() {
        Scenario first = scenario(1L, "first", 23);
        Scenario second = scenario(2L, "second", 24);
        Scenario other = new Scenario("other", "foreign");
        addUpperLimit(other, 23);
        addAction(first, "heater", ActionType.ACTIVATE, null);
        addAction(second, "fan", ActionType.DEACTIVATE, null);
        when(scenarios.findWithConditionsByHubId("hub"))
                .thenReturn(List.of(first, scenario(3L, "cold", 10), other, second));
        when(scenarios.findWithActionsByIdIn(List.of(1L, 2L))).thenReturn(List.of(first, second));

        assertThat(service.findCommands(snapshot)).extracting(DeviceCommand::scenarioName)
                .containsExactlyInAnyOrder("first", "second");
    }

    @Test
    void returnsNoCommandsForMatchingScenarioWithoutActions() {
        Scenario empty = scenario(1L, "empty", 25);
        when(scenarios.findWithConditionsByHubId("hub")).thenReturn(List.of(empty));
        when(scenarios.findWithActionsByIdIn(List.of(1L))).thenReturn(List.of(empty));

        assertThat(service.findCommands(snapshot)).isEmpty();
        verify(scenarios).findWithActionsByIdIn(List.of(1L));
    }

    private Scenario scenario(long id, String name, int limit) {
        Scenario scenario = new Scenario("hub", name);
        ReflectionTestUtils.setField(scenario, "id", id);
        addUpperLimit(scenario, limit);
        return scenario;
    }

    private void addUpperLimit(Scenario scenario, int limit) {
        Sensor sensor = new Sensor("thermometer", scenario.getHubId());
        Condition condition = new Condition(ConditionType.TEMPERATURE, ConditionOperation.LOWER_THAN, limit);
        scenario.getConditions().add(new ScenarioCondition(scenario, sensor, condition));
    }

    private void addAction(Scenario scenario, String id, ActionType type, Integer value) {
        Sensor sensor = new Sensor(id, scenario.getHubId());
        scenario.getActions().add(new ScenarioAction(scenario, sensor, new Action(type, value)));
    }
}
