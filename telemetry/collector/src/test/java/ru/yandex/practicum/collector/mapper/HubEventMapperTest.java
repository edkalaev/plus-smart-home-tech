package ru.yandex.practicum.collector.mapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import ru.yandex.practicum.collector.model.hub.DeviceAddedEvent;
import ru.yandex.practicum.collector.model.hub.DeviceRemovedEvent;
import ru.yandex.practicum.collector.model.hub.DeviceType;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.hub.HubEventType;
import ru.yandex.practicum.collector.model.hub.ScenarioAddedEvent;
import ru.yandex.practicum.collector.model.hub.ScenarioRemovedEvent;
import ru.yandex.practicum.collector.model.scenario.ActionType;
import ru.yandex.practicum.collector.model.scenario.ConditionOperation;
import ru.yandex.practicum.collector.model.scenario.ConditionType;
import ru.yandex.practicum.collector.model.scenario.DeviceAction;
import ru.yandex.practicum.collector.model.scenario.ScenarioCondition;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HubEventMapperTest {
    private static final Instant TIMESTAMP = Instant.parse("2024-08-06T15:11:24.157Z");
    private final HubEventMapper mapper = new HubEventMapper();

    @ParameterizedTest
    @EnumSource(DeviceType.class)
    void mapsDeviceAddedEvent(DeviceType deviceType) {
        DeviceAddedEvent event = new DeviceAddedEvent();
        event.setId("device-1");
        event.setDeviceType(deviceType);

        DeviceAddedEventAvro payload = assertInstanceOf(DeviceAddedEventAvro.class, mapAndCheckCommonFields(event));

        assertThat(payload.getId()).isEqualTo("device-1");
        assertThat(payload.getType().name()).isEqualTo(deviceType.name());
    }

    @Test
    void mapsDeviceRemovedEvent() {
        DeviceRemovedEvent event = new DeviceRemovedEvent();
        event.setId("device-2");

        DeviceRemovedEventAvro payload = assertInstanceOf(DeviceRemovedEventAvro.class, mapAndCheckCommonFields(event));

        assertThat(payload.getId()).isEqualTo("device-2");
    }

    @Test
    void mapsScenarioRemovedEvent() {
        ScenarioRemovedEvent event = new ScenarioRemovedEvent();
        event.setName("Ночной свет");

        ScenarioRemovedEventAvro payload = assertInstanceOf(ScenarioRemovedEventAvro.class,
                mapAndCheckCommonFields(event));

        assertThat(payload.getName()).isEqualTo("Ночной свет");
    }

    @Test
    void preservesOrderAndDuplicatesInScenario() {
        ScenarioCondition motion = condition("motion-2", ConditionType.MOTION, ConditionOperation.EQUALS, 1);
        ScenarioCondition light = condition("light-1", ConditionType.LUMINOSITY, ConditionOperation.LOWER_THAN, 25);
        DeviceAction activate = action("lamp-2", ActionType.ACTIVATE, null);
        DeviceAction dim = action("lamp-1", ActionType.SET_VALUE, 25);

        ScenarioAddedEventAvro payload = mapScenario(List.of(motion, light, motion), List.of(activate, dim, activate));

        assertThat(payload.getConditions())
                .extracting(ScenarioConditionAvro::getSensorId, ScenarioConditionAvro::getType,
                        ScenarioConditionAvro::getOperation, ScenarioConditionAvro::getValue)
                .containsExactly(
                        tuple("motion-2", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, 1),
                        tuple("light-1", ConditionTypeAvro.LUMINOSITY, ConditionOperationAvro.LOWER_THAN, 25),
                        tuple("motion-2", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, 1));
        assertThat(payload.getActions())
                .extracting(DeviceActionAvro::getSensorId, DeviceActionAvro::getType, DeviceActionAvro::getValue)
                .containsExactly(
                        tuple("lamp-2", ActionTypeAvro.ACTIVATE, null),
                        tuple("lamp-1", ActionTypeAvro.SET_VALUE, 25),
                        tuple("lamp-2", ActionTypeAvro.ACTIVATE, null));
    }

    @ParameterizedTest
    @CsvSource(textBlock = """
            MOTION, EQUALS, 0
            MOTION, EQUALS, 1
            SWITCH, EQUALS, 0
            SWITCH, EQUALS, 1
            TEMPERATURE, LOWER_THAN, -5
            CO2LEVEL, GREATER_THAN, 500
            HUMIDITY, EQUALS,
            LUMINOSITY, GREATER_THAN, 25
            """)
    void mapsCondition(ConditionType type, ConditionOperation operation, Integer value) {
        ScenarioCondition condition = condition("sensor-1", type, operation, value);

        ScenarioAddedEventAvro payload = mapScenario(List.of(condition), List.of());

        assertThat(payload.getConditions()).singleElement().satisfies(result -> {
            assertThat(result.getSensorId()).isEqualTo("sensor-1");
            assertThat(result.getType().name()).isEqualTo(type.name());
            assertThat(result.getOperation().name()).isEqualTo(operation.name());
            assertThat(result.getValue()).isEqualTo(value);
            if (value != null) {
                assertThat(result.getValue()).isInstanceOf(Integer.class);
            }
        });
    }

    @ParameterizedTest
    @CsvSource(textBlock = """
            ACTIVATE,
            DEACTIVATE,
            INVERSE,
            SET_VALUE, 0
            SET_VALUE, 1
            SET_VALUE, -5
            SET_VALUE, 25
            """)
    void mapsAction(ActionType type, Integer value) {
        DeviceAction action = action("lamp-1", type, value);

        ScenarioAddedEventAvro payload = mapScenario(List.of(), List.of(action));

        assertThat(payload.getActions()).singleElement().satisfies(result -> {
            assertThat(result.getSensorId()).isEqualTo("lamp-1");
            assertThat(result.getType().name()).isEqualTo(type.name());
            assertThat(result.getValue()).isEqualTo(value);
        });
    }

    @Test
    void mapsEmptyScenarioLists() {
        ScenarioAddedEventAvro payload = mapScenario(List.of(), List.of());

        assertThat(payload.getConditions()).isEmpty();
        assertThat(payload.getActions()).isEmpty();
    }

    @Test
    void rejectsUnknownHubEventEvenWithKnownType() {
        HubEvent event = new HubEvent() {
            @Override
            public HubEventType getType() {
                return HubEventType.DEVICE_ADDED;
            }
        };

        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> mapper.toAvro(event));

        assertThat(error).hasMessageContaining(event.getClass().getName());
    }

    private ScenarioCondition condition(String sensorId, ConditionType type, ConditionOperation operation, Integer value) {
        ScenarioCondition condition = new ScenarioCondition();
        condition.setSensorId(sensorId);
        condition.setType(type);
        condition.setOperation(operation);
        condition.setValue(value);
        return condition;
    }

    private DeviceAction action(String sensorId, ActionType type, Integer value) {
        DeviceAction action = new DeviceAction();
        action.setSensorId(sensorId);
        action.setType(type);
        action.setValue(value);
        return action;
    }

    private ScenarioAddedEventAvro mapScenario(List<ScenarioCondition> conditions, List<DeviceAction> actions) {
        ScenarioAddedEvent event = new ScenarioAddedEvent();
        event.setName("Вечерний свет");
        event.setConditions(conditions);
        event.setActions(actions);

        ScenarioAddedEventAvro payload = assertInstanceOf(ScenarioAddedEventAvro.class, mapAndCheckCommonFields(event));

        assertThat(payload.getName()).isEqualTo("Вечерний свет");
        return payload;
    }

    private Object mapAndCheckCommonFields(HubEvent event) {
        event.setHubId("hub-1");
        event.setTimestamp(TIMESTAMP);

        HubEventAvro result = mapper.toAvro(event);

        assertThat(result.getHubId()).isEqualTo("hub-1");
        assertThat(result.getTimestamp()).isEqualTo(TIMESTAMP);
        return result.getPayload();
    }
}
