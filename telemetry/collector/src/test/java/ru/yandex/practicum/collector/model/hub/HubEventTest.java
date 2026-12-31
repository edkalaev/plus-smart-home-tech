package ru.yandex.practicum.collector.model.hub;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import com.fasterxml.jackson.databind.exc.InvalidTypeIdException;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import ru.yandex.practicum.collector.model.scenario.ActionType;
import ru.yandex.practicum.collector.model.scenario.ConditionOperation;
import ru.yandex.practicum.collector.model.scenario.ConditionType;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HubEventTest {
    private static final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private static final ValidatorFactory factory = Validation.buildDefaultValidatorFactory();
    private static final Validator validator = factory.getValidator();

    @AfterAll
    static void closeFactory() {
        factory.close();
    }

    @Test
    void readsDeviceAddedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "id": "sensor.motion.1",
                  "deviceType": "MOTION_SENSOR",
                  "type": "DEVICE_ADDED"
                }
                """;

        DeviceAddedEvent event = assertInstanceOf(DeviceAddedEvent.class,
                objectMapper.readValue(json, HubEvent.class));

        assertCommonFields(event, HubEventType.DEVICE_ADDED);
        assertThat(event.getId()).isEqualTo("sensor.motion.1");
        assertThat(event.getDeviceType()).isEqualTo(DeviceType.MOTION_SENSOR);
    }

    @Test
    void readsDeviceRemovedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "id": "sensor.motion.1",
                  "type": "DEVICE_REMOVED"
                }
                """;

        DeviceRemovedEvent event = assertInstanceOf(DeviceRemovedEvent.class,
                objectMapper.readValue(json, HubEvent.class));

        assertCommonFields(event, HubEventType.DEVICE_REMOVED);
        assertThat(event.getId()).isEqualTo("sensor.motion.1");
    }

    @Test
    void readsScenarioAddedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "name": "Обогрев",
                  "type": "SCENARIO_ADDED",
                  "conditions": [
                    {"sensorId":"temp","type":"TEMPERATURE","operation":"LOWER_THAN","value":-5},
                    {"sensorId":"switch","type":"SWITCH","operation":"EQUALS","value":0}
                  ],
                  "actions": [
                    {"sensorId":"heater","type":"ACTIVATE"},
                    {"sensorId":"thermostat","type":"SET_VALUE","value":22}
                  ]
                }
                """;

        ScenarioAddedEvent event = assertInstanceOf(ScenarioAddedEvent.class,
                objectMapper.readValue(json, HubEvent.class));

        assertCommonFields(event, HubEventType.SCENARIO_ADDED);
        assertThat(event.getName()).isEqualTo("Обогрев");
        assertThat(event.getConditions()).satisfiesExactly(
                condition -> {
                    assertThat(condition.getSensorId()).isEqualTo("temp");
                    assertThat(condition.getType()).isEqualTo(ConditionType.TEMPERATURE);
                    assertThat(condition.getOperation()).isEqualTo(ConditionOperation.LOWER_THAN);
                    assertThat(condition.getValue()).isEqualTo(-5);
                },
                condition -> {
                    assertThat(condition.getSensorId()).isEqualTo("switch");
                    assertThat(condition.getType()).isEqualTo(ConditionType.SWITCH);
                    assertThat(condition.getOperation()).isEqualTo(ConditionOperation.EQUALS);
                    assertThat(condition.getValue()).isZero();
                });
        assertThat(event.getActions()).satisfiesExactly(
                action -> {
                    assertThat(action.getSensorId()).isEqualTo("heater");
                    assertThat(action.getType()).isEqualTo(ActionType.ACTIVATE);
                    assertThat(action.getValue()).isNull();
                },
                action -> {
                    assertThat(action.getSensorId()).isEqualTo("thermostat");
                    assertThat(action.getType()).isEqualTo(ActionType.SET_VALUE);
                    assertThat(action.getValue()).isEqualTo(22);
                });
    }

    @Test
    void readsScenarioRemovedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "name": "Обогрев",
                  "type": "SCENARIO_REMOVED"
                }
                """;

        ScenarioRemovedEvent event = assertInstanceOf(ScenarioRemovedEvent.class,
                objectMapper.readValue(json, HubEvent.class));

        assertCommonFields(event, HubEventType.SCENARIO_REMOVED);
        assertThat(event.getName()).isEqualTo("Обогрев");
    }

    @Test
    void defaultsTimestampAndAcceptsEmptyLists() throws Exception {
        String json = """
                {"hubId":"h","type":"SCENARIO_ADDED","name":"Свет","conditions":[],"actions":[]}
                """;

        Instant before = Instant.now();
        ScenarioAddedEvent event = assertInstanceOf(ScenarioAddedEvent.class,
                objectMapper.readValue(json, HubEvent.class));

        assertThat(event.getTimestamp()).isBetween(before, Instant.now());
        assertThat(event.getConditions()).isEmpty();
        assertThat(event.getActions()).isEmpty();
        assertThat(validator.validate(event)).isEmpty();
    }

    @Test
    void acceptsMissingConditionAndActionValues() throws Exception {
        String json = """
                {
                  "hubId": "h",
                  "type": "SCENARIO_ADDED",
                  "name": "Свет",
                  "conditions": [{"sensorId":"s","type":"MOTION","operation":"EQUALS"}],
                  "actions": [{"sensorId":"a","type":"ACTIVATE"}]
                }
                """;

        ScenarioAddedEvent event = assertInstanceOf(ScenarioAddedEvent.class,
                objectMapper.readValue(json, HubEvent.class));

        assertThat(event.getConditions().getFirst().getValue()).isNull();
        assertThat(event.getActions().getFirst().getValue()).isNull();
        assertThat(validator.validate(event)).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(textBlock = """
            conditions[0].sensorId,  '[{"type":"MOTION","operation":"EQUALS"}]',               '[]'
            conditions[0].sensorId,  '[{"sensorId":"","type":"MOTION","operation":"EQUALS"}]', '[]'
            conditions[0].type,      '[{"sensorId":"s","operation":"EQUALS"}]',                '[]'
            conditions[0].operation, '[{"sensorId":"s","type":"MOTION"}]',                     '[]'
            actions[0].sensorId,     '[]', '[{"type":"ACTIVATE"}]'
            actions[0].sensorId,     '[]', '[{"sensorId":"","type":"ACTIVATE"}]'
            actions[0].type,         '[]', '[{"sensorId":"a"}]'
            conditions[0].<list element>, '[null]', '[]'
            actions[0].<list element>,    '[]',     '[null]'
            """)
    void reportsInvalidNestedField(String path, String conditions, String actions) throws Exception {
        String json = """
                {"hubId":"h","type":"SCENARIO_ADDED","name":"Свет","conditions":%s,"actions":%s}
                """.formatted(conditions, actions);

        HubEvent event = objectMapper.readValue(json, HubEvent.class);

        assertThat(validator.validate(event))
                .extracting(violation -> violation.getPropertyPath().toString())
                .containsExactly(path);
    }

    @Test
    void reportsAllMissingFieldsInEmptyConditionAndAction() throws Exception {
        String json = """
                {"hubId":"h","type":"SCENARIO_ADDED","name":"Свет","conditions":[{}],"actions":[{}]}
                """;

        HubEvent event = objectMapper.readValue(json, HubEvent.class);

        assertThat(validator.validate(event))
                .extracting(violation -> violation.getPropertyPath().toString())
                .containsExactlyInAnyOrder("conditions[0].sensorId", "conditions[0].type",
                        "conditions[0].operation", "actions[0].sensorId", "actions[0].type");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"id\":\"s\",\"hubId\":\"h\"}",
            "{\"id\":\"s\",\"hubId\":\"h\",\"type\":\"UNKNOWN\"}"
    })
    void rejectsMissingOrUnknownType(String json) {
        assertThrows(InvalidTypeIdException.class, () -> objectMapper.readValue(json, HubEvent.class));
    }

    @ParameterizedTest
    @CsvSource(textBlock = """
            '{"hubId":"h","type":"DEVICE_REMOVED","id":"s","timestamp":"invalid"}'
            '{"hubId":"h","type":"DEVICE_ADDED","id":"s","deviceType":"UNKNOWN"}'
            '{"hubId":"h","type":"SCENARIO_ADDED","name":"Свет","conditions":[{"type":"UNKNOWN"}],"actions":[]}'
            '{"hubId":"h","type":"SCENARIO_ADDED","name":"Свет","conditions":[{"operation":"UNKNOWN"}],"actions":[]}'
            '{"hubId":"h","type":"SCENARIO_ADDED","name":"Свет","conditions":[],"actions":[{"type":"UNKNOWN"}]}'
            """)
    void rejectsInvalidTimestampOrEnum(String json) {
        assertThrows(InvalidFormatException.class, () -> objectMapper.readValue(json, HubEvent.class));
    }

    @ParameterizedTest
    @CsvSource(textBlock = """
            hubId, '{"type":"DEVICE_REMOVED","id":"s"}'
            hubId, '{"hubId":"","type":"DEVICE_REMOVED","id":"s"}'
            hubId, '{"hubId":"  ","type":"DEVICE_REMOVED","id":"s"}'
            timestamp, '{"hubId":"h","type":"DEVICE_REMOVED","id":"s","timestamp":null}'
            id, '{"hubId":"h","type":"DEVICE_ADDED","deviceType":"LIGHT_SENSOR"}'
            deviceType, '{"hubId":"h","type":"DEVICE_ADDED","id":"s"}'
            id, '{"hubId":"h","type":"DEVICE_REMOVED"}'
            name, '{"hubId":"h","type":"SCENARIO_ADDED","conditions":[],"actions":[]}'
            name, '{"hubId":"h","type":"SCENARIO_ADDED","name":"ab","conditions":[],"actions":[]}'
            name, '{"hubId":"h","type":"SCENARIO_REMOVED","name":""}'
            name, '{"hubId":"h","type":"SCENARIO_REMOVED","name":"   "}'
            name, '{"hubId":"h","type":"SCENARIO_REMOVED","name":"ab"}'
            conditions, '{"hubId":"h","type":"SCENARIO_ADDED","name":"Свет","actions":[]}'
            actions, '{"hubId":"h","type":"SCENARIO_ADDED","name":"Свет","conditions":[]}'
            """)
    void reportsInvalidField(String field, String json) throws Exception {
        HubEvent event = objectMapper.readValue(json, HubEvent.class);

        assertThat(validator.validate(event))
                .extracting(violation -> violation.getPropertyPath().toString())
                .containsOnly(field);
    }

    private void assertCommonFields(HubEvent event, HubEventType type) {
        assertThat(event.getHubId()).isEqualTo("hub-1");
        assertThat(event.getTimestamp()).isEqualTo(Instant.parse("2024-08-06T15:11:24.157Z"));
        assertThat(event.getType()).isEqualTo(type);
        assertThat(validator.validate(event)).isEmpty();
    }
}
