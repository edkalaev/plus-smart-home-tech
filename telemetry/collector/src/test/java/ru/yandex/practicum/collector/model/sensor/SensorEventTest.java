package ru.yandex.practicum.collector.model.sensor;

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

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SensorEventTest {
    private static final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private static final ValidatorFactory factory = Validation.buildDefaultValidatorFactory();
    private static final Validator validator = factory.getValidator();

    @AfterAll
    static void closeFactory() {
        factory.close();
    }

    @Test
    void readsMotionSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.motion.1",
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "linkQuality": 0,
                  "motion": false,
                  "voltage": 3000,
                  "type": "MOTION_SENSOR_EVENT"
                }
                """;

        MotionSensorEvent event = assertInstanceOf(MotionSensorEvent.class,
                objectMapper.readValue(json, SensorEvent.class));

        assertCommonFields(event, "sensor.motion.1", SensorEventType.MOTION_SENSOR_EVENT);
        assertThat(event.getLinkQuality()).isEqualTo(0);
        assertThat(event.getMotion()).isEqualTo(false);
        assertThat(event.getVoltage()).isEqualTo(3000);
    }

    @Test
    void readsTemperatureSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.temperature.1",
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "temperatureC": -5,
                  "temperatureF": 23,
                  "type": "TEMPERATURE_SENSOR_EVENT"
                }
                """;

        TemperatureSensorEvent event = assertInstanceOf(TemperatureSensorEvent.class,
                objectMapper.readValue(json, SensorEvent.class));

        assertCommonFields(event, "sensor.temperature.1", SensorEventType.TEMPERATURE_SENSOR_EVENT);
        assertThat(event.getTemperatureC()).isEqualTo(-5);
        assertThat(event.getTemperatureF()).isEqualTo(23);
    }

    @Test
    void readsLightSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.light.1",
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "linkQuality": 75,
                  "luminosity": 59,
                  "type": "LIGHT_SENSOR_EVENT"
                }
                """;

        LightSensorEvent event = assertInstanceOf(LightSensorEvent.class,
                objectMapper.readValue(json, SensorEvent.class));

        assertCommonFields(event, "sensor.light.1", SensorEventType.LIGHT_SENSOR_EVENT);
        assertThat(event.getLinkQuality()).isEqualTo(75);
        assertThat(event.getLuminosity()).isEqualTo(59);
    }

    @Test
    void readsClimateSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.climate.1",
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "temperatureC": 23,
                  "humidity": 45,
                  "co2Level": 500,
                  "type": "CLIMATE_SENSOR_EVENT"
                }
                """;

        ClimateSensorEvent event = assertInstanceOf(ClimateSensorEvent.class,
                objectMapper.readValue(json, SensorEvent.class));

        assertCommonFields(event, "sensor.climate.1", SensorEventType.CLIMATE_SENSOR_EVENT);
        assertThat(event.getTemperatureC()).isEqualTo(23);
        assertThat(event.getHumidity()).isEqualTo(45);
        assertThat(event.getCo2Level()).isEqualTo(500);
    }

    @Test
    void readsSwitchSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.switch.1",
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "state": true,
                  "type": "SWITCH_SENSOR_EVENT"
                }
                """;

        SwitchSensorEvent event = assertInstanceOf(SwitchSensorEvent.class,
                objectMapper.readValue(json, SensorEvent.class));

        assertCommonFields(event, "sensor.switch.1", SensorEventType.SWITCH_SENSOR_EVENT);
        assertThat(event.getState()).isEqualTo(true);
    }

    @Test
    void defaultsTimestampAndOptionalLightReadings() throws Exception {
        String json = """
                {"id":"s","hubId":"h","type":"LIGHT_SENSOR_EVENT"}
                """;

        Instant before = Instant.now();
        LightSensorEvent event = assertInstanceOf(LightSensorEvent.class,
                objectMapper.readValue(json, SensorEvent.class));

        assertThat(event.getTimestamp()).isBetween(before, Instant.now());
        assertThat(event.getLinkQuality()).isZero();
        assertThat(event.getLuminosity()).isZero();
        assertThat(validator.validate(event)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"id\":\"s\",\"hubId\":\"h\"}",
            "{\"id\":\"s\",\"hubId\":\"h\",\"type\":\"UNKNOWN\"}"
    })
    void rejectsMissingOrUnknownType(String json) {
        assertThrows(InvalidTypeIdException.class, () -> objectMapper.readValue(json, SensorEvent.class));
    }

    @Test
    void rejectsInvalidTimestamp() {
        String json = """
                {"id":"s","hubId":"h","type":"LIGHT_SENSOR_EVENT","timestamp":"invalid"}
                """;
        assertThrows(InvalidFormatException.class, () -> objectMapper.readValue(json, SensorEvent.class));
    }

    @ParameterizedTest
    @CsvSource(textBlock = """
            id, '{"hubId":"h","type":"LIGHT_SENSOR_EVENT"}'
            id, '{"id":"","hubId":"h","type":"LIGHT_SENSOR_EVENT"}'
            id, '{"id":"  ","hubId":"h","type":"LIGHT_SENSOR_EVENT"}'
            hubId, '{"id":"s","hubId":"","type":"LIGHT_SENSOR_EVENT"}'
            hubId, '{"id":"s","type":"LIGHT_SENSOR_EVENT"}'
            timestamp, '{"id":"s","hubId":"h","type":"LIGHT_SENSOR_EVENT","timestamp":null}'
            linkQuality, '{"id":"s","hubId":"h","type":"MOTION_SENSOR_EVENT","motion":false,"voltage":3000}'
            motion, '{"id":"s","hubId":"h","type":"MOTION_SENSOR_EVENT","linkQuality":0,"voltage":3000}'
            voltage, '{"id":"s","hubId":"h","type":"MOTION_SENSOR_EVENT","linkQuality":0,"motion":false}'
            temperatureC, '{"id":"s","hubId":"h","type":"TEMPERATURE_SENSOR_EVENT","temperatureF":23}'
            temperatureF, '{"id":"s","hubId":"h","type":"TEMPERATURE_SENSOR_EVENT","temperatureC":-5}'
            temperatureC, '{"id":"s","hubId":"h","type":"CLIMATE_SENSOR_EVENT","humidity":45,"co2Level":500}'
            humidity, '{"id":"s","hubId":"h","type":"CLIMATE_SENSOR_EVENT","temperatureC":23,"co2Level":500}'
            co2Level, '{"id":"s","hubId":"h","type":"CLIMATE_SENSOR_EVENT","temperatureC":23,"humidity":45}'
            state, '{"id":"s","hubId":"h","type":"SWITCH_SENSOR_EVENT"}'
            """)
    void reportsInvalidField(String field, String json) throws Exception {
        SensorEvent event = objectMapper.readValue(json, SensorEvent.class);

        assertThat(validator.validate(event))
                .extracting(violation -> violation.getPropertyPath().toString())
                .containsExactly(field);
    }

    private void assertCommonFields(SensorEvent event, String id, SensorEventType type) {
        assertThat(event.getId()).isEqualTo(id);
        assertThat(event.getHubId()).isEqualTo("hub-1");
        assertThat(event.getTimestamp()).isEqualTo(Instant.parse("2024-08-06T15:11:24.157Z"));
        assertThat(event.getType()).isEqualTo(type);
        assertThat(validator.validate(event)).isEmpty();
    }
}
