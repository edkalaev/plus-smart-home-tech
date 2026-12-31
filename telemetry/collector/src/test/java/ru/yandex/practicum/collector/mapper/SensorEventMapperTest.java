package ru.yandex.practicum.collector.mapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import ru.yandex.practicum.collector.model.sensor.ClimateSensorEvent;
import ru.yandex.practicum.collector.model.sensor.LightSensorEvent;
import ru.yandex.practicum.collector.model.sensor.MotionSensorEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEventType;
import ru.yandex.practicum.collector.model.sensor.SwitchSensorEvent;
import ru.yandex.practicum.collector.model.sensor.TemperatureSensorEvent;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SensorEventMapperTest {
    private static final Instant TIMESTAMP = Instant.parse("2024-08-06T15:11:24.157Z");
    private final SensorEventMapper mapper = new SensorEventMapper();

    @Test
    void mapsLightSensorEvent() {
        LightSensorEvent event = new LightSensorEvent();
        event.setLinkQuality(87);
        event.setLuminosity(320);

        LightSensorAvro payload = assertInstanceOf(LightSensorAvro.class, mapAndCheckCommonFields(event));

        assertThat(payload.getLinkQuality()).isEqualTo(87);
        assertThat(payload.getLuminosity()).isEqualTo(320);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void mapsMotionSensorEvent(boolean motion) {
        MotionSensorEvent event = new MotionSensorEvent();
        event.setLinkQuality(0);
        event.setMotion(motion);
        event.setVoltage(3000);

        MotionSensorAvro payload = assertInstanceOf(MotionSensorAvro.class, mapAndCheckCommonFields(event));

        assertThat(payload.getLinkQuality()).isZero();
        assertThat(payload.getMotion()).isEqualTo(motion);
        assertThat(payload.getVoltage()).isEqualTo(3000);
    }

    @Test
    void mapsTemperatureSensorEvent() {
        TemperatureSensorEvent event = new TemperatureSensorEvent();
        event.setTemperatureC(-5);
        event.setTemperatureF(23);

        TemperatureSensorAvro payload = assertInstanceOf(TemperatureSensorAvro.class, mapAndCheckCommonFields(event));

        assertThat(payload.getTemperatureC()).isEqualTo(-5);
        assertThat(payload.getTemperatureF()).isEqualTo(23);
    }

    @Test
    void mapsClimateSensorEvent() {
        ClimateSensorEvent event = new ClimateSensorEvent();
        event.setTemperatureC(21);
        event.setHumidity(45);
        event.setCo2Level(500);

        ClimateSensorAvro payload = assertInstanceOf(ClimateSensorAvro.class, mapAndCheckCommonFields(event));

        assertThat(payload.getTemperatureC()).isEqualTo(21);
        assertThat(payload.getHumidity()).isEqualTo(45);
        assertThat(payload.getCo2Level()).isEqualTo(500);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void mapsSwitchSensorEvent(boolean state) {
        SwitchSensorEvent event = new SwitchSensorEvent();
        event.setState(state);

        SwitchSensorAvro payload = assertInstanceOf(SwitchSensorAvro.class, mapAndCheckCommonFields(event));

        assertThat(payload.getState()).isEqualTo(state);
    }

    @Test
    void rejectsUnknownSensorEventEvenWithKnownType() {
        SensorEvent event = new SensorEvent() {
            @Override
            public SensorEventType getType() {
                return SensorEventType.LIGHT_SENSOR_EVENT;
            }
        };

        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> mapper.toAvro(event));

        assertThat(error).hasMessageContaining(event.getClass().getName());
    }

    private Object mapAndCheckCommonFields(SensorEvent event) {
        event.setId("sensor-1");
        event.setHubId("hub-1");
        event.setTimestamp(TIMESTAMP);

        SensorEventAvro result = mapper.toAvro(event);

        assertThat(result.getId()).isEqualTo("sensor-1");
        assertThat(result.getHubId()).isEqualTo("hub-1");
        assertThat(result.getTimestamp()).isEqualTo(TIMESTAMP);
        return result.getPayload();
    }
}
