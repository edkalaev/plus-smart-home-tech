package ru.yandex.practicum.kafka.telemetry.serialization;

import org.apache.avro.UnresolvedUnionException;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AvroSerializerTest {
    private static final Instant TIMESTAMP = Instant.parse("2024-08-06T15:11:24.157Z");
    private final AvroSerializer serializer = new AvroSerializer();

    @Test
    void returnsNullForNullRecord() {
        assertThat(serializer.serialize("events", null)).isNull();
    }

    @ParameterizedTest
    @MethodSource("sensorPayloads")
    void roundTripsSensorEvent(SpecificRecord payload) throws IOException {
        SensorEventAvro event = new SensorEventAvro("sensor-1", "hub-1", TIMESTAMP, payload);

        SensorEventAvro decoded = roundTrip(event);

        assertThat(decoded.getId()).isEqualTo("sensor-1");
        assertThat(decoded.getHubId()).isEqualTo("hub-1");
        assertThat(decoded.getTimestamp()).isEqualTo(TIMESTAMP);
        assertThat(decoded.getPayload()).isEqualTo(payload);
    }

    private static Stream<SpecificRecord> sensorPayloads() {
        return Stream.of(
                new ClimateSensorAvro(-10, 0, 420),
                new LightSensorAvro(87, 0),
                new MotionSensorAvro(0, true, 3000),
                new SwitchSensorAvro(false),
                new TemperatureSensorAvro(-5, 23)
        );
    }

    @ParameterizedTest
    @MethodSource("hubPayloads")
    void roundTripsHubEvent(SpecificRecord payload) throws IOException {
        HubEventAvro event = new HubEventAvro("hub-2", TIMESTAMP, payload);

        HubEventAvro decoded = roundTrip(event);

        assertThat(decoded.getHubId()).isEqualTo("hub-2");
        assertThat(decoded.getTimestamp()).isEqualTo(TIMESTAMP);
        assertThat(decoded.getPayload()).isEqualTo(payload);
    }

    private static Stream<SpecificRecord> hubPayloads() {
        return Stream.of(
                new DeviceAddedEventAvro("device-1", DeviceTypeAvro.MOTION_SENSOR),
                new DeviceRemovedEventAvro("device-2"),
                new ScenarioRemovedEventAvro("Ночной режим")
        );
    }

    @Test
    void preservesScenarioOrderAndUnionValues() throws IOException {
        List<ScenarioConditionAvro> conditions = List.of(
                new ScenarioConditionAvro("s1", ConditionTypeAvro.SWITCH, ConditionOperationAvro.EQUALS, null),
                new ScenarioConditionAvro("s2", ConditionTypeAvro.TEMPERATURE, ConditionOperationAvro.LOWER_THAN, -5),
                new ScenarioConditionAvro("s3", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, false)
        );
        List<DeviceActionAvro> actions = List.of(
                new DeviceActionAvro("d1", ActionTypeAvro.ACTIVATE, null),
                new DeviceActionAvro("d2", ActionTypeAvro.SET_VALUE, 0)
        );
        ScenarioAddedEventAvro scenario = new ScenarioAddedEventAvro("Обогрев", conditions, actions);

        HubEventAvro decoded = roundTrip(new HubEventAvro("hub-2", TIMESTAMP, scenario));

        assertThat(decoded.getPayload()).isInstanceOfSatisfying(ScenarioAddedEventAvro.class, actual -> {
            assertThat(actual.getName()).isEqualTo("Обогрев");
            assertThat(actual.getConditions()).containsExactlyElementsOf(conditions);
            assertThat(actual.getActions()).containsExactlyElementsOf(actions);
        });
    }

    @Test
    void reusesSerializerAcrossSchemas() throws IOException {
        SensorEventAvro sensor = new SensorEventAvro("sensor-1", "hub-1", TIMESTAMP, new SwitchSensorAvro(true));
        HubEventAvro hub = new HubEventAvro("hub-1", TIMESTAMP, new DeviceRemovedEventAvro("sensor-1"));

        assertThat(roundTrip(sensor)).isEqualTo(sensor);
        assertThat(roundTrip(hub)).isEqualTo(hub);
        assertThat(roundTrip(sensor)).isEqualTo(sensor);
    }

    @Test
    void preservesCauseForInvalidPayload() {
        HubEventAvro event = new HubEventAvro("hub-1", TIMESTAMP, new SwitchSensorAvro(true));

        assertThatThrownBy(() -> serializer.serialize("events", event))
                .isInstanceOf(SerializationException.class)
                .hasCauseInstanceOf(UnresolvedUnionException.class);
    }

    private <T extends SpecificRecord> T roundTrip(T event) throws IOException {
        byte[] bytes = serializer.serialize("events", event);
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
        SpecificDatumReader<T> reader = new SpecificDatumReader<>(event.getSchema());
        T decoded = reader.read(null, decoder);
        assertThat(decoder.isEnd()).isTrue();
        return decoded;
    }
}
