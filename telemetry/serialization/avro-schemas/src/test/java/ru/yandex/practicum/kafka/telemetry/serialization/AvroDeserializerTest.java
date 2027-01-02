package ru.yandex.practicum.kafka.telemetry.serialization;

import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AvroDeserializerTest {
    private static final String TOPIC = "test.sensors";
    private static final Instant TIMESTAMP = Instant.parse("2024-08-06T15:11:24.157987654Z");
    private final AvroSerializer serializer = new AvroSerializer();
    private final SensorEventDeserializer deserializer = new SensorEventDeserializer();

    @ParameterizedTest
    @MethodSource("sensorPayloads")
    void roundTripsSensorEvent(SpecificRecord payload) {
        SensorEventAvro event = new SensorEventAvro("sensor-1", "hub-1", TIMESTAMP, payload);

        SensorEventAvro decoded = deserializer.deserialize(TOPIC, serializer.serialize(TOPIC, event));

        assertThat(decoded.getId()).isEqualTo("sensor-1");
        assertThat(decoded.getHubId()).isEqualTo("hub-1");
        assertThat(decoded.getTimestamp()).isEqualTo(TIMESTAMP.truncatedTo(ChronoUnit.MILLIS));
        assertThat(decoded.getPayload()).isExactlyInstanceOf(payload.getClass()).isEqualTo(payload);
    }

    private static Stream<SpecificRecord> sensorPayloads() {
        return Stream.of(
                new ClimateSensorAvro(-12, 0, 415),
                new LightSensorAvro(90, 0),
                new MotionSensorAvro(0, false, 3050),
                new SwitchSensorAvro(false),
                new TemperatureSensorAvro(0, 32)
        );
    }

    @Test
    void readsIndependentAvroMessagesWithoutOverwritingEarlierEvents() throws IOException {
        SensorEventAvro first = new SensorEventAvro("s1", "hub-1", TIMESTAMP, new SwitchSensorAvro(true));
        SensorEventAvro second = new SensorEventAvro("s2", "hub-2", TIMESTAMP.plusMillis(1), new LightSensorAvro(70, 9));

        SensorEventAvro decodedFirst = deserializer.deserialize(TOPIC, encode(first));
        SensorEventAvro decodedSecond = deserializer.deserialize(TOPIC, encode(second));

        assertThat(decodedFirst).isEqualTo(first);
        assertThat(decodedSecond).isEqualTo(second);
    }

    @Test
    void roundTripsSnapshotWithDifferentSensorStates() {
        String topic = "test.snapshots";
        Map<String, SensorStateAvro> states = Map.of(
                "motion-1", new SensorStateAvro(TIMESTAMP.minusMillis(25), new MotionSensorAvro(75, false, 3020)),
                "climate-2", new SensorStateAvro(TIMESTAMP.minusMillis(5), new ClimateSensorAvro(-2, 50, 450))
        );
        SensorsSnapshotAvro snapshot = new SensorsSnapshotAvro("hub-2", TIMESTAMP, states);
        BaseAvroDeserializer<SensorsSnapshotAvro> snapshotDeserializer =
                new BaseAvroDeserializer<>(SensorsSnapshotAvro.getClassSchema());

        SensorsSnapshotAvro decoded = snapshotDeserializer.deserialize(topic, serializer.serialize(topic, snapshot));

        assertThat(decoded.getHubId()).isEqualTo("hub-2");
        assertThat(decoded.getTimestamp()).isEqualTo(TIMESTAMP.truncatedTo(ChronoUnit.MILLIS));
        assertThat(decoded.getSensorsState()).containsExactlyInAnyOrderEntriesOf(states);
    }

    @Test
    void returnsNullForNullData() {
        assertThat(deserializer.deserialize(TOPIC, null)).isNull();
    }

    @Test
    void rejectsEmptyData() {
        assertInvalidData(new byte[0], EOFException.class);
    }

    @Test
    void rejectsTruncatedEvent() throws IOException {
        byte[] bytes = encode(new SensorEventAvro("s1", "hub-1", TIMESTAMP, new SwitchSensorAvro(false)));

        assertInvalidData(Arrays.copyOf(bytes, bytes.length - 1), EOFException.class);
    }

    @Test
    void rejectsTrailingBytes() throws IOException {
        byte[] bytes = encode(new SensorEventAvro("s1", "hub-1", TIMESTAMP, new SwitchSensorAvro(true)));

        assertInvalidData(Arrays.copyOf(bytes, bytes.length + 1), IOException.class);
    }

    @Test
    void rejectsUnknownPayloadUnionIndex() throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(output, null);
        encoder.writeString("s1");
        encoder.writeString("hub-1");
        encoder.writeLong(TIMESTAMP.toEpochMilli());
        encoder.writeIndex(5);
        encoder.flush();

        assertInvalidData(output.toByteArray(), RuntimeException.class);
    }

    private void assertInvalidData(byte[] data, Class<? extends Throwable> cause) {
        assertThatThrownBy(() -> deserializer.deserialize(TOPIC, data))
                .isInstanceOf(SerializationException.class)
                .hasMessageContaining(TOPIC)
                .hasCauseInstanceOf(cause);
    }

    private byte[] encode(SensorEventAvro event) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(output, null);
        new SpecificDatumWriter<>(SensorEventAvro.class).write(event, encoder);
        encoder.flush();
        return output.toByteArray();
    }
}
