package ru.yandex.practicum.kafka.telemetry.serialization;

import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SensorsSnapshotDeserializerTest {
    private static final String TOPIC = "test.snapshots";
    private static final Instant TIMESTAMP = Instant.parse("2024-08-06T15:11:24.157Z");
    private final AvroSerializer serializer = new AvroSerializer();
    private final SensorsSnapshotDeserializer deserializer = new SensorsSnapshotDeserializer();

    @Test
    void roundTripsAllSensorTypes() {
        Map<String, SensorStateAvro> states = Map.of(
                "climate", new SensorStateAvro(TIMESTAMP.minusMillis(1), new ClimateSensorAvro(-8, 42, 405)),
                "light", new SensorStateAvro(TIMESTAMP.minusMillis(2), new LightSensorAvro(80, 0)),
                "motion", new SensorStateAvro(TIMESTAMP.minusMillis(3), new MotionSensorAvro(0, false, 3000)),
                "switch", new SensorStateAvro(TIMESTAMP.minusMillis(4), new SwitchSensorAvro(false)),
                "temperature", new SensorStateAvro(TIMESTAMP.minusMillis(5), new TemperatureSensorAvro(-5, 23))
        );

        SensorsSnapshotAvro decoded = roundTrip(new SensorsSnapshotAvro("hub-1", TIMESTAMP, states));

        assertThat(decoded.getHubId()).isEqualTo("hub-1");
        assertThat(decoded.getTimestamp()).isEqualTo(TIMESTAMP);
        assertThat(decoded.getSensorsState()).containsOnlyKeys(states.keySet());
        states.forEach((id, expected) -> {
            SensorStateAvro actual = decoded.getSensorsState().get(id);
            assertThat(actual.getTimestamp()).isEqualTo(expected.getTimestamp());
            assertThat(actual.getData()).isExactlyInstanceOf(expected.getData().getClass())
                    .isEqualTo(expected.getData());
        });
    }

    @Test
    void readsEmptySnapshotWithoutOverwritingPreviousSnapshot() {
        SensorStateAvro state = new SensorStateAvro(TIMESTAMP, new SwitchSensorAvro(true));
        SensorsSnapshotAvro first = new SensorsSnapshotAvro("hub-1", TIMESTAMP, Map.of("s1", state));
        SensorsSnapshotAvro second = new SensorsSnapshotAvro("hub-2", TIMESTAMP.plusMillis(1), Map.of());

        SensorsSnapshotAvro decodedFirst = roundTrip(first);
        SensorsSnapshotAvro decodedSecond = roundTrip(second);

        assertThat(decodedFirst).isEqualTo(first);
        assertThat(decodedSecond).isEqualTo(second);
        assertThat(decodedSecond.getSensorsState()).isEmpty();
    }

    @Test
    void returnsNullForNullData() {
        assertThat(deserializer.deserialize(TOPIC, null)).isNull();
    }

    @Test
    void rejectsTruncatedHubId() {
        assertThatThrownBy(() -> deserializer.deserialize(TOPIC, new byte[]{4, 'h'}))
                .isInstanceOf(SerializationException.class);
    }

    private SensorsSnapshotAvro roundTrip(SensorsSnapshotAvro record) {
        return deserializer.deserialize(TOPIC, serializer.serialize(TOPIC, record));
    }
}
