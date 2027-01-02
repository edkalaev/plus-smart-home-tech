package ru.yandex.practicum.kafka.telemetry.serialization;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HubEventDeserializerTest {
    private static final String TOPIC = "test.hubs";
    private static final Instant TIMESTAMP = Instant.parse("2024-08-06T15:11:24.157Z");
    private final AvroSerializer serializer = new AvroSerializer();
    private final HubEventDeserializer deserializer = new HubEventDeserializer();

    @ParameterizedTest
    @MethodSource("payloads")
    void roundTripsHubEvent(SpecificRecord payload) {
        HubEventAvro decoded = roundTrip(new HubEventAvro("hub-1", TIMESTAMP, payload));

        assertThat(decoded.getHubId()).isEqualTo("hub-1");
        assertThat(decoded.getTimestamp()).isEqualTo(TIMESTAMP);
        assertThat(decoded.getPayload()).isExactlyInstanceOf(payload.getClass()).isEqualTo(payload);
    }

    private static Stream<SpecificRecord> payloads() {
        return Stream.of(
                new DeviceAddedEventAvro("device-1", DeviceTypeAvro.LIGHT_SENSOR),
                new DeviceRemovedEventAvro("device-2"),
                new ScenarioRemovedEventAvro("Ночной режим")
        );
    }

    @Test
    void preservesScenarioConditionsAndActionsInOrder() {
        List<ScenarioConditionAvro> conditions = List.of(
                new ScenarioConditionAvro("s1", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, true),
                new ScenarioConditionAvro("s2", ConditionTypeAvro.SWITCH, ConditionOperationAvro.EQUALS, false),
                new ScenarioConditionAvro("s3", ConditionTypeAvro.LUMINOSITY, ConditionOperationAvro.EQUALS, 0),
                new ScenarioConditionAvro("s4", ConditionTypeAvro.TEMPERATURE, ConditionOperationAvro.LOWER_THAN, 18),
                new ScenarioConditionAvro("s5", ConditionTypeAvro.SWITCH, ConditionOperationAvro.EQUALS, null)
        );
        List<DeviceActionAvro> actions = List.of(
                new DeviceActionAvro("d1", ActionTypeAvro.ACTIVATE, null),
                new DeviceActionAvro("d2", ActionTypeAvro.SET_VALUE, 0),
                new DeviceActionAvro("d3", ActionTypeAvro.SET_VALUE, 25)
        );
        ScenarioAddedEventAvro scenario = new ScenarioAddedEventAvro("Обогрев", conditions, actions);

        HubEventAvro decoded = roundTrip(new HubEventAvro("hub-1", TIMESTAMP, scenario));

        assertThat(decoded.getHubId()).isEqualTo("hub-1");
        assertThat(decoded.getTimestamp()).isEqualTo(TIMESTAMP);
        assertThat(decoded.getPayload()).isInstanceOfSatisfying(ScenarioAddedEventAvro.class, actual -> {
            assertThat(actual.getName()).isEqualTo("Обогрев");
            assertThat(actual.getConditions()).containsExactlyElementsOf(conditions);
            assertThat(actual.getConditions()).extracting(ScenarioConditionAvro::getValue)
                    .containsExactly(Boolean.TRUE, Boolean.FALSE, Integer.valueOf(0), Integer.valueOf(18), null);
            assertThat(actual.getActions()).containsExactlyElementsOf(actions);
            assertThat(actual.getActions()).extracting(DeviceActionAvro::getValue).containsExactly(null, 0, 25);
        });
    }

    @Test
    void readsMultipleEventsWithoutOverwritingEarlierResults() {
        HubEventAvro first = new HubEventAvro("hub-1", TIMESTAMP, new DeviceRemovedEventAvro("d1"));
        HubEventAvro second = new HubEventAvro("hub-2", TIMESTAMP.plusMillis(1), new DeviceRemovedEventAvro("d2"));

        HubEventAvro decodedFirst = roundTrip(first);
        HubEventAvro decodedSecond = roundTrip(second);

        assertThat(decodedFirst).isEqualTo(first);
        assertThat(decodedSecond).isEqualTo(second);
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

    private HubEventAvro roundTrip(HubEventAvro record) {
        return deserializer.deserialize(TOPIC, serializer.serialize(TOPIC, record));
    }
}
