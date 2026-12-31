package ru.yandex.practicum.aggregator.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotServiceTest {
    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");
    private static final Instant T5 = T0.plusSeconds(300);
    private static final Instant T10 = T0.plusSeconds(600);

    private final SnapshotService service = new SnapshotService();

    @ParameterizedTest
    @MethodSource("payloads")
    void createsSnapshotForFirstEvent(Object payload) {
        var event = new SensorEventAvro("A", "hub", T0, payload);
        var expectedData = SensorEventAvro.newBuilder(event).build().getPayload();

        var result = service.updateState(event);

        assertThat(result).isPresent();
        var snapshot = result.orElseThrow();
        assertThat(snapshot.getHubId()).isEqualTo("hub");
        assertThat(snapshot.getTimestamp()).isEqualTo(T0);
        assertThat(snapshot.getSensorsState()).hasSize(1)
                .containsEntry("A", new SensorStateAvro(T0, expectedData));
    }

    static Stream<Object> payloads() {
        return Stream.of(
                new MotionSensorAvro(80, false, 3),
                new TemperatureSensorAvro(-10, 14),
                new LightSensorAvro(90, 0),
                new ClimateSensorAvro(21, 45, 410),
                new SwitchSensorAvro(false));
    }

    @Test
    void addsSecondSensorAndKeepsFirst() {
        service.updateState(new SensorEventAvro("A", "hub", T0, new SwitchSensorAvro(true)));

        var snapshot = service.updateState(new SensorEventAvro("B", "hub", T5, new LightSensorAvro(90, 30)))
                .orElseThrow();

        assertThat(snapshot.getTimestamp()).isEqualTo(T5);
        assertThat(snapshot.getSensorsState()).hasSize(2)
                .containsEntry("A", new SensorStateAvro(T0, new SwitchSensorAvro(true)))
                .containsEntry("B", new SensorStateAvro(T5, new LightSensorAvro(90, 30)));
    }

    @ParameterizedTest
    @MethodSource("acceptedTimes")
    void replacesChangedReadingAtSameOrLaterTime(Instant time) {
        service.updateState(new SensorEventAvro("A", "hub", T0, new SwitchSensorAvro(true)));

        var snapshot = service.updateState(new SensorEventAvro("A", "hub", time, new SwitchSensorAvro(false)))
                .orElseThrow();

        assertSingleSwitch(snapshot, time, false);
    }

    static Stream<Instant> acceptedTimes() {
        return Stream.of(T0, T5);
    }

    @ParameterizedTest
    @MethodSource("ignoredReadings")
    void ignoresDuplicateUnchangedOrStaleReading(Instant time, boolean state) {
        var snapshot = service.updateState(new SensorEventAvro("A", "hub", T5, new SwitchSensorAvro(true)))
                .orElseThrow();

        var result = service.updateState(new SensorEventAvro("A", "hub", time, new SwitchSensorAvro(state)));

        assertThat(result).isEmpty();
        assertSingleSwitch(snapshot, T5, true);
    }

    static Stream<Arguments> ignoredReadings() {
        return Stream.of(
                Arguments.of(T5, true),
                Arguments.of(T10, true),
                Arguments.of(T0, false));
    }

    @Test
    void keepsSeparateSnapshotsForDifferentHubs() {
        var first = service.updateState(new SensorEventAvro("A", "hub1", T0, new SwitchSensorAvro(true)))
                .orElseThrow();
        var second = service.updateState(new SensorEventAvro("B", "hub2", T5, new LightSensorAvro(90, 30)))
                .orElseThrow();

        assertThat(first.getHubId()).isEqualTo("hub1");
        assertSingleSwitch(first, T0, true);
        assertThat(second.getHubId()).isEqualTo("hub2");
        assertThat(second.getTimestamp()).isEqualTo(T5);
        assertThat(second.getSensorsState()).hasSize(1)
                .containsEntry("B", new SensorStateAvro(T5, new LightSensorAvro(90, 30)));
    }

    @Test
    void handlesSameSensorIdIndependentlyAcrossHubs() {
        service.updateState(new SensorEventAvro("A", "hub1", T0, new SwitchSensorAvro(true)));
        var second = service.updateState(new SensorEventAvro("A", "hub2", T10, new SwitchSensorAvro(true)))
                .orElseThrow();

        var first = service.updateState(new SensorEventAvro("A", "hub1", T5, new SwitchSensorAvro(false)))
                .orElseThrow();

        assertSingleSwitch(first, T5, false);
        assertSingleSwitch(second, T10, true);
    }

    @Test
    void comparesTimeWithPreviousReadingOfSameSensor() {
        service.updateState(new SensorEventAvro("A", "hub", T0, new SwitchSensorAvro(true)));
        service.updateState(new SensorEventAvro("B", "hub", T10, new LightSensorAvro(90, 30)));

        var snapshot = service.updateState(new SensorEventAvro("A", "hub", T5, new SwitchSensorAvro(false)))
                .orElseThrow();

        assertThat(snapshot.getTimestamp()).isEqualTo(T5);
        assertThat(snapshot.getSensorsState()).hasSize(2)
                .containsEntry("A", new SensorStateAvro(T5, new SwitchSensorAvro(false)))
                .containsEntry("B", new SensorStateAvro(T10, new LightSensorAvro(90, 30)));
    }

    @Test
    void preservesOtherReadingsAfterIgnoredEventAndNextUpdate() {
        service.updateState(new SensorEventAvro("A", "hub", T0, new SwitchSensorAvro(true)));
        service.updateState(new SensorEventAvro("B", "hub", T5, new LightSensorAvro(90, 30)));

        var stale = new SensorEventAvro("B", "hub", T0, new LightSensorAvro(90, 0));
        assertThat(service.updateState(stale)).isEmpty();
        var snapshot = service.updateState(new SensorEventAvro("A", "hub", T10, new SwitchSensorAvro(false)))
                .orElseThrow();

        assertThat(snapshot.getTimestamp()).isEqualTo(T10);
        assertThat(snapshot.getSensorsState()).hasSize(2)
                .containsEntry("A", new SensorStateAvro(T10, new SwitchSensorAvro(false)))
                .containsEntry("B", new SensorStateAvro(T5, new LightSensorAvro(90, 30)));
    }

    private static void assertSingleSwitch(SensorsSnapshotAvro snapshot, Instant time, boolean state) {
        assertThat(snapshot.getTimestamp()).isEqualTo(time);
        assertThat(snapshot.getSensorsState()).hasSize(1)
                .containsEntry("A", new SensorStateAvro(time, new SwitchSensorAvro(state)));
    }
}
