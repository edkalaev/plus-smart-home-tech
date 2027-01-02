package ru.yandex.practicum.collector.handler.sensor;

import com.google.protobuf.Timestamp;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.grpc.telemetry.event.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SensorEventHandlerTest {
    @Mock
    private KafkaEventProducer producer;
    @Mock
    private RecordMetadata metadata;

    @ParameterizedTest(name = "{index} — {2}")
    @MethodSource("events")
    void sendsMappedEventOnceAndWaitsForAcknowledgement(
            Function<KafkaEventProducer, SensorEventHandler> constructor,
            SensorEventProto event, SpecificRecord expectedPayload) {
        SensorEventHandler handler = constructor.apply(producer);
        assertThat(handler.getMessageType()).isEqualTo(event.getPayloadCase());
        CompletableFuture<RecordMetadata> send = new CompletableFuture<>();
        when(producer.sendSensorEvent(any())).thenReturn(send);

        CompletableFuture<Void> result = handler.handle(event);

        ArgumentCaptor<SensorEventAvro> captor = ArgumentCaptor.forClass(SensorEventAvro.class);
        verify(producer).sendSensorEvent(captor.capture());
        SensorEventAvro avro = captor.getValue();
        assertThat(avro.getId()).isEqualTo(event.getId());
        assertThat(avro.getHubId()).isEqualTo(event.getHubId());
        assertThat(avro.getTimestamp()).isEqualTo(Instant.ofEpochMilli(1_700_000_000_987L));
        assertThat(avro.getPayload()).isExactlyInstanceOf(expectedPayload.getClass()).isEqualTo(expectedPayload);
        assertThat(result).isNotDone();

        send.complete(metadata);
        assertThat(result).isCompletedWithValue(null);
        verifyNoMoreInteractions(producer);
    }

    static Stream<Arguments> events() {
        return Stream.of(
                sensor(MotionSensorEventHandler::new, event().setMotionSensor(MotionSensorProto.newBuilder()
                        .setLinkQuality(84).setMotion(true).setVoltage(3100)), new MotionSensorAvro(84, true, 3100)),
                sensor(MotionSensorEventHandler::new, event().setMotionSensor(MotionSensorProto.newBuilder()
                        .setLinkQuality(0).setMotion(false).setVoltage(0)), new MotionSensorAvro(0, false, 0)),
                sensor(TemperatureSensorEventHandler::new, event().setTemperatureSensor(TemperatureSensorProto.newBuilder()
                        .setTemperatureC(-5).setTemperatureF(23)), new TemperatureSensorAvro(-5, 23)),
                sensor(LightSensorEventHandler::new, event().setLightSensor(LightSensorProto.newBuilder()
                        .setLinkQuality(73).setLuminosity(450)), new LightSensorAvro(73, 450)),
                sensor(ClimateSensorEventHandler::new, event().setClimateSensor(ClimateSensorProto.newBuilder()
                        .setTemperatureC(21).setHumidity(45).setCo2Level(620)), new ClimateSensorAvro(21, 45, 620)),
                sensor(SwitchSensorEventHandler::new, event().setSwitchSensor(SwitchSensorProto.newBuilder()
                        .setState(false)), new SwitchSensorAvro(false)),
                sensor(SwitchSensorEventHandler::new, event().setSwitchSensor(SwitchSensorProto.newBuilder()
                        .setState(true)), new SwitchSensorAvro(true))
        );
    }

    private static Arguments sensor(Function<KafkaEventProducer, SensorEventHandler> constructor,
                                    SensorEventProto.Builder event, SpecificRecord expectedPayload) {
        return Arguments.of(constructor, event.build(), expectedPayload);
    }

    private static SensorEventProto.Builder event() {
        return SensorEventProto.newBuilder()
                .setId("sensor-7")
                .setHubId("hub-3")
                .setTimestamp(Timestamp.newBuilder().setSeconds(1_700_000_000L).setNanos(987_654_321));
    }

    @Test
    void propagatesAsynchronousSendFailure() {
        SensorEventHandler handler = new SwitchSensorEventHandler(producer);
        SensorEventProto event = event().setSwitchSensor(SwitchSensorProto.getDefaultInstance()).build();
        CompletableFuture<RecordMetadata> send = new CompletableFuture<>();
        when(producer.sendSensorEvent(any())).thenReturn(send);

        CompletableFuture<Void> result = handler.handle(event);

        assertThat(result).isNotDone();
        TimeoutException failure = new TimeoutException("timeout");
        send.completeExceptionally(failure);
        assertThat(result).isCompletedExceptionally();
        assertThatThrownBy(result::join).hasCause(failure);
        verify(producer).sendSensorEvent(any());
        verifyNoMoreInteractions(producer);
    }

    @Test
    void rejectsMismatchedPayloadWithoutSendingDefaultValues() {
        SensorEventHandler handler = new MotionSensorEventHandler(producer);
        SensorEventProto event = event().setSwitchSensor(SwitchSensorProto.getDefaultInstance()).build();

        CompletableFuture<Void> result = handler.handle(event);

        assertThat(result).isCompletedExceptionally();
        assertThatThrownBy(result::join).hasCauseInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(producer);
    }
}
