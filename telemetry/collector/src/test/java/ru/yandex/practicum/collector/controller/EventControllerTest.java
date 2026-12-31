package ru.yandex.practicum.collector.controller;

import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.collector.exception.DuplicateScenarioException;
import ru.yandex.practicum.collector.handler.hub.HubEventHandler;
import ru.yandex.practicum.collector.handler.sensor.SensorEventHandler;
import ru.yandex.practicum.grpc.telemetry.event.*;

import java.util.EnumMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class EventControllerTest {
    private final EnumMap<SensorEventProto.PayloadCase, SensorEventHandler> sensors =
            new EnumMap<>(SensorEventProto.PayloadCase.class);
    private final EnumMap<HubEventProto.PayloadCase, HubEventHandler> hubs =
            new EnumMap<>(HubEventProto.PayloadCase.class);
    @Mock
    private StreamObserver<Empty> observer;
    private EventController controller;

    @BeforeEach
    void setUp() {
        for (var type : SensorEventProto.PayloadCase.values()) {
            if (type != SensorEventProto.PayloadCase.PAYLOAD_NOT_SET) {
                var handler = mock(SensorEventHandler.class);
                when(handler.getMessageType()).thenReturn(type);
                sensors.put(type, handler);
            }
        }
        for (var type : HubEventProto.PayloadCase.values()) {
            if (type != HubEventProto.PayloadCase.PAYLOAD_NOT_SET) {
                var handler = mock(HubEventHandler.class);
                when(handler.getMessageType()).thenReturn(type);
                hubs.put(type, handler);
            }
        }
        controller = new EventController(List.copyOf(sensors.values()), List.copyOf(hubs.values()));
        clearInvocations(sensors.values().toArray());
        clearInvocations(hubs.values().toArray());
    }

    @Test
    void rejectsDuplicateKeys() {
        var sensor = sensors.get(SensorEventProto.PayloadCase.SWITCH_SENSOR);
        var hub = hubs.get(HubEventProto.PayloadCase.DEVICE_ADDED);
        assertThatIllegalStateException().isThrownBy(() -> new EventController(List.of(sensor, sensor), List.of()));
        assertThatIllegalStateException().isThrownBy(() -> new EventController(List.of(), List.of(hub, hub)));
    }

    @ParameterizedTest
    @MethodSource("sensorEvents")
    void routesSensorAndWaitsForConfirmation(SensorEventProto event) {
        var handler = sensors.get(event.getPayloadCase());
        var pending = new CompletableFuture<Void>();
        when(handler.handle(event)).thenReturn(pending);

        controller.collectSensorEvent(event, observer);

        verify(handler).handle(same(event));
        verifyNoInteractions(observer);
        pending.complete(null);
        verifySuccess();
    }

    @ParameterizedTest
    @MethodSource("hubEvents")
    void routesHubAndWaitsForConfirmation(HubEventProto event) {
        var handler = hubs.get(event.getPayloadCase());
        var pending = new CompletableFuture<Void>();
        when(handler.handle(event)).thenReturn(pending);

        controller.collectHubEvent(event, observer);

        verify(handler).handle(same(event));
        verifyNoInteractions(observer);
        pending.complete(null);
        verifySuccess();
    }

    @ParameterizedTest
    @MethodSource("invalidSensors")
    void rejectsSensorBeforeDispatch(SensorEventProto event) {
        controller.collectSensorEvent(event, observer);
        verifyInvalid();
    }

    @ParameterizedTest
    @MethodSource("invalidHubs")
    void rejectsHubBeforeDispatch(HubEventProto event) {
        controller.collectHubEvent(event, observer);
        verifyInvalid();
    }

    @Test
    void rejectsUnsupportedPayload() {
        var empty = new EventController(List.of(), List.of());
        empty.collectSensorEvent(sensor().build(), observer);
        verifyInvalid();
    }

    @Test
    void reportsSynchronousHandlerBugAsInternal() {
        var event = sensor().build();
        var failure = new IllegalArgumentException("internal conversion error");
        when(sensors.get(event.getPayloadCase()).handle(event)).thenThrow(failure);
        controller.collectSensorEvent(event, observer);
        assertThat(verifyError(Status.Code.INTERNAL)).isSameAs(failure);
    }

    @Test
    void unwrapsAsyncKafkaFailure() {
        var event = sensor().build();
        var failure = new TimeoutException("timeout");
        var pending = new CompletableFuture<Void>();
        when(sensors.get(event.getPayloadCase()).handle(event)).thenReturn(pending);
        controller.collectSensorEvent(event, observer);
        verifyNoInteractions(observer);
        pending.completeExceptionally(new CompletionException(new CompletionException(failure)));
        assertThat(verifyError(Status.Code.UNAVAILABLE)).isSameAs(failure);
    }

    @Test
    void reportsDuplicateScenario() {
        var event = hub().build();
        var failure = new DuplicateScenarioException("h", "x");
        when(hubs.get(event.getPayloadCase()).handle(event)).thenReturn(CompletableFuture.failedFuture(failure));
        controller.collectHubEvent(event, observer);
        assertThat(verifyError(Status.Code.ALREADY_EXISTS)).isSameAs(failure);
    }

    private void verifySuccess() {
        var order = inOrder(observer);
        order.verify(observer).onNext(Empty.getDefaultInstance());
        order.verify(observer).onCompleted();
        verifyNoMoreInteractions(observer);
        verifyNoMoreInteractions(sensors.values().toArray());
        verifyNoMoreInteractions(hubs.values().toArray());
    }

    private void verifyInvalid() {
        verifyError(Status.Code.INVALID_ARGUMENT);
        verifyNoInteractions(sensors.values().toArray());
        verifyNoInteractions(hubs.values().toArray());
    }

    private Throwable verifyError(Status.Code code) {
        var error = ArgumentCaptor.forClass(Throwable.class);
        verify(observer).onError(error.capture());
        verifyNoMoreInteractions(observer);
        var status = Status.fromThrowable(error.getValue());
        assertThat(status.getCode()).isEqualTo(code);
        return status.getCause();
    }

    private static SensorEventProto.Builder sensor() {
        return SensorEventProto.newBuilder().setHubId("h").setId("s").setTimestamp(Timestamp.getDefaultInstance())
                .setSwitchSensor(SwitchSensorProto.getDefaultInstance());
    }

    private static HubEventProto.Builder hub() {
        return HubEventProto.newBuilder().setHubId("h").setTimestamp(Timestamp.getDefaultInstance())
                .setScenarioAdded(ScenarioAddedEventProto.newBuilder().setName("x"));
    }

    static Stream<SensorEventProto> sensorEvents() {
        return Stream.of(sensor().build(),
                sensor().setMotionSensor(MotionSensorProto.getDefaultInstance()).build(),
                sensor().setLightSensor(LightSensorProto.getDefaultInstance()).build(),
                sensor().setClimateSensor(ClimateSensorProto.getDefaultInstance()).build(),
                sensor().setTemperatureSensor(TemperatureSensorProto.getDefaultInstance()).build());
    }

    static Stream<HubEventProto> hubEvents() {
        return Stream.of(hub().build(),
                hub().setDeviceAdded(DeviceAddedEventProto.newBuilder().setId("d")).build(),
                hub().setDeviceRemoved(DeviceRemovedEventProto.newBuilder().setId("d")).build(),
                hub().setScenarioRemoved(ScenarioRemovedEventProto.newBuilder().setName("x")).build());
    }

    static Stream<SensorEventProto> invalidSensors() {
        return Stream.of(sensor().clearPayload(), sensor().clearTimestamp(), sensor().clearId(),
                sensor().setId(" "), sensor().clearHubId(), sensor().setHubId("  "),
                sensor().setTimestamp(Timestamp.newBuilder().setNanos(-1))).map(SensorEventProto.Builder::build);
    }

    static Stream<HubEventProto> invalidHubs() {
        return Stream.of(hub().clearPayload(), hub().clearTimestamp(), hub().clearHubId(), hub().setHubId(" "),
                hub().setDeviceAdded(DeviceAddedEventProto.newBuilder().setId(" ")),
                hub().setDeviceAdded(DeviceAddedEventProto.newBuilder().setId("d").setTypeValue(99)),
                hub().setDeviceRemoved(DeviceRemovedEventProto.getDefaultInstance()),
                hub().setScenarioAdded(ScenarioAddedEventProto.newBuilder().setName(" ")),
                hub().setScenarioRemoved(ScenarioRemovedEventProto.getDefaultInstance()),
                withCondition(ScenarioConditionProto.newBuilder().setSensorId(" ")),
                withCondition(ScenarioConditionProto.newBuilder().setSensorId("s").setOperationValue(99)),
                withCondition(ScenarioConditionProto.newBuilder().setSensorId("s").setTypeValue(99)),
                withAction(DeviceActionProto.newBuilder()),
                withAction(DeviceActionProto.newBuilder().setSensorId("s").setTypeValue(99)))
                .map(HubEventProto.Builder::build);
    }

    private static HubEventProto.Builder withCondition(ScenarioConditionProto.Builder condition) {
        return hub().setScenarioAdded(ScenarioAddedEventProto.newBuilder().setName("x").addCondition(condition));
    }

    private static HubEventProto.Builder withAction(DeviceActionProto.Builder action) {
        return hub().setScenarioAdded(ScenarioAddedEventProto.newBuilder().setName("x").addAction(action));
    }
}
