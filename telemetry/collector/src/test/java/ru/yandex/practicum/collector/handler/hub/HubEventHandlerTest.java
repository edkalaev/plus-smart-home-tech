package ru.yandex.practicum.collector.handler.hub;

import com.google.protobuf.Timestamp;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.service.EventService;
import ru.yandex.practicum.grpc.telemetry.event.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class HubEventHandlerTest {
    @Mock
    private KafkaEventProducer producer;
    @Mock
    private RecordMetadata metadata;
    private EventService service;

    @BeforeEach
    void setUp() {
        service = new EventService(new SensorEventMapper(), new HubEventMapper(), producer);
    }

    @ParameterizedTest
    @EnumSource(value = DeviceTypeProto.class, mode = EnumSource.Mode.EXCLUDE, names = "UNRECOGNIZED")
    void addsDevice(DeviceTypeProto type) {
        var event = event().setDeviceAdded(DeviceAddedEventProto.newBuilder().setId("d1").setType(type));
        assertSends(new DeviceAddedEventHandler(service), event.build(),
                new DeviceAddedEventAvro("d1", DeviceTypeAvro.valueOf(type.name())));
    }

    @Test
    void removesDevice() {
        var event = event().setDeviceRemoved(DeviceRemovedEventProto.newBuilder().setId("d2"));
        assertSends(new DeviceRemovedEventHandler(service), event.build(), new DeviceRemovedEventAvro("d2"));
    }

    @Test
    void removesScenario() {
        var event = event().setScenarioRemoved(ScenarioRemovedEventProto.newBuilder().setName("Night"));
        assertSends(new ScenarioRemovedEventHandler(service), event.build(), new ScenarioRemovedEventAvro("Night"));
    }

    @Test
    void addsScenarioWithEmptyLists() {
        var event = event().setScenarioAdded(ScenarioAddedEventProto.newBuilder().setName("Empty"));
        assertSends(new ScenarioAddedEventHandler(service), event.build(),
                new ScenarioAddedEventAvro("Empty", List.of(), List.of()));
    }

    @Test
    void preservesConditionAndActionOrderTypesAndValuePresence() {
        var scenario = ScenarioAddedEventProto.newBuilder().setName("Night")
                .addCondition(condition("m", ConditionTypeProto.MOTION, ConditionOperationProto.EQUALS)
                        .setBoolValue(true))
                .addCondition(condition("s", ConditionTypeProto.SWITCH, ConditionOperationProto.EQUALS)
                        .setBoolValue(false))
                .addCondition(condition("t", ConditionTypeProto.TEMPERATURE, ConditionOperationProto.LOWER_THAN)
                        .setIntValue(0))
                .addCondition(condition("l", ConditionTypeProto.LUMINOSITY, ConditionOperationProto.GREATER_THAN)
                        .setIntValue(53))
                .addCondition(condition("c", ConditionTypeProto.CO2LEVEL, ConditionOperationProto.GREATER_THAN)
                        .setIntValue(600))
                .addCondition(condition("h", ConditionTypeProto.HUMIDITY, ConditionOperationProto.EQUALS))
                .addAction(action("a", ActionTypeProto.ACTIVATE))
                .addAction(action("b", ActionTypeProto.DEACTIVATE))
                .addAction(action("c", ActionTypeProto.INVERSE))
                .addAction(action("d", ActionTypeProto.SET_VALUE).setValue(0))
                .addAction(action("e", ActionTypeProto.SET_VALUE).setValue(17));

        var expected = new ScenarioAddedEventAvro("Night", List.of(
                new ScenarioConditionAvro("m", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, true),
                new ScenarioConditionAvro("s", ConditionTypeAvro.SWITCH, ConditionOperationAvro.EQUALS, false),
                new ScenarioConditionAvro("t", ConditionTypeAvro.TEMPERATURE, ConditionOperationAvro.LOWER_THAN, 0),
                new ScenarioConditionAvro("l", ConditionTypeAvro.LUMINOSITY, ConditionOperationAvro.GREATER_THAN, 53),
                new ScenarioConditionAvro("c", ConditionTypeAvro.CO2LEVEL, ConditionOperationAvro.GREATER_THAN, 600),
                new ScenarioConditionAvro("h", ConditionTypeAvro.HUMIDITY, ConditionOperationAvro.EQUALS, null)
        ), List.of(
                new DeviceActionAvro("a", ActionTypeAvro.ACTIVATE, null),
                new DeviceActionAvro("b", ActionTypeAvro.DEACTIVATE, null),
                new DeviceActionAvro("c", ActionTypeAvro.INVERSE, null),
                new DeviceActionAvro("d", ActionTypeAvro.SET_VALUE, 0),
                new DeviceActionAvro("e", ActionTypeAvro.SET_VALUE, 17)
        ));

        assertSends(new ScenarioAddedEventHandler(service), event().setScenarioAdded(scenario).build(), expected);
    }

    @Test
    void rejectsMismatchedAndMissingPayloads() {
        var device = event().setDeviceRemoved(DeviceRemovedEventProto.getDefaultInstance()).build();
        assertRejected(new DeviceAddedEventHandler(service), device);
        assertRejected(new DeviceRemovedEventHandler(service), event().build());
        assertRejected(new ScenarioAddedEventHandler(service), device);
        assertRejected(new ScenarioRemovedEventHandler(service), device);
    }

    @Test
    void rejectsUnknownDeviceType() {
        var event = event().setDeviceAdded(DeviceAddedEventProto.newBuilder().setTypeValue(999));
        assertRejected(new DeviceAddedEventHandler(service), event.build());
    }

    @ParameterizedTest
    @MethodSource("invalidScenarios")
    void rejectsUnknownScenarioEnums(ScenarioAddedEventProto.Builder scenario) {
        assertRejected(new ScenarioAddedEventHandler(service), event().setScenarioAdded(scenario).build());
    }

    static Stream<ScenarioAddedEventProto.Builder> invalidScenarios() {
        return Stream.of(
                ScenarioAddedEventProto.newBuilder().addCondition(ScenarioConditionProto.newBuilder().setTypeValue(999)),
                ScenarioAddedEventProto.newBuilder().addCondition(ScenarioConditionProto.newBuilder().setOperationValue(999)),
                ScenarioAddedEventProto.newBuilder().addAction(DeviceActionProto.newBuilder().setTypeValue(999))
        );
    }

    private void assertRejected(HubEventHandler handler, HubEventProto event) {
        var result = handler.handle(event);
        assertThat(result).isCompletedExceptionally();
        assertThat(result.exceptionNow()).isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(producer);
    }

    private void assertSends(HubEventHandler handler, HubEventProto event, SpecificRecord expected) {
        assertThat(handler.getMessageType()).isEqualTo(event.getPayloadCase());
        CompletableFuture<RecordMetadata> send = new CompletableFuture<>();
        when(producer.sendHubEvent(any())).thenReturn(send);

        var result = handler.handle(event);

        var captor = ArgumentCaptor.forClass(HubEventAvro.class);
        verify(producer).sendHubEvent(captor.capture());
        var avro = captor.getValue();
        assertThat(avro.getHubId()).isEqualTo("hub-3");
        assertThat(avro.getTimestamp()).isEqualTo(Instant.ofEpochMilli(1_700_000_000_987L));
        assertThat(avro.getPayload()).isExactlyInstanceOf(expected.getClass()).isEqualTo(expected);
        assertThat(result).isNotDone();
        send.complete(metadata);
        assertThat(result).isCompletedWithValue(null);
        verifyNoMoreInteractions(producer);
    }

    private static HubEventProto.Builder event() {
        return HubEventProto.newBuilder().setHubId("hub-3")
                .setTimestamp(Timestamp.newBuilder().setSeconds(1_700_000_000L).setNanos(987_654_321));
    }

    private static ScenarioConditionProto.Builder condition(String id, ConditionTypeProto type,
                                                            ConditionOperationProto operation) {
        return ScenarioConditionProto.newBuilder().setSensorId(id).setType(type).setOperation(operation);
    }

    private static DeviceActionProto.Builder action(String id, ActionTypeProto type) {
        return DeviceActionProto.newBuilder().setSensorId(id).setType(type);
    }
}
