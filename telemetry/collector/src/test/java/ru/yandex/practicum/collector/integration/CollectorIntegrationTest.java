package ru.yandex.practicum.collector.integration;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import net.devh.boot.grpc.server.serverfactory.GrpcServerConfigurer;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import ru.yandex.practicum.collector.handler.hub.HubEventHandler;
import ru.yandex.practicum.collector.handler.sensor.SensorEventHandler;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.*;
import ru.yandex.practicum.kafka.telemetry.event.*;
import ru.yandex.practicum.kafka.telemetry.serialization.AvroSerializer;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@SpringBootTest(properties = {"grpc.server.port=-1", "grpc.server.in-process-name=collector-test"})
class CollectorIntegrationTest {
    private static final Instant TIME = Instant.parse("2024-08-06T15:11:24.157Z");
    private static final Timestamp TIMESTAMP = Timestamp.newBuilder()
            .setSeconds(TIME.getEpochSecond()).setNanos(TIME.getNano()).build();

    @TestConfiguration
    static class ServerConfig {
        @Bean
        GrpcServerConfigurer directExecutor() {
            return builder -> builder.directExecutor();
        }
    }

    @MockBean
    private Producer<String, SpecificRecord> kafka;
    private final MockProducer<String, SpecificRecord> producer =
            new MockProducer<>(false, new StringSerializer(), new AvroSerializer());
    private ManagedChannel channel;
    private CollectorControllerGrpc.CollectorControllerFutureStub client;

    @BeforeEach
    void setUp() {
        when(kafka.send(any(), any())).thenAnswer(call -> producer.send(call.getArgument(0), call.getArgument(1)));
        channel = InProcessChannelBuilder.forName("collector-test").directExecutor().build();
        client = CollectorControllerGrpc.newFutureStub(channel);
    }

    @AfterEach
    void tearDown() {
        channel.shutdownNow();
        producer.close();
    }

    @Test
    void discoversAllHandlers(@Autowired List<SensorEventHandler> sensors, @Autowired List<HubEventHandler> hubs) {
        assertThat(sensors).hasSize(5);
        assertThat(hubs).hasSize(4);
    }

    @ParameterizedTest
    @MethodSource("sensors")
    void publishesSensor(SensorEventProto.Builder request, SpecificRecord payload) throws Exception {
        var result = client.collectSensorEvent(request.build());
        var event = checkRecord(0, "telemetry.sensors.v1", "hub-1", SensorEventAvro.class);
        assertThat(event.getId()).isEqualTo("s");
        assertThat(event.getHubId()).isEqualTo("hub-1");
        assertThat(event.getTimestamp()).isEqualTo(TIME);
        assertThat(event.getPayload()).isEqualTo(payload);
        acknowledge(result, 1);
    }

    static Stream<Arguments> sensors() {
        return Stream.of(
                Arguments.of(sensor().setLightSensor(LightSensorProto.newBuilder().setLinkQuality(87)),
                        new LightSensorAvro(87, 0)),
                Arguments.of(sensor().setMotionSensor(MotionSensorProto.newBuilder().setLinkQuality(92)
                        .setMotion(true).setVoltage(3000)), new MotionSensorAvro(92, true, 3000)),
                Arguments.of(sensor().setTemperatureSensor(TemperatureSensorProto.newBuilder()
                        .setTemperatureC(-5).setTemperatureF(23)), new TemperatureSensorAvro(-5, 23)),
                Arguments.of(sensor().setClimateSensor(ClimateSensorProto.newBuilder()
                        .setTemperatureC(20).setHumidity(50).setCo2Level(400)), new ClimateSensorAvro(20, 50, 400)),
                Arguments.of(sensor(), new SwitchSensorAvro(false)));
    }

    @ParameterizedTest
    @MethodSource("hubs")
    void publishesHub(HubEventProto request, SpecificRecord payload) throws Exception {
        var result = start(request, 1);
        var event = checkRecord(0, "telemetry.hubs.v1", "hub-2", HubEventAvro.class);
        assertThat(event.getHubId()).isEqualTo("hub-2");
        assertThat(event.getTimestamp()).isEqualTo(TIME);
        assertThat(event.getPayload()).isEqualTo(payload);
        acknowledge(result, 1);
    }

    static Stream<Arguments> hubs() {
        var condition = ScenarioConditionProto.newBuilder().setSensorId("s");
        var action = DeviceActionProto.newBuilder().setSensorId("d");
        var scenario = ScenarioAddedEventProto.newBuilder().setName("x")
                .addCondition(condition).addCondition(condition.setBoolValue(false)).addCondition(condition.setIntValue(0))
                .addAction(action).addAction(action.setValue(0));
        return Stream.of(
                Arguments.of(hub("hub-2").setDeviceAdded(DeviceAddedEventProto.newBuilder().setId("d")).build(),
                        new DeviceAddedEventAvro("d", DeviceTypeAvro.MOTION_SENSOR)),
                Arguments.of(hub("hub-2").setDeviceRemoved(DeviceRemovedEventProto.newBuilder().setId("d")).build(),
                        new DeviceRemovedEventAvro("d")),
                Arguments.of(hub("hub-2").setScenarioAdded(scenario).build(),
                        new ScenarioAddedEventAvro("x", List.of(
                                new ScenarioConditionAvro("s", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, null),
                                new ScenarioConditionAvro("s", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, false),
                                new ScenarioConditionAvro("s", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, 0)),
                                List.of(new DeviceActionAvro("d", ActionTypeAvro.ACTIVATE, null),
                                        new DeviceActionAvro("d", ActionTypeAvro.ACTIVATE, 0)))),
                Arguments.of(remove("hub-2"), new ScenarioRemovedEventAvro("Night")));
    }

    @Test
    void rejectsBeforeSending() {
        error(client.collectSensorEvent(sensor().clearTimestamp().build()), Status.Code.INVALID_ARGUMENT);
        error(client.collectSensorEvent(sensor().clearPayload().build()), Status.Code.INVALID_ARGUMENT);
        error(client.collectHubEvent(hub(" ").setScenarioRemoved(
                ScenarioRemovedEventProto.newBuilder().setName("x")).build()), Status.Code.INVALID_ARGUMENT);
        error(client.collectHubEvent(hub("h").setDeviceAdded(DeviceAddedEventProto.newBuilder()
                .setId("d").setTypeValue(99)).build()), Status.Code.INVALID_ARGUMENT);
        assertThat(producer.history()).isEmpty();
    }

    @Test
    void acceptsExplicitEpoch() throws Exception {
        var result = client.collectSensorEvent(sensor().setTimestamp(Timestamp.getDefaultInstance()).build());
        assertThat(producer.history().getFirst().timestamp()).isZero();
        acknowledge(result, 1);
    }

    @Test
    void rejectsDuplicatesUntilRemovalIsAcknowledged() throws Exception {
        var request = add("pending", "Night");
        var first = start(request, 1);
        conflict(request, 1);
        acknowledge(first, 1);
        conflict(request, 1);
        var removal = start(remove("pending"), 2);
        conflict(request, 2);
        acknowledge(removal, 2);
        acknowledge(start(request, 3), 3);
    }

    @Test
    void tracksExactNamesIndependentlyPerHub() throws Exception {
        var first = add("first", "Night");
        var second = add("second", "Night");
        var lowerCase = add("first", "night");
        acknowledge(start(first, 1), 1);
        acknowledge(start(second, 2), 2);
        acknowledge(start(lowerCase, 3), 3);
        acknowledge(start(add("first", "Night "), 4), 4);
        acknowledge(start(remove("first"), 5), 5);
        conflict(second, 5);
        conflict(lowerCase, 5);
        acknowledge(start(first, 6), 6);
    }

    @Test
    void rollsBackFailedAdditionAndKeepsScenarioOnFailedRemoval() throws Exception {
        var request = add("failure", "Night");
        failWithTimeout(start(request, 1));
        acknowledge(start(request, 2), 2);
        failWithTimeout(start(remove("failure"), 3));
        conflict(request, 3);
    }

    @Test
    void sendsQueuedRemovalEvenWhenAdditionFails() throws Exception {
        var request = add("overlap", "Night");
        var first = start(request, 1);
        var removal = start(remove("overlap"), 1);
        failWithTimeout(first);
        var event = checkRecord(1, "telemetry.hubs.v1", "overlap", HubEventAvro.class);
        assertThat(event.getPayload()).isEqualTo(new ScenarioRemovedEventAvro("Night"));
        var retry = start(request, 3);
        acknowledge(removal, 3);
        conflict(request, 3);
        acknowledge(retry, 3);
        conflict(request, 3);
    }

    @Test
    void returnsUnavailableOnKafkaTimeout() {
        failWithTimeout(client.collectSensorEvent(sensor().build()));
    }

    @Test
    void returnsInternalOnSerializationFailure() {
        producer.sendException = new SerializationException("invalid record");
        error(client.collectSensorEvent(sensor().build()), Status.Code.INTERNAL);
        assertThat(producer.history()).isEmpty();
    }

    @Test
    void acknowledgesSensorAndHubIndependently() throws Exception {
        var sensor = client.collectSensorEvent(sensor().build());
        var hub = start(remove("independent"), 2);
        acknowledge(sensor, 2);
        acknowledge(hub, 2);
    }

    private static SensorEventProto.Builder sensor() {
        return SensorEventProto.newBuilder().setId("s").setHubId("hub-1").setTimestamp(TIMESTAMP)
                .setSwitchSensor(SwitchSensorProto.getDefaultInstance());
    }

    private static HubEventProto.Builder hub(String id) {
        return HubEventProto.newBuilder().setHubId(id).setTimestamp(TIMESTAMP);
    }

    private static HubEventProto add(String id, String name) {
        return hub(id).setScenarioAdded(ScenarioAddedEventProto.newBuilder().setName(name)).build();
    }

    private static HubEventProto remove(String id) {
        return hub(id).setScenarioRemoved(ScenarioRemovedEventProto.newBuilder().setName("Night")).build();
    }

    private ListenableFuture<Empty> start(HubEventProto request, int count) {
        var result = client.collectHubEvent(request);
        assertThat(producer.history()).hasSize(count);
        assertThat(result.isDone()).isFalse();
        return result;
    }

    private void conflict(HubEventProto request, int count) {
        error(client.collectHubEvent(request), Status.Code.ALREADY_EXISTS);
        assertThat(producer.history()).hasSize(count);
    }

    private void failWithTimeout(ListenableFuture<Empty> result) {
        assertThat(result.isDone()).isFalse();
        assertThat(producer.errorNext(new TimeoutException("timeout"))).isTrue();
        error(result, Status.Code.UNAVAILABLE);
    }

    private void error(ListenableFuture<Empty> result, Status.Code code) {
        assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                .satisfies(e -> assertThat(Status.fromThrowable(e).getCode()).isEqualTo(code));
    }

    private void acknowledge(ListenableFuture<Empty> result, int count) throws Exception {
        assertThat(result.isDone()).isFalse();
        assertThat(producer.completeNext()).isTrue();
        assertThat(result.get(5, TimeUnit.SECONDS)).isEqualTo(Empty.getDefaultInstance());
        assertThat(producer.history()).hasSize(count);
    }

    private <T extends SpecificRecord> T checkRecord(int index, String topic, String key, Class<T> type)
            throws IOException {
        ProducerRecord<String, SpecificRecord> record = producer.history().get(index);
        assertThat(record.topic()).isEqualTo(topic);
        assertThat(record.key()).isEqualTo(key);
        assertThat(record.timestamp()).isEqualTo(TIME.toEpochMilli());
        assertThat(record.value()).isExactlyInstanceOf(type);

        byte[] bytes = new AvroSerializer().serialize(record.topic(), record.value());
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
        T decoded = new SpecificDatumReader<>(type).read(null, decoder);
        assertThat(decoded).isEqualTo(record.value());
        assertThat(decoder.isEnd()).isTrue();
        return type.cast(record.value());
    }
}
