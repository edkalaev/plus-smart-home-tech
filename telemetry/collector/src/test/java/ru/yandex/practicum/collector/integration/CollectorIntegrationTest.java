package ru.yandex.practicum.collector.integration;

import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import ru.yandex.practicum.collector.config.CollectorKafkaProperties;
import ru.yandex.practicum.collector.controller.EventController;
import ru.yandex.practicum.collector.kafka.AvroSerializer;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.service.EventService;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventController.class)
@EnableConfigurationProperties(CollectorKafkaProperties.class)
@Import({EventService.class, SensorEventMapper.class, HubEventMapper.class,
        KafkaEventProducer.class, CollectorIntegrationTest.ProducerConfig.class})
class CollectorIntegrationTest {
    private static final Instant TIME = Instant.parse("2024-08-06T15:11:24.157Z");
    private static final String SENSORS = "/events/sensors";
    private static final String HUBS = "/events/hubs";
    private static final String SWITCH = """
            {"type":"SWITCH_SENSOR_EVENT","state":false,"id":"switch.1",
             "hubId":"hub-1","timestamp":"2024-08-06T15:11:24.157Z"}
            """;
    private static final String REMOVED = """
            {"type":"DEVICE_REMOVED","id":"device.2",
             "hubId":"hub-2","timestamp":"2024-08-06T15:11:24.157Z"}
            """;

    private static final String ADD_SCENARIO = """
            {"type":"SCENARIO_ADDED","hubId":"%s","name":"%s","conditions":[],"actions":[]}
            """;
    private static final String REMOVE_SCENARIO = """
            {"type":"SCENARIO_REMOVED","hubId":"%s","name":"%s"}
            """;

    @TestConfiguration
    static class ProducerConfig {
        @Bean
        MockProducer<String, SpecificRecord> mockProducer() {
            return new MockProducer<>(false, new StringSerializer(), new AvroSerializer());
        }
    }

    @Autowired
    private MockMvc mockMvc;
    @Autowired
    private MockProducer<String, SpecificRecord> producer;

    @BeforeEach
    void resetProducer() {
        producer.clear();
        assertThat(producer.completeNext()).isFalse();
    }

    @ParameterizedTest(name = "{1}")
    @MethodSource("sensors")
    void publishesSensor(String json, String id, SpecificRecord payload) throws Exception {
        MvcResult result = start(SENSORS, json, 1);
        SensorEventAvro event = checkRecord(0, "telemetry.sensors.v1", "hub-1", SensorEventAvro.class);
        assertThat(event.getId()).isEqualTo(id);
        assertThat(event.getHubId()).isEqualTo("hub-1");
        assertThat(event.getTimestamp()).isEqualTo(TIME);
        assertThat(event.getPayload()).isExactlyInstanceOf(payload.getClass()).isEqualTo(payload);
        acknowledge(result, 1);
    }

    static Stream<Arguments> sensors() {
        return Stream.of(
                Arguments.of("""
                        {"type":"LIGHT_SENSOR_EVENT","id":"light.1","hubId":"hub-1",
                         "timestamp":"2024-08-06T15:11:24.157Z","linkQuality":87,"luminosity":0}
                        """, "light.1", new LightSensorAvro(87, 0)),
                Arguments.of("""
                        {"type":"MOTION_SENSOR_EVENT","id":"motion.1","hubId":"hub-1",
                         "timestamp":"2024-08-06T15:11:24.157Z","linkQuality":92,"motion":true,"voltage":3000}
                        """, "motion.1", new MotionSensorAvro(92, true, 3000)),
                Arguments.of("""
                        {"type":"TEMPERATURE_SENSOR_EVENT","id":"temperature.1","hubId":"hub-1",
                         "timestamp":"2024-08-06T15:11:24.157Z","temperatureC":-5,"temperatureF":23}
                        """, "temperature.1", new TemperatureSensorAvro(-5, 23)),
                Arguments.of("""
                        {"type":"CLIMATE_SENSOR_EVENT","id":"climate.1","hubId":"hub-1",
                         "timestamp":"2024-08-06T15:11:24.157Z","temperatureC":21,"humidity":45,"co2Level":420}
                        """, "climate.1", new ClimateSensorAvro(21, 45, 420)),
                Arguments.of(SWITCH, "switch.1", new SwitchSensorAvro(false))
        );
    }

    @ParameterizedTest
    @MethodSource("hubs")
    void publishesHub(String json, SpecificRecord payload) throws Exception {
        MvcResult result = start(HUBS, json, 1);
        HubEventAvro event = checkRecord(0, "telemetry.hubs.v1", "hub-2", HubEventAvro.class);
        assertThat(event.getHubId()).isEqualTo("hub-2");
        assertThat(event.getTimestamp()).isEqualTo(TIME);
        assertThat(event.getPayload()).isExactlyInstanceOf(payload.getClass()).isEqualTo(payload);
        acknowledge(result, 1);
    }

    static Stream<Arguments> hubs() {
        return Stream.of(
                Arguments.of("""
                        {"type":"DEVICE_ADDED","id":"device.1","deviceType":"MOTION_SENSOR",
                         "hubId":"hub-2","timestamp":"2024-08-06T15:11:24.157Z"}
                        """, new DeviceAddedEventAvro("device.1", DeviceTypeAvro.MOTION_SENSOR)),
                Arguments.of(REMOVED, new DeviceRemovedEventAvro("device.2")),
                Arguments.of("""
                        {"type":"SCENARIO_REMOVED","name":"Освещение",
                         "hubId":"hub-2","timestamp":"2024-08-06T15:11:24.157Z"}
                        """, new ScenarioRemovedEventAvro("Освещение")),
                Arguments.of("""
                        {
                          "type":"SCENARIO_ADDED","name":"Автоматическое освещение",
                          "hubId":"hub-2","timestamp":"2024-08-06T15:11:24.157Z",
                          "conditions":[
                            {"sensorId":"sensor.motion.1","type":"MOTION","operation":"EQUALS","value":1},
                            {"sensorId":"sensor.light.1","type":"LUMINOSITY","operation":"LOWER_THAN","value":30}
                          ],
                          "actions":[
                            {"sensorId":"switch.1","type":"ACTIVATE"},
                            {"sensorId":"switch.2","type":"SET_VALUE","value":50}
                          ]
                        }
                        """, new ScenarioAddedEventAvro("Автоматическое освещение", List.of(
                        new ScenarioConditionAvro("sensor.motion.1", ConditionTypeAvro.MOTION,
                                ConditionOperationAvro.EQUALS, 1),
                        new ScenarioConditionAvro("sensor.light.1", ConditionTypeAvro.LUMINOSITY,
                                ConditionOperationAvro.LOWER_THAN, 30)
                ), List.of(
                        new DeviceActionAvro("switch.1", ActionTypeAvro.ACTIVATE, null),
                        new DeviceActionAvro("switch.2", ActionTypeAvro.SET_VALUE, 50)
                )))
        );
    }

    @ParameterizedTest
    @MethodSource("invalidEvents")
    void rejectsBeforeSending(String path, String json) throws Exception {
        mockMvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().isBadRequest())
                .andExpect(request().asyncNotStarted());
        assertThat(producer.history()).isEmpty();
    }

    static Stream<Arguments> invalidEvents() {
        return Stream.of(
                Arguments.of(SENSORS, """
                        {"id":"temperature.1","hubId":"hub-1","type":"TEMPERATURE_SENSOR_EVENT"}
                        """),
                Arguments.of(HUBS, """
                        {"hubId":"hub-2","type":"SCENARIO_ADDED","name":"Освещение","conditions":[{}],"actions":[{}]}
                        """),
                Arguments.of(SENSORS, """
                        {"id":"unknown.1","hubId":"hub-1","type":"UNKNOWN"}
                        """)
        );
    }

    @Test
    void rejectsDuplicatesUntilRemovalIsAcknowledged() throws Exception {
        String add = ADD_SCENARIO.formatted("hub-cycle", "Night");
        MvcResult first = start(HUBS, add, 1);
        expectConflict(add, 1);
        acknowledge(first, 1);
        expectConflict(add, 1);

        MvcResult removal = start(HUBS, REMOVE_SCENARIO.formatted("hub-cycle", "Night"), 2);
        expectConflict(add, 2);
        acknowledge(removal, 2);
        acknowledge(start(HUBS, add, 3), 3);
    }

    @Test
    void tracksExactNamesIndependentlyPerHub() throws Exception {
        String first = ADD_SCENARIO.formatted("hub-first", "Night");
        String second = ADD_SCENARIO.formatted("hub-second", "Night");
        String lowerCase = ADD_SCENARIO.formatted("hub-first", "night");
        acknowledge(start(HUBS, first, 1), 1);
        acknowledge(start(HUBS, second, 2), 2);
        acknowledge(start(HUBS, lowerCase, 3), 3);
        acknowledge(start(HUBS, ADD_SCENARIO.formatted("hub-first", "Night "), 4), 4);

        acknowledge(start(HUBS, REMOVE_SCENARIO.formatted("hub-first", "Night"), 5), 5);
        expectConflict(second, 5);
        expectConflict(lowerCase, 5);
        acknowledge(start(HUBS, first, 6), 6);
    }

    @Test
    void rollsBackFailedAdditionAndKeepsScenarioOnFailedRemoval() throws Exception {
        String add = ADD_SCENARIO.formatted("hub-failure", "Night");
        failWithTimeout(start(HUBS, add, 1));
        acknowledge(start(HUBS, add, 2), 2);
        failWithTimeout(start(HUBS, REMOVE_SCENARIO.formatted("hub-failure", "Night"), 3));
        expectConflict(add, 3);
    }

    @Test
    void sendsQueuedRemovalEvenWhenAdditionFails() throws Exception {
        String add = ADD_SCENARIO.formatted("hub-overlap", "Night");
        String remove = REMOVE_SCENARIO.formatted("hub-overlap", "Night");
        MvcResult first = start(HUBS, add, 1);
        MvcResult removal = start(HUBS, remove, 1);

        failWithTimeout(first);
        assertThat(producer.history()).hasSize(2);
        HubEventAvro event = (HubEventAvro) producer.history().get(1).value();
        assertThat(event.getPayload()).isEqualTo(new ScenarioRemovedEventAvro("Night"));
        MvcResult retry = start(HUBS, add, 3);
        acknowledge(removal, 3);
        expectConflict(add, 3);
        acknowledge(retry, 3);
        expectConflict(add, 3);
    }

    private void expectConflict(String json, int count) throws Exception {
        mockMvc.perform(post(HUBS).contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().isConflict())
                .andExpect(content().string(""));
        assertThat(producer.history()).hasSize(count);
    }

    @Test
    void returns503OnKafkaTimeout() throws Exception {
        failWithTimeout(start(SENSORS, SWITCH, 1));
    }

    private void failWithTimeout(MvcResult result) throws Exception {
        TimeoutException failure = new TimeoutException("Kafka unavailable");
        assertThat(producer.errorNext(failure)).isTrue();
        assertThat(result.getAsyncResult(0)).isSameAs(failure);
        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isServiceUnavailable())
                .andExpect(content().string(""));
    }

    @Test
    void returns500OnSimulatedSerializationFailure() throws Exception {
        SerializationException failure = new SerializationException("Encoding failed");
        producer.sendException = failure;
        try {
            MvcResult result = mockMvc.perform(post(HUBS).contentType(MediaType.APPLICATION_JSON).content(REMOVED))
                    .andExpect(request().asyncStarted()).andReturn();
            assertThat(result.getAsyncResult(0)).isSameAs(failure);
            mockMvc.perform(asyncDispatch(result))
                    .andExpect(status().isInternalServerError())
                    .andExpect(content().string(""));
            assertThat(producer.history()).isEmpty();
        } finally {
            producer.sendException = null;
        }
    }

    @Test
    void acknowledgesSensorAndHubIndependently() throws Exception {
        MvcResult sensor = start(SENSORS, SWITCH, 1);
        MvcResult hub = start(HUBS, REMOVED, 2);
        checkRecord(0, "telemetry.sensors.v1", "hub-1", SensorEventAvro.class);
        checkRecord(1, "telemetry.hubs.v1", "hub-2", HubEventAvro.class);
        acknowledge(sensor, 2);
        assertThatIllegalStateException().isThrownBy(() -> hub.getAsyncResult(0));
        acknowledge(hub, 2);
    }

    private MvcResult start(String path, String json, int count) throws Exception {
        MvcResult result = mockMvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(request().asyncStarted()).andReturn();
        assertThat(producer.history()).hasSize(count);
        assertThatIllegalStateException().isThrownBy(() -> result.getAsyncResult(0));
        return result;
    }

    private void acknowledge(MvcResult result, int count) throws Exception {
        assertThat(producer.completeNext()).isTrue();
        assertThat(result.getAsyncResult(0)).isNotNull();
        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isOk())
                .andExpect(content().string(""));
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
