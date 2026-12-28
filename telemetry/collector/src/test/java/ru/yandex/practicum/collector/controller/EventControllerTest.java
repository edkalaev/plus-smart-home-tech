package ru.yandex.practicum.collector.controller;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import ru.yandex.practicum.collector.model.hub.DeviceAddedEvent;
import ru.yandex.practicum.collector.model.hub.DeviceRemovedEvent;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.hub.ScenarioAddedEvent;
import ru.yandex.practicum.collector.model.hub.ScenarioRemovedEvent;
import ru.yandex.practicum.collector.model.sensor.ClimateSensorEvent;
import ru.yandex.practicum.collector.model.sensor.LightSensorEvent;
import ru.yandex.practicum.collector.model.sensor.MotionSensorEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;
import ru.yandex.practicum.collector.model.sensor.SwitchSensorEvent;
import ru.yandex.practicum.collector.model.sensor.TemperatureSensorEvent;
import ru.yandex.practicum.collector.service.EventService;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventController.class)
class EventControllerTest {
    private static final String SENSORS = "/events/sensors";
    private static final String HUBS = "/events/hubs";
    private static final String SWITCH = """
            {"id":"s","hubId":"h","type":"SWITCH_SENSOR_EVENT","state":false}
            """;

    @Autowired
    private MockMvc mockMvc;
    @MockBean
    private EventService service;

    @ParameterizedTest
    @MethodSource("sensors")
    void acceptsSensor(Class<? extends SensorEvent> type, String json) throws Exception {
        when(service.collectSensorEvent(any())).thenReturn(CompletableFuture.completedFuture(null));

        assertSuccess(start(SENSORS, json));

        ArgumentCaptor<SensorEvent> captor = ArgumentCaptor.forClass(SensorEvent.class);
        verify(service).collectSensorEvent(captor.capture());
        verifyNoMoreInteractions(service);
        SensorEvent event = captor.getValue();
        assertThat(event).isExactlyInstanceOf(type);
        assertThat(event.getTimestamp()).isNotNull();
        if (event instanceof TemperatureSensorEvent temperature) {
            assertThat(temperature.getTimestamp()).isEqualTo(Instant.parse("2024-08-06T15:11:24.157Z"));
            assertThat(temperature.getTemperatureC()).isEqualTo(-10);
        } else if (event instanceof MotionSensorEvent motion) {
            assertThat(motion.getMotion()).isFalse();
            assertThat(motion.getLinkQuality()).isZero();
        }
    }

    static Stream<Arguments> sensors() {
        return Stream.of(
                arguments(SwitchSensorEvent.class, SWITCH),
                arguments(LightSensorEvent.class, """
                        {"id":"s","hubId":"h","type":"LIGHT_SENSOR_EVENT","linkQuality":75,"luminosity":59}
                        """),
                arguments(MotionSensorEvent.class, """
                        {"id":"s","hubId":"h","type":"MOTION_SENSOR_EVENT","linkQuality":0,"motion":false,"voltage":3}
                        """),
                arguments(TemperatureSensorEvent.class, """
                        {"id":"s","hubId":"h","timestamp":"2024-08-06T15:11:24.157Z",
                         "temperatureC":-10,"temperatureF":14,"type":"TEMPERATURE_SENSOR_EVENT"}
                        """),
                arguments(ClimateSensorEvent.class, """
                        {"id":"s","hubId":"h","type":"CLIMATE_SENSOR_EVENT","temperatureC":20,"humidity":50,"co2Level":400}
                        """));
    }

    @ParameterizedTest
    @MethodSource("hubs")
    void acceptsHub(Class<? extends HubEvent> type, String json) throws Exception {
        when(service.collectHubEvent(any())).thenReturn(CompletableFuture.completedFuture(null));

        assertSuccess(start(HUBS, json));

        ArgumentCaptor<HubEvent> captor = ArgumentCaptor.forClass(HubEvent.class);
        verify(service).collectHubEvent(captor.capture());
        verifyNoMoreInteractions(service);
        HubEvent event = captor.getValue();
        assertThat(event).isExactlyInstanceOf(type);
        if (event instanceof ScenarioAddedEvent scenario) {
            assertThat(scenario.getName()).isEqualTo("Автоматическое освещение");
            assertThat(scenario.getConditions()).singleElement().satisfies(condition ->
                    assertThat(condition.getValue()).isEqualTo(1));
            assertThat(scenario.getActions()).singleElement().satisfies(action ->
                    assertThat(action.getSensorId()).isEqualTo("a"));
        }
    }

    static Stream<Arguments> hubs() {
        return Stream.of(
                arguments(DeviceAddedEvent.class, """
                        {"id":"s","hubId":"h","type":"DEVICE_ADDED","deviceType":"MOTION_SENSOR"}
                        """),
                arguments(DeviceRemovedEvent.class, """
                        {"hubId":"h","id":"s","type":"DEVICE_REMOVED"}
                        """),
                arguments(ScenarioRemovedEvent.class, """
                        {"hubId":"h","name":"Освещение","type":"SCENARIO_REMOVED"}
                        """),
                arguments(ScenarioAddedEvent.class, """
                        {"hubId":"h","name":"Автоматическое освещение","type":"SCENARIO_ADDED",
                         "conditions":[{"sensorId":"s","type":"MOTION","operation":"EQUALS","value":1}],
                         "actions":[{"sensorId":"a","type":"ACTIVATE"}]}
                        """));
    }

    @ParameterizedTest
    @MethodSource("invalidRequests")
    void rejectsInvalidBody(String path, String json) throws Exception {
        mockMvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(request().asyncNotStarted())
                .andExpect(status().isBadRequest());
        verifyNoInteractions(service);
    }

    static Stream<Arguments> invalidRequests() {
        return Stream.of(
                arguments(SENSORS, """
                        {"id":"s","hubId":"h","state":false}
                        """),
                arguments(SENSORS, """
                        {"id":"s","hubId":"h","type":"UNKNOWN","state":false}
                        """),
                arguments(SENSORS, """
                        {"hubId":"h","type":"SWITCH_SENSOR_EVENT","state":false}
                        """),
                arguments(SENSORS, """
                        {"id":"s","hubId":" ","type":"SWITCH_SENSOR_EVENT","state":false}
                        """),
                arguments(SENSORS, """
                        {"id":"s","hubId":"h","type":"SWITCH_SENSOR_EVENT"}
                        """),
                arguments(SENSORS, """
                        {"id":"s","hubId":"h","type":"SWITCH_SENSOR_EVENT","state":false,"timestamp":null}
                        """),
                arguments(SENSORS, """
                        {"id":"s","hubId":"h","type":"SWITCH_SENSOR_EVENT","state":false,"timestamp":"bad"}
                        """),
                arguments(SENSORS, "{"),
                arguments(SENSORS, ""),
                arguments(SENSORS, """
                        {"id":"s","hubId":"h","type":"DEVICE_ADDED","deviceType":"MOTION_SENSOR"}
                        """),
                arguments(HUBS, """
                        {"id":"s","hubId":"h","type":"DEVICE_ADDED"}
                        """),
                arguments(HUBS, """
                        {"hubId":"h","type":"SCENARIO_ADDED",
                         "conditions":[{"sensorId":"s","type":"MOTION","operation":"EQUALS","value":1}],
                         "actions":[{"sensorId":"a","type":"ACTIVATE"}]}
                        """),
                arguments(HUBS, """
                        {"hubId":"h","name":"аб","type":"SCENARIO_ADDED",
                         "conditions":[{"sensorId":"s","type":"MOTION","operation":"EQUALS","value":1}],
                         "actions":[{"sensorId":"a","type":"ACTIVATE"}]}
                        """),
                arguments(HUBS, """
                        {"hubId":"h","name":"Автоматическое освещение","type":"SCENARIO_ADDED",
                         "actions":[{"sensorId":"a","type":"ACTIVATE"}]}
                        """),
                arguments(HUBS, """
                        {"hubId":"h","name":"Автоматическое освещение","type":"SCENARIO_ADDED",
                         "conditions":[{"sensorId":"s","type":"MOTION","operation":"EQUALS","value":1}]}
                        """),
                arguments(HUBS, """
                        {"hubId":"h","name":"Автоматическое освещение","type":"SCENARIO_ADDED",
                         "conditions":[{"sensorId":"s","type":"MOTION"}],
                         "actions":[{"sensorId":"a","type":"ACTIVATE"}]}
                        """),
                arguments(HUBS, """
                        {"hubId":"h","name":"Автоматическое освещение","type":"SCENARIO_ADDED",
                         "conditions":[{"sensorId":"s","type":"MOTION","operation":"EQUALS","value":1}],
                         "actions":[{"type":"ACTIVATE"}]}
                        """),
                arguments(HUBS, SWITCH));
    }

    @Test
    void rejectsGet() throws Exception {
        mockMvc.perform(get(SENSORS)).andExpect(status().isMethodNotAllowed());
        verifyNoInteractions(service);
    }

    @Test
    void rejectsPlainText() throws Exception {
        mockMvc.perform(post(SENSORS).contentType(MediaType.TEXT_PLAIN).content(SWITCH))
                .andExpect(status().isUnsupportedMediaType());
        verifyNoInteractions(service);
    }

    @Test
    void waitsForServiceCompletion() throws Exception {
        CompletableFuture<Void> pending = new CompletableFuture<>();
        when(service.collectSensorEvent(any())).thenReturn(pending);

        MvcResult result = start(SENSORS, SWITCH);

        assertThatIllegalStateException().isThrownBy(() -> result.getAsyncResult(0));
        pending.complete(null);
        assertSuccess(result);
    }

    @ParameterizedTest
    @MethodSource("failures")
    void handlesAsyncKafkaFailure(KafkaException failure, int expectedStatus) throws Exception {
        CompletableFuture<Object> send = new CompletableFuture<>();
        when(service.collectSensorEvent(any())).thenReturn(send.thenApply(metadata -> null));

        MvcResult result = start(SENSORS, SWITCH);
        send.completeExceptionally(failure);

        assertThat(result.getAsyncResult(0)).isSameAs(failure);
        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().is(expectedStatus))
                .andExpect(content().string(""));
    }

    static Stream<Arguments> failures() {
        return Stream.of(
                arguments(new TimeoutException("timeout"), 503),
                arguments(new NetworkException("network"), 503),
                arguments(new SerializationException("serialization"), 500),
                arguments(new KafkaException("internal"), 500));
    }

    private MvcResult start(String path, String json) throws Exception {
        return mockMvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(request().asyncStarted())
                .andReturn();
    }

    private void assertSuccess(MvcResult result) throws Exception {
        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isOk())
                .andExpect(content().string(""));
    }
}
