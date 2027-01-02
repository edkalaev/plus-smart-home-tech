package ru.yandex.practicum.analyzer.service;

import jakarta.persistence.EntityManagerFactory;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.hibernate.SessionFactory;
import org.hibernate.stat.Statistics;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.context.annotation.Import;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import ru.yandex.practicum.analyzer.config.AnalyzerKafkaProperties;
import ru.yandex.practicum.analyzer.config.AnalyzerKafkaProperties.ConsumerSettings;
import ru.yandex.practicum.analyzer.dto.DeviceCommand;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.model.enums.ActionType;
import ru.yandex.practicum.analyzer.processor.SnapshotProcessor;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@DataJpaTest(properties = "spring.jpa.properties.hibernate.generate_statistics=true")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({ScenarioService.class, ScenarioDeletionService.class, SensorService.class,
        ScenarioEvaluator.class, ScenarioCommandService.class, SnapshotService.class})
@EnabledIfEnvironmentVariable(named = "RUN_POSTGRES_TESTS", matches = "true")
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class SnapshotPostgresTest {
    @Autowired
    private SnapshotService snapshots;
    @Autowired
    private ScenarioService scenarios;
    @Autowired
    private SensorRepository sensors;
    @Autowired
    private SensorService sensorService;
    @Autowired
    private EntityManagerFactory entityManagerFactory;
    @Autowired
    private ScenarioCommandService commands;
    @SpyBean
    private ScenarioEvaluator evaluator;
    @MockBean
    private HubRouterClient client;

    private final String hub = UUID.randomUUID().toString();
    private final String otherHub = UUID.randomUUID().toString();
    private final String thermometer = hub + "-thermometer";
    private final String heater = hub + "-heater";
    private final String fan = hub + "-fan";
    private final String otherSensor = otherHub + "-sensor";
    private Statistics statistics;

    @BeforeEach
    void setUp() {
        sensors.saveAll(List.of(new Sensor(thermometer, hub), new Sensor(heater, hub),
                new Sensor(fan, hub), new Sensor(otherSensor, otherHub)));
        addScenario(hub, "morning", thermometer, heater, fan, 25);
        addScenario(hub, "evening", thermometer, heater, fan, 23);
        addScenario(hub, "cold", thermometer, heater, fan, 18);
        addScenario(otherHub, "foreign", otherSensor, otherSensor, otherSensor, 25);
        statistics = entityManagerFactory.unwrap(SessionFactory.class).getStatistics();
        statistics.clear();
    }

    @AfterEach
    void cleanUp() {
        for (String id : List.of(thermometer, heater, fan)) {
            sensorService.removeSensor(hub, new DeviceRemovedEventAvro(id));
        }
        sensorService.removeSensor(otherHub, new DeviceRemovedEventAvro(otherSensor));
    }

    @Test
    void loadsOnlyThisHubInTwoQueriesAndSendsEachActionOnceOutsideTransaction() {
        List<DeviceCommand> sent = new ArrayList<>();
        doAnswer(invocation -> {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            sent.add(invocation.getArgument(0));
            return null;
        }).when(client).sendAction(any());

        Instant before = Instant.now();
        snapshots.process(snapshot(20));
        Instant after = Instant.now();

        assertThat(statistics.getPrepareStatementCount()).isEqualTo(2);
        assertThat(statistics.getEntityStatistics(Scenario.class.getName()).getLoadCount()).isEqualTo(3);
        assertThat(sent).allSatisfy(command -> {
            assertThat(command.hubId()).isEqualTo(hub);
            assertThat(command.timestamp()).isBetween(before, after);
        });
        assertThat(sent).extracting(DeviceCommand::scenarioName, DeviceCommand::sensorId,
                        DeviceCommand::type, DeviceCommand::value)
                .containsExactlyInAnyOrder(
                        tuple("morning", heater, ActionType.ACTIVATE, null),
                        tuple("morning", fan, ActionType.SET_VALUE, 0),
                        tuple("evening", heater, ActionType.ACTIVATE, null),
                        tuple("evening", fan, ActionType.SET_VALUE, 0));
    }

    @Test
    void commitsSnapshotWithoutActionBeforeScenarioCommit(@Autowired PlatformTransactionManager transactions) {
        for (String name : List.of("morning", "evening", "cold")) {
            scenarios.removeScenario(hub, new ScenarioRemovedEventAvro(name));
        }
        var scenario = new ScenarioAddedEventAvro("bedroom", List.of(
                new ScenarioConditionAvro(thermometer, ConditionTypeAvro.TEMPERATURE, ConditionOperationAvro.LOWER_THAN, 15)
        ), List.of(new DeviceActionAvro(heater, ActionTypeAvro.ACTIVATE, null)));
        var partition = new TopicPartition("snapshots", 0);
        Consumer<String, SensorsSnapshotAvro> consumer = mock();
        var processor = new SnapshotProcessor(() -> consumer, kafkaProperties(), snapshots);
        var record = new ConsumerRecord<>(partition.topic(), partition.partition(), 5L, hub, snapshot(8));
        when(consumer.poll(any(Duration.class)))
                .thenReturn(new ConsumerRecords<>(Map.of(partition, List.of(record))))
                .thenAnswer(call -> {
                    processor.stop();
                    throw new WakeupException();
                });

        new TransactionTemplate(transactions).executeWithoutResult(status -> {
            scenarios.addScenario(hub, scenario);
            status.flush();
            // The reader uses a separate connection and must finish before the writer commits.
            CompletableFuture.runAsync(processor::start).orTimeout(10, TimeUnit.SECONDS).join();
            verify(consumer).commitSync(Map.of(partition, new OffsetAndMetadata(6L)));
            verify(client, never()).sendAction(any());
        });

        snapshots.process(snapshot(8));

        verify(client).sendAction(argThat(command -> hub.equals(command.hubId())
                && "bedroom".equals(command.scenarioName()) && heater.equals(command.sensorId())
                && command.type() == ActionType.ACTIVATE));
        verify(client).sendAction(any());
    }

    private AnalyzerKafkaProperties kafkaProperties() {
        var hubs = new ConsumerSettings("h", false, "earliest", 10, 300000, Duration.ofMillis(50));
        var snapshots = new ConsumerSettings("s", false, "earliest", 1, 300000, Duration.ofMillis(50));
        return new AnalyzerKafkaProperties("broker", new AnalyzerKafkaProperties.Topics("hubs", "snapshots"),
                new AnalyzerKafkaProperties.Consumers(hubs, snapshots));
    }

    @Test
    void readsActionsFromSameSnapshotWhenScenarioChangesAfterConditionCheck() {
        var initial = snapshot(20);
        doAnswer(invocation -> {
            boolean matches = (boolean) invocation.callRealMethod();
            assertThat(matches).isTrue();
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isTrue();
            // Commit a lower temperature limit and swapped targets before the actions query.
            CompletableFuture.runAsync(() -> addScenario(hub, "morning", thermometer, fan, heater, 18))
                    .get(10, TimeUnit.SECONDS);
            return matches;
        }).when(evaluator).matches(argThat(scenario -> "morning".equals(scenario.getName())), same(initial));

        assertThat(commands.findCommands(initial))
                .filteredOn(command -> "morning".equals(command.scenarioName()))
                .extracting(DeviceCommand::sensorId, DeviceCommand::type)
                .containsExactlyInAnyOrder(tuple(heater, ActionType.ACTIVATE), tuple(fan, ActionType.SET_VALUE));

        assertThat(commands.findCommands(snapshot(20))).extracting(DeviceCommand::scenarioName)
                .doesNotContain("morning");
        assertThat(commands.findCommands(snapshot(15)))
                .filteredOn(command -> "morning".equals(command.scenarioName()))
                .extracting(DeviceCommand::sensorId, DeviceCommand::type)
                .containsExactlyInAnyOrder(tuple(fan, ActionType.ACTIVATE), tuple(heater, ActionType.SET_VALUE));
    }

    @Test
    void readsOnlyConditionsWhenNoScenarioMatches() {
        snapshots.process(snapshot(30));

        assertThat(statistics.getPrepareStatementCount()).isEqualTo(1);
        verifyNoInteractions(client);
    }

    private void addScenario(String hubId, String name, String source, String target, String regulator, int limit) {
        scenarios.addScenario(hubId, new ScenarioAddedEventAvro(name, List.of(
                new ScenarioConditionAvro(source, ConditionTypeAvro.TEMPERATURE, ConditionOperationAvro.GREATER_THAN, 5),
                new ScenarioConditionAvro(source, ConditionTypeAvro.TEMPERATURE, ConditionOperationAvro.LOWER_THAN, limit)
        ), List.of(
                new DeviceActionAvro(target, ActionTypeAvro.ACTIVATE, null),
                new DeviceActionAvro(regulator, ActionTypeAvro.SET_VALUE, 0))));
    }

    private SensorsSnapshotAvro snapshot(int temperature) {
        var state = new SensorStateAvro(Instant.EPOCH, new TemperatureSensorAvro(temperature, 32 + temperature * 9 / 5));
        return new SensorsSnapshotAvro(hub, Instant.EPOCH, Map.of(thermometer, state, otherSensor, state));
    }
}
