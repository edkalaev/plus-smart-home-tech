package ru.yandex.practicum.analyzer;

import io.grpc.Status;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DataAccessResourceFailureException;
import ru.yandex.practicum.analyzer.config.AnalyzerKafkaProperties;
import ru.yandex.practicum.analyzer.config.AnalyzerKafkaProperties.ConsumerSettings;
import ru.yandex.practicum.analyzer.processor.HubEventProcessor;
import ru.yandex.practicum.analyzer.processor.SnapshotProcessor;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.analyzer.service.SensorService;
import ru.yandex.practicum.analyzer.service.SnapshotService;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@Timeout(15)
class AnalyzerProcessorsTest {
    private static final Duration POLL = Duration.ofMillis(50);
    private static final TopicPartition HUBS = new TopicPartition("hubs", 0);
    private static final TopicPartition FIRST = new TopicPartition("snapshots", 0);
    private static final TopicPartition SECOND = new TopicPartition("snapshots", 1);
    private final AnalyzerKafkaProperties properties = new AnalyzerKafkaProperties("broker",
            new AnalyzerKafkaProperties.Topics(HUBS.topic(), FIRST.topic()),
            new AnalyzerKafkaProperties.Consumers(settings("h"), settings("s")));
    private final Consumer<String, HubEventAvro> hubConsumer = mock();
    private final Consumer<String, SensorsSnapshotAvro> snapshotConsumer = mock();
    private final SensorService sensors = mock();
    private final ScenarioService scenarios = mock();
    private final SnapshotService service = mock();
    private final HubEventProcessor hubs = new HubEventProcessor(() -> hubConsumer, properties, sensors, scenarios);
    private final SnapshotProcessor snapshots = new SnapshotProcessor(() -> snapshotConsumer, properties, service);
    private final SensorsSnapshotAvro first = new SensorsSnapshotAvro("a", Instant.EPOCH, Map.of());
    private final SensorsSnapshotAvro second = new SensorsSnapshotAvro("b", Instant.EPOCH, Map.of());
    private final SensorsSnapshotAvro third = new SensorsSnapshotAvro("c", Instant.EPOCH, Map.of());

    @Test
    void dispatchesAllHubEventsInOrderAndCommitsEachOne() {
        var add = new DeviceAddedEventAvro();
        var remove = new DeviceRemovedEventAvro();
        var create = new ScenarioAddedEventAvro();
        var delete = new ScenarioRemovedEventAvro();
        when(hubConsumer.poll(POLL)).thenReturn(new ConsumerRecords<>(Map.of(HUBS, List.of(
                hub(6, add), hub(7, create), hub(8, delete), hub(9, remove)))))
                .thenAnswer(call -> {
                    hubs.stop();
                    throw new WakeupException();
                });

        hubs.run();

        var order = inOrder(hubConsumer, sensors, scenarios);
        order.verify(hubConsumer).subscribe(List.of("hubs"));
        order.verify(sensors).addSensor("home", add);
        order.verify(hubConsumer).commitSync(offset(HUBS, 7));
        order.verify(scenarios).addScenario("home", create);
        order.verify(hubConsumer).commitSync(offset(HUBS, 8));
        order.verify(scenarios).removeScenario("home", delete);
        order.verify(hubConsumer).commitSync(offset(HUBS, 9));
        order.verify(sensors).removeSensor("home", remove);
        order.verify(hubConsumer).commitSync(offset(HUBS, 10));
        order.verify(hubConsumer).wakeup();
        order.verify(hubConsumer).close();
        verify(hubConsumer, times(2)).poll(POLL);
        verifyNoMoreInteractions(hubConsumer, sensors, scenarios);
    }

    @Test
    void pollsAgainAfterEmptyBatchAndCommitsOnlyCurrentPartition() {
        var batch = new LinkedHashMap<TopicPartition, List<ConsumerRecord<String, SensorsSnapshotAvro>>>();
        batch.put(FIRST, List.of(snapshot(FIRST, 40, first), snapshot(FIRST, 42, second)));
        batch.put(SECOND, List.of(snapshot(SECOND, 5, third)));
        when(snapshotConsumer.poll(POLL)).thenReturn(ConsumerRecords.empty())
                .thenReturn(new ConsumerRecords<>(batch)).thenAnswer(call -> {
                    snapshots.stop();
                    throw new WakeupException();
                });

        snapshots.start();

        var order = inOrder(snapshotConsumer, service);
        order.verify(snapshotConsumer).subscribe(List.of("snapshots"));
        order.verify(snapshotConsumer, times(2)).poll(POLL);
        order.verify(service).process(first);
        order.verify(snapshotConsumer).commitSync(offset(FIRST, 41));
        order.verify(service).process(second);
        order.verify(snapshotConsumer).commitSync(offset(FIRST, 43));
        order.verify(service).process(third);
        order.verify(snapshotConsumer).commitSync(offset(SECOND, 6));
        order.verify(snapshotConsumer).poll(POLL);
        order.verify(snapshotConsumer).wakeup();
        order.verify(snapshotConsumer).close();
        verifyNoMoreInteractions(snapshotConsumer, service);
    }

    @Test
    void databaseFailureLeavesFailedAndFollowingHubEventsUncommitted() {
        var add = new DeviceAddedEventAvro();
        var failure = new DataAccessResourceFailureException("offline");
        when(hubConsumer.poll(POLL)).thenReturn(new ConsumerRecords<>(Map.of(HUBS, List.of(
                hub(0, add), hub(1, new ScenarioAddedEventAvro())))));
        doThrow(failure).when(sensors).addSensor("home", add);

        assertThatThrownBy(hubs::run).isSameAs(failure);

        verifyNoInteractions(scenarios);
        verify(hubConsumer, never()).commitSync(anyMap());
        verify(hubConsumer, never()).commitSync();
        verify(hubConsumer).close();
    }

    @Test
    void rpcFailureCommitsOnlySuccessfulPrefixWithoutRetry() {
        var failure = Status.UNAVAILABLE.asRuntimeException();
        when(snapshotConsumer.poll(POLL)).thenReturn(snapshotBatch());
        doThrow(failure).when(service).process(second);

        assertThatThrownBy(snapshots::start).isSameAs(failure);

        verify(service).process(first);
        verify(service).process(second);
        verify(snapshotConsumer).subscribe(List.of("snapshots"));
        verify(snapshotConsumer).poll(POLL);
        verify(snapshotConsumer).commitSync(offset(FIRST, 1));
        verify(snapshotConsumer).close();
        verifyNoMoreInteractions(snapshotConsumer, service);
    }

    @Test
    void failedCommitStopsBatchWithoutRepeatingAction() {
        var failure = new CommitFailedException();
        when(snapshotConsumer.poll(POLL)).thenReturn(snapshotBatch());
        doThrow(failure).when(snapshotConsumer).commitSync(anyMap());

        assertThatThrownBy(snapshots::start).isSameAs(failure);

        verify(service).process(first);
        verifyNoMoreInteractions(service);
        verify(snapshotConsumer).commitSync(anyMap());
        verify(snapshotConsumer, never()).commitSync();
        verify(snapshotConsumer).close();
    }

    @Test
    void shutdownDuringProcessingFinishesOnlyCurrentRecord() {
        when(snapshotConsumer.poll(POLL)).thenReturn(snapshotBatch());
        doAnswer(call -> {
            snapshots.stop();
            return null;
        }).when(service).process(first);

        snapshots.start();

        verify(service).process(first);
        verifyNoMoreInteractions(service);
        verify(snapshotConsumer, never()).wakeup();
        verify(snapshotConsumer).commitSync(offset(FIRST, 1));
        verify(snapshotConsumer, times(1)).commitSync(anyMap());
        verify(snapshotConsumer).close();
    }

    @Test
    void stopBeforeStartupNeverOpensConsumers() {
        hubs.stop();
        snapshots.stop();
        hubs.run();
        snapshots.start();

        verifyNoInteractions(hubConsumer, snapshotConsumer);
    }

    @Test
    void refusesAutomaticCommits() {
        var automatic = new ConsumerSettings("unsafe", true, "earliest", 1, 300000, POLL);
        var unsafe = new AnalyzerKafkaProperties("broker", properties.topics(),
                new AnalyzerKafkaProperties.Consumers(settings("h"), automatic));

        assertThatThrownBy(() -> new SnapshotProcessor(() -> snapshotConsumer, unsafe, service))
                .isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(snapshotConsumer);
    }

    @Test
    void unexpectedWakeupIsFatal() {
        when(hubConsumer.poll(POLL)).thenThrow(new WakeupException());

        assertThatThrownBy(hubs::run).isInstanceOf(WakeupException.class);

        verify(hubConsumer).close();
    }

    @Test
    void contextCloseWakesBothPollsAndClosesConsumersOnTheirOwners() throws Exception {
        var ready = new CountDownLatch(2);
        var hubOwner = blockPoll(hubConsumer, ready);
        var snapshotOwner = blockPoll(snapshotConsumer, ready);
        try (var context = context()) {
            var task = new FutureTask<Void>(() -> {
                AnalyzerApplication.runProcessors(context);
                return null;
            });
            var main = Thread.ofPlatform().daemon().start(task);
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            context.close();
            task.get(5, TimeUnit.SECONDS);
            assertThat(snapshotOwner.get()).isSameAs(main);
            assertThat(hubOwner.get().getName()).isEqualTo("HubEventHandlerThread");
            assertThat(main.join(Duration.ofSeconds(2))).isTrue();
            assertThat(hubOwner.get().join(Duration.ofSeconds(2))).isTrue();
            verify(hubConsumer).wakeup();
            verify(snapshotConsumer).wakeup();
            verify(hubConsumer).close();
            verify(snapshotConsumer).close();
        }
    }

    @Test
    void hubFailureStopsSnapshotsAndReachesMainThread() {
        var ready = new CountDownLatch(1);
        blockPoll(snapshotConsumer, ready);
        var failure = new IllegalStateException("hub poll");
        when(hubConsumer.poll(POLL)).thenAnswer(call -> {
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            throw failure;
        });
        try (var context = context()) {
            assertThatThrownBy(() -> AnalyzerApplication.runProcessors(context)).hasCause(failure);
        }
        verify(snapshotConsumer).wakeup();
        verify(snapshotConsumer).close();
        verify(hubConsumer).close();
    }

    @Test
    void snapshotFailureStopsHubThread() {
        var ready = new CountDownLatch(1);
        blockPoll(hubConsumer, ready);
        var failure = new IllegalStateException("snapshot poll");
        when(snapshotConsumer.poll(POLL)).thenAnswer(call -> {
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            throw failure;
        });
        try (var context = context()) {
            assertThatThrownBy(() -> AnalyzerApplication.runProcessors(context)).isSameAs(failure);
        }
        verify(hubConsumer).wakeup();
        verify(hubConsumer).close();
        verify(snapshotConsumer).close();
    }

    private AnnotationConfigApplicationContext context() {
        var context = new AnnotationConfigApplicationContext();
        context.registerBean(AnalyzerKafkaProperties.class, () -> properties);
        context.registerBean(SensorService.class, () -> sensors);
        context.registerBean(ScenarioService.class, () -> scenarios);
        context.registerBean(SnapshotService.class, () -> service);
        context.registerBean(TestConsumers.class, () -> new TestConsumers(hubConsumer, snapshotConsumer));
        context.register(HubEventProcessor.class, SnapshotProcessor.class);
        context.refresh();
        return context;
    }

    private record TestConsumers(Consumer<String, HubEventAvro> hubs, Consumer<String, SensorsSnapshotAvro> snapshots) {
        @Bean(destroyMethod = "")
        Consumer<String, HubEventAvro> hubEventConsumer() {
            return hubs;
        }

        @Bean(destroyMethod = "")
        Consumer<String, SensorsSnapshotAvro> snapshotConsumer() {
            return snapshots;
        }
    }

    private AtomicReference<Thread> blockPoll(Consumer<String, ?> consumer, CountDownLatch ready) {
        var owner = new AtomicReference<Thread>();
        var wakeup = new CountDownLatch(1);
        when(consumer.poll(POLL)).thenAnswer(call -> {
            owner.set(Thread.currentThread());
            ready.countDown();
            assertThat(wakeup.await(5, TimeUnit.SECONDS)).isTrue();
            throw new WakeupException();
        });
        doAnswer(call -> {
            wakeup.countDown();
            return null;
        }).when(consumer).wakeup();
        doAnswer(call -> {
            assertThat(Thread.currentThread()).isSameAs(owner.get());
            return null;
        }).when(consumer).close();
        return owner;
    }

    private ConsumerSettings settings(String group) {
        return new ConsumerSettings(group, false, "earliest", 10, 300000, POLL);
    }

    private ConsumerRecord<String, HubEventAvro> hub(long offset, Object payload) {
        return new ConsumerRecord<>(HUBS.topic(), HUBS.partition(), offset, "home",
                new HubEventAvro("home", Instant.EPOCH, payload));
    }

    private ConsumerRecords<String, SensorsSnapshotAvro> snapshotBatch() {
        return new ConsumerRecords<>(Map.of(FIRST, List.of(
                snapshot(FIRST, 0, first), snapshot(FIRST, 1, second), snapshot(FIRST, 2, third))));
    }

    private ConsumerRecord<String, SensorsSnapshotAvro> snapshot(TopicPartition partition, long offset,
                                                               SensorsSnapshotAvro value) {
        return new ConsumerRecord<>(partition.topic(), partition.partition(), offset, value.getHubId(), value);
    }

    private Map<TopicPartition, OffsetAndMetadata> offset(TopicPartition partition, long offset) {
        return Map.of(partition, new OffsetAndMetadata(offset));
    }
}
