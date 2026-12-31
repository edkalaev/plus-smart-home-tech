package ru.yandex.practicum.aggregator;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.aggregator.config.AggregatorKafkaProperties;
import ru.yandex.practicum.aggregator.service.SnapshotService;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AggregationStarterTest {
    private static final Duration TIMEOUT = Duration.ofMillis(123);
    private static final Instant TIME = Instant.parse("2026-01-01T10:00:00.123Z");
    private static final TopicPartition INPUT = new TopicPartition("input", 0);

    @Mock
    private Consumer<String, SensorEventAvro> consumer;
    @Mock
    private Producer<String, SensorsSnapshotAvro> producer;
    @Mock
    private Future<RecordMetadata> first;
    @Mock
    private Future<RecordMetadata> second;

    private final SnapshotService service = new SnapshotService();
    private final SensorEventAvro on = new SensorEventAvro("A", "hub", TIME, new SwitchSensorAvro(true));
    private final SensorEventAvro off = new SensorEventAvro("A", "hub", TIME.plusSeconds(1), new SwitchSensorAvro(false));
    private AggregationStarter starter;

    @BeforeEach
    void setUp() {
        var properties = new AggregatorKafkaProperties("localhost:9092",
                new AggregatorKafkaProperties.Topics(INPUT.topic(), "output"),
                new AggregatorKafkaProperties.Consumer("group", false, "earliest", 100, TIMEOUT),
                new AggregatorKafkaProperties.Producer("all", true));
        starter = new AggregationStarter(consumer, producer, service, properties);
    }

    @Test
    void continuesAfterEmptyPollAndClosesOnceOnWakeup() {
        pollThenStop();

        starter.start();
        starter.shutdown();

        var order = inOrder(consumer, producer);
        order.verify(consumer).subscribe(List.of(INPUT.topic()));
        order.verify(consumer, times(2)).poll(TIMEOUT);
        order.verify(consumer).wakeup();
        order.verify(producer).flush();
        order.verify(consumer).close();
        order.verify(producer).close();
        verify(producer, never()).send(any());
        verify(consumer, never()).commitSync();
        verifyClosedOnce();
    }

    @Test
    void sendsEachVersionImmediatelyAndWaitsForBothBeforeOneCommit() throws Exception {
        pollThenStop(on, on, off);
        List<SensorsSnapshotAvro> versions = new ArrayList<>();
        when(producer.send(any())).thenAnswer(call -> {
            ProducerRecord<String, SensorsSnapshotAvro> message = call.getArgument(0);
            assertThat(message.topic()).isEqualTo("output");
            assertThat(message.key()).isEqualTo("hub");
            assertThat(message.timestamp()).isEqualTo(message.value().getTimestamp().toEpochMilli());
            versions.add(SensorsSnapshotAvro.newBuilder(message.value()).build());
            return versions.size() == 1 ? first : second;
        });

        starter.start();

        assertThat(versions).extracting(SensorsSnapshotAvro::getTimestamp).containsExactly(TIME, off.getTimestamp());
        assertThat(versions).extracting(s -> s.getSensorsState().get("A").getData())
                .containsExactly(on.getPayload(), off.getPayload());
        var order = inOrder(producer, first, second, consumer);
        order.verify(producer, times(2)).send(any());
        order.verify(first).get();
        order.verify(second).get();
        order.verify(consumer).commitSync();
        verify(consumer).commitSync();
    }

    @Test
    void commitsDuplicateOnlyBatchWithoutSending() {
        service.updateState(on);
        pollThenStop(on, on);

        starter.start();

        verify(producer, never()).send(any());
        verify(consumer).commitSync();
    }

    @Test
    void stopsOnSynchronousSendFailure() {
        pollThenStop(on, off);
        var error = new KafkaException("send");
        when(producer.send(any())).thenThrow(error);

        assertThatThrownBy(starter::start).isSameAs(error);

        verify(producer).send(any());
        verifyFailedBatch();
    }

    @Test
    void checksRemainingSendsAfterDeliveryFailure() throws Exception {
        pollThenStop(on, off);
        var error = new KafkaException("delivery");
        when(producer.send(any())).thenReturn(CompletableFuture.failedFuture(error)).thenReturn(second);

        assertThatThrownBy(starter::start).hasCause(error);

        verify(second).get();
        verifyFailedBatch();
    }

    @Test
    void drainsPreviousSendOnProcessingFailureInMiddleOfBatch() throws Exception {
        pollThenStop(on, null, off);
        when(producer.send(any())).thenReturn(first);

        assertThatThrownBy(starter::start).isInstanceOf(NullPointerException.class);

        verify(producer).send(any());
        verify(first).get();
        verifyFailedBatch();
    }

    @Test
    void restoresInterruptWithoutCommitting() throws Exception {
        pollThenStop(on);
        when(producer.send(any())).thenReturn(first);
        when(first.get()).thenThrow(new InterruptedException());

        try {
            assertThatThrownBy(starter::start).hasCauseInstanceOf(InterruptedException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        verifyFailedBatch();
    }

    @Test
    void flushesBeforeFinalCommitAndHandlesPendingWakeup() throws Exception {
        pollThenStop(on);
        when(producer.send(any())).thenAnswer(call -> {
            starter.shutdown();
            return first;
        });
        doThrow(new WakeupException()).doNothing().when(consumer).commitSync();

        starter.start();

        var order = inOrder(consumer, first, producer);
        order.verify(first).get();
        order.verify(producer).flush();
        order.verify(consumer, times(2)).commitSync();
        order.verify(consumer).close();
        order.verify(producer).close();
        verify(consumer).poll(TIMEOUT);
    }

    @Test
    void shutdownThreadWakesPollAndWaitsForOwnerToCloseClients() throws Exception {
        var owner = Thread.currentThread();
        var wakeup = new CountDownLatch(1);
        var shutdown = Thread.ofPlatform().daemon().unstarted(starter::shutdown);
        doAnswer(call -> {
            wakeup.countDown();
            return null;
        }).when(consumer).wakeup();
        when(consumer.poll(TIMEOUT)).thenAnswer(call -> {
            shutdown.start();
            assertThat(wakeup.await(5, TimeUnit.SECONDS)).isTrue();
            throw new WakeupException();
        });
        doAnswer(call -> {
            assertThat(Thread.currentThread()).isSameAs(owner);
            assertThat(shutdown.isAlive()).isTrue();
            return null;
        }).when(consumer).close();

        starter.start();

        assertThat(shutdown.join(Duration.ofSeconds(5))).isTrue();
        verifyClosedOnce();
    }

    @Test
    void preservesProcessingErrorWhenFlushAlsoFails() {
        pollThenStop(on);
        var error = new KafkaException("send");
        var flushError = new KafkaException("flush");
        when(producer.send(any())).thenThrow(error);
        doThrow(flushError).when(producer).flush();

        assertThatThrownBy(starter::start).isSameAs(error).hasSuppressedException(flushError);

        verifyFailedBatch();
    }

    @Test
    void propagatesUnexpectedWakeup() {
        when(consumer.poll(TIMEOUT)).thenThrow(new WakeupException());

        assertThatThrownBy(starter::start).isInstanceOf(WakeupException.class);

        verifyFailedBatch();
    }

    @Test
    void stopsAfterCommitFailure() {
        service.updateState(on);
        pollThenStop(on);
        var error = new KafkaException("commit");
        doThrow(error).when(consumer).commitSync();

        assertThatThrownBy(starter::start).isSameAs(error);

        verify(consumer).poll(TIMEOUT);
        verify(consumer).commitSync();
        verifyClosedOnce();
    }

    @Test
    void closesBothClientsOnFlushFailure() {
        pollThenStop();
        var error = new KafkaException("flush");
        doThrow(error).when(producer).flush();

        assertThatThrownBy(starter::start).isSameAs(error);

        verifyClosedOnce();
    }

    @Test
    void closesProducerEvenWhenConsumerCloseFails() {
        pollThenStop();
        var error = new KafkaException("close");
        doThrow(error).when(consumer).close();

        assertThatThrownBy(starter::start).isSameAs(error);

        verifyClosedOnce();
    }

    private void pollThenStop(SensorEventAvro... events) {
        List<ConsumerRecord<String, SensorEventAvro>> records = new ArrayList<>();
        for (var event : events) {
            records.add(new ConsumerRecord<>(INPUT.topic(), INPUT.partition(), records.size(), "key", event));
        }
        when(consumer.poll(TIMEOUT)).thenReturn(new ConsumerRecords<>(Map.of(INPUT, records)))
                .thenAnswer(call -> {
                    starter.shutdown();
                    throw new WakeupException();
                }).thenThrow(new AssertionError("Unexpected poll after shutdown"));
    }

    private void verifyFailedBatch() {
        verify(consumer).poll(TIMEOUT);
        verify(consumer, never()).commitSync();
        verifyClosedOnce();
    }

    private void verifyClosedOnce() {
        verify(producer).flush();
        verify(consumer).close();
        verify(producer).close();
    }
}
