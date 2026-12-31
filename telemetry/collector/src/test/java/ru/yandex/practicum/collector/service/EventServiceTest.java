package ru.yandex.practicum.collector.service;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.collector.exception.DuplicateScenarioException;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class EventServiceTest {
    @Mock
    private KafkaEventProducer producer;
    @Mock
    private RecordMetadata metadata;
    @InjectMocks
    private EventService service;

    @Test
    void completesHubEventOnlyAfterAcknowledgement() {
        HubEventAvro avro = new HubEventAvro("hub-1", Instant.EPOCH, new DeviceRemovedEventAvro("device"));
        CompletableFuture<RecordMetadata> send = new CompletableFuture<>();
        when(producer.sendHubEvent(avro)).thenReturn(send);

        CompletableFuture<Void> result = service.collectHubEventAvro(avro);

        verify(producer).sendHubEvent(same(avro));
        verifyNoMoreInteractions(producer);
        assertThat(result).isNotDone();
        send.complete(metadata);
        assertThat(result).isCompletedWithValue(null);
    }

    @Test
    void propagatesHubSendFailure() {
        HubEventAvro avro = new HubEventAvro("hub-1", Instant.EPOCH, new DeviceRemovedEventAvro("device"));
        TimeoutException failure = new TimeoutException("timeout");
        when(producer.sendHubEvent(avro)).thenReturn(CompletableFuture.failedFuture(failure));

        CompletableFuture<Void> result = service.collectHubEventAvro(avro);

        assertThat(result).isCompletedExceptionally();
        assertThat(result.exceptionNow()).isSameAs(failure);
    }

    @Test
    void onlyOneConcurrentAdditionReachesProducer() {
        HubEventAvro avro = addition();
        CompletableFuture<RecordMetadata> send = new CompletableFuture<>();
        when(producer.sendHubEvent(avro)).thenReturn(send);

        CyclicBarrier start = new CyclicBarrier(2);
        var results = Stream.of(1, 2).parallel().map(i -> {
            try {
                start.await(5, TimeUnit.SECONDS);
                assertThat(service.collectHubEventAvro(avro)).isNotDone();
                return true;
            } catch (DuplicateScenarioException e) {
                return false;
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }).toList();

        assertThat(results).containsExactlyInAnyOrder(true, false);
        verify(producer).sendHubEvent(avro);
        send.complete(metadata);
    }

    @Test
    void retriesAfterSynchronousProducerFailures() {
        HubEventAvro avro = addition();
        TimeoutException sendFailure = new TimeoutException("timeout");
        when(producer.sendHubEvent(avro)).thenThrow(sendFailure).thenReturn(CompletableFuture.completedFuture(metadata));

        assertThatThrownBy(() -> service.collectHubEventAvro(avro)).isSameAs(sendFailure);
        assertThat(service.collectHubEventAvro(avro)).isCompletedWithValue(null);
    }

    @Test
    void removalWaitsForPendingAdditionAndLateRemovalCannotClearNewAddition() {
        HubEventAvro added = addition();
        HubEventAvro removed = new HubEventAvro("hub-1", Instant.EPOCH, new ScenarioRemovedEventAvro("Night"));
        CompletableFuture<RecordMetadata> adding = new CompletableFuture<>();
        CompletableFuture<RecordMetadata> removing = new CompletableFuture<>();
        CompletableFuture<RecordMetadata> lateRemoval = new CompletableFuture<>();
        when(producer.sendHubEvent(same(added))).thenReturn(adding)
                .thenReturn(CompletableFuture.completedFuture(metadata));
        when(producer.sendHubEvent(same(removed))).thenReturn(removing).thenReturn(lateRemoval);

        CompletableFuture<Void> first = service.collectHubEventAvro(added);
        CompletableFuture<Void> removal = service.collectHubEventAvro(removed);
        verify(producer, never()).sendHubEvent(same(removed));
        assertThat(removal).isNotDone();
        adding.complete(metadata);
        assertThat(first).isCompletedWithValue(null);
        CompletableFuture<Void> secondRemoval = service.collectHubEventAvro(removed);
        removing.complete(metadata);
        assertThat(removal).isCompletedWithValue(null);
        assertThat(service.collectHubEventAvro(added)).isCompletedWithValue(null);
        lateRemoval.complete(metadata);
        assertThat(secondRemoval).isCompletedWithValue(null);
        assertThatThrownBy(() -> service.collectHubEventAvro(added)).isInstanceOf(DuplicateScenarioException.class);
    }

    private HubEventAvro addition() {
        return new HubEventAvro("hub-1", Instant.EPOCH, new ScenarioAddedEventAvro("Night", List.of(), List.of()));
    }
}
