package ru.yandex.practicum.collector.handler.hub;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.collector.exception.DuplicateScenarioException;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.model.hub.ScenarioAddedEvent;
import ru.yandex.practicum.collector.service.EventService;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioRemovedEventProto;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ScenarioUniquenessTest {
    @Mock
    private KafkaEventProducer producer;
    @Mock
    private RecordMetadata metadata;
    private EventService service;
    private ScenarioAddedEventHandler add;
    private ScenarioRemovedEventHandler remove;

    private final HubEventProto addition = HubEventProto.newBuilder().setHubId("hub-1")
            .setScenarioAdded(ScenarioAddedEventProto.newBuilder().setName("Night")).build();
    private final HubEventProto removal = HubEventProto.newBuilder().setHubId("hub-1")
            .setScenarioRemoved(ScenarioRemovedEventProto.newBuilder().setName("Night")).build();

    @BeforeEach
    void setUp() {
        service = new EventService(new SensorEventMapper(), new HubEventMapper(), producer);
        add = new ScenarioAddedEventHandler(service);
        remove = new ScenarioRemovedEventHandler(service);
    }

    @Test
    void rejectsDuplicateOnlyWithinSameHub() {
        when(producer.sendHubEvent(any())).thenReturn(CompletableFuture.completedFuture(metadata));

        assertThat(add.handle(addition)).isCompletedWithValue(null);
        assertDuplicate(add.handle(addition));
        assertThat(add.handle(addition.toBuilder().setHubId("hub-2").build())).isCompletedWithValue(null);
        verify(producer, times(2)).sendHubEvent(any());
    }

    @Test
    void sharesRegistryWithRestInBothDirections() {
        var rest = new ScenarioAddedEvent();
        rest.setHubId("hub-1");
        rest.setName("Night");
        rest.setConditions(List.of());
        rest.setActions(List.of());
        when(producer.sendHubEvent(any())).thenReturn(CompletableFuture.completedFuture(metadata));

        assertThat(service.collectHubEvent(rest)).isCompletedWithValue(null);
        assertDuplicate(add.handle(addition));
        assertThat(remove.handle(removal)).isCompletedWithValue(null);
        assertThat(add.handle(addition)).isCompletedWithValue(null);
        assertThatThrownBy(() -> service.collectHubEvent(rest)).isInstanceOf(DuplicateScenarioException.class);
        verify(producer, times(3)).sendHubEvent(any());
    }

    @Test
    void releasesNameOnlyAfterRemovalAcknowledgement() {
        CompletableFuture<RecordMetadata> removing = new CompletableFuture<>();
        var success = CompletableFuture.completedFuture(metadata);
        when(producer.sendHubEvent(any())).thenReturn(success).thenReturn(removing).thenReturn(success);

        assertThat(add.handle(addition)).isCompletedWithValue(null);
        var result = remove.handle(removal);
        assertThat(result).isNotDone();
        assertDuplicate(add.handle(addition));
        removing.complete(metadata);
        assertThat(result).isCompletedWithValue(null);
        assertThat(add.handle(addition)).isCompletedWithValue(null);
        verify(producer, times(3)).sendHubEvent(any());
    }

    @Test
    void propagatesFailedAdditionAndAllowsRetry() {
        CompletableFuture<RecordMetadata> sending = new CompletableFuture<>();
        when(producer.sendHubEvent(any())).thenReturn(sending).thenReturn(CompletableFuture.completedFuture(metadata));

        var result = add.handle(addition);
        assertThat(result).isNotDone();
        var failure = new TimeoutException("timeout");
        sending.completeExceptionally(failure);
        assertThat(result.exceptionNow()).isSameAs(failure);
        assertThat(add.handle(addition)).isCompletedWithValue(null);
        verify(producer, times(2)).sendHubEvent(any());
    }

    @Test
    void propagatesFailedRemovalAndKeepsNameReserved() {
        var failure = new TimeoutException("timeout");
        when(producer.sendHubEvent(any())).thenReturn(CompletableFuture.completedFuture(metadata))
                .thenReturn(CompletableFuture.failedFuture(failure));

        assertThat(add.handle(addition)).isCompletedWithValue(null);
        assertThat(remove.handle(removal).exceptionNow()).isSameAs(failure);
        assertDuplicate(add.handle(addition));
        verify(producer, times(2)).sendHubEvent(any());
    }

    @Test
    void onlyOneConcurrentAdditionReachesKafka() throws Exception {
        CompletableFuture<RecordMetadata> sending = new CompletableFuture<>();
        when(producer.sendHubEvent(any())).thenReturn(sending);
        var start = new CyclicBarrier(2);
        Callable<CompletableFuture<Void>> task = () -> {
            start.await(5, TimeUnit.SECONDS);
            return add.handle(addition);
        };

        try (var executor = Executors.newFixedThreadPool(2)) {
            var calls = executor.invokeAll(List.of(task, task));
            var results = List.of(calls.get(0).resultNow(), calls.get(1).resultNow());
            assertThat(results).filteredOn(CompletableFuture::isDone).singleElement()
                    .satisfies(this::assertDuplicate);
            verify(producer).sendHubEvent(any());
            sending.complete(metadata);
            assertThat(results).filteredOn(result -> !result.isCompletedExceptionally()).singleElement()
                    .satisfies(result -> assertThat(result).isCompletedWithValue(null));
        }
    }

    private void assertDuplicate(CompletableFuture<Void> result) {
        assertThat(result).isCompletedExceptionally();
        assertThat(result.exceptionNow()).isInstanceOf(DuplicateScenarioException.class);
    }
}
