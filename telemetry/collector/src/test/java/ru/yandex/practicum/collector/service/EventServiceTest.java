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
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.model.hub.DeviceRemovedEvent;
import ru.yandex.practicum.collector.model.hub.ScenarioAddedEvent;
import ru.yandex.practicum.collector.model.hub.ScenarioRemovedEvent;
import ru.yandex.practicum.collector.model.sensor.SwitchSensorEvent;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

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
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class EventServiceTest {
    @Mock
    private SensorEventMapper sensorMapper;
    @Mock
    private HubEventMapper hubMapper;
    @Mock
    private KafkaEventProducer producer;
    @Mock
    private RecordMetadata metadata;
    @InjectMocks
    private EventService service;

    private final SwitchSensorEvent sensor = new SwitchSensorEvent();
    private final DeviceRemovedEvent hub = new DeviceRemovedEvent();

    @Test
    void completesSensorEventOnlyAfterAcknowledgement() {
        SensorEventAvro avro = new SensorEventAvro();
        CompletableFuture<RecordMetadata> send = new CompletableFuture<>();
        when(sensorMapper.toAvro(sensor)).thenReturn(avro);
        when(producer.sendSensorEvent(avro)).thenReturn(send);

        CompletableFuture<Void> result = service.collectSensorEvent(sensor);

        verify(sensorMapper).toAvro(same(sensor));
        verify(producer).sendSensorEvent(same(avro));
        verifyNoMoreInteractions(producer);
        verifyNoInteractions(hubMapper);
        assertThat(result).isNotDone();
        send.complete(metadata);
        assertThat(result).isCompletedWithValue(null);
    }

    @Test
    void propagatesSensorSendFailure() {
        SensorEventAvro avro = new SensorEventAvro();
        TimeoutException failure = new TimeoutException("timeout");
        when(sensorMapper.toAvro(sensor)).thenReturn(avro);
        when(producer.sendSensorEvent(avro)).thenReturn(CompletableFuture.failedFuture(failure));

        CompletableFuture<Void> result = service.collectSensorEvent(sensor);

        assertThat(result).isCompletedExceptionally();
        assertThat(result.exceptionNow()).isSameAs(failure);
    }

    @Test
    void skipsProducerWhenSensorMappingFails() {
        IllegalArgumentException failure = new IllegalArgumentException();
        when(sensorMapper.toAvro(sensor)).thenThrow(failure);

        assertThatThrownBy(() -> service.collectSensorEvent(sensor)).isSameAs(failure);
        verifyNoInteractions(producer);
    }

    @Test
    void completesHubEventOnlyAfterAcknowledgement() {
        HubEventAvro avro = new HubEventAvro("hub-1", hub.getTimestamp(), new DeviceRemovedEventAvro("device"));
        CompletableFuture<RecordMetadata> send = new CompletableFuture<>();
        when(hubMapper.toAvro(hub)).thenReturn(avro);
        when(producer.sendHubEvent(avro)).thenReturn(send);

        CompletableFuture<Void> result = service.collectHubEvent(hub);

        verify(hubMapper).toAvro(same(hub));
        verify(producer).sendHubEvent(same(avro));
        verifyNoMoreInteractions(producer);
        verifyNoInteractions(sensorMapper);
        assertThat(result).isNotDone();
        send.complete(metadata);
        assertThat(result).isCompletedWithValue(null);
    }

    @Test
    void propagatesHubSendFailure() {
        HubEventAvro avro = new HubEventAvro("hub-1", hub.getTimestamp(), new DeviceRemovedEventAvro("device"));
        TimeoutException failure = new TimeoutException("timeout");
        when(hubMapper.toAvro(hub)).thenReturn(avro);
        when(producer.sendHubEvent(avro)).thenReturn(CompletableFuture.failedFuture(failure));

        CompletableFuture<Void> result = service.collectHubEvent(hub);

        assertThat(result).isCompletedExceptionally();
        assertThat(result.exceptionNow()).isSameAs(failure);
    }

    @Test
    void skipsProducerWhenHubMappingFails() {
        IllegalArgumentException failure = new IllegalArgumentException();
        when(hubMapper.toAvro(hub)).thenThrow(failure);

        assertThatThrownBy(() -> service.collectHubEvent(hub)).isSameAs(failure);
        verifyNoInteractions(producer);
    }

    @Test
    void onlyOneConcurrentAdditionReachesProducer() {
        ScenarioAddedEvent add = addition();
        HubEventAvro avro = new HubEventAvro(add.getHubId(), add.getTimestamp(),
                new ScenarioAddedEventAvro(add.getName(), List.of(), List.of()));
        CompletableFuture<RecordMetadata> send = new CompletableFuture<>();
        when(hubMapper.toAvro(add)).thenReturn(avro);
        when(producer.sendHubEvent(avro)).thenReturn(send);

        CyclicBarrier start = new CyclicBarrier(2);
        var results = Stream.of(1, 2).parallel().map(i -> {
            try {
                start.await(5, TimeUnit.SECONDS);
                assertThat(service.collectHubEvent(add)).isNotDone();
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
    void retriesAfterSynchronousMapperAndProducerFailures() {
        ScenarioAddedEvent add = addition();
        HubEventAvro avro = new HubEventAvro(add.getHubId(), add.getTimestamp(),
                new ScenarioAddedEventAvro(add.getName(), List.of(), List.of()));
        IllegalArgumentException mappingFailure = new IllegalArgumentException();
        TimeoutException sendFailure = new TimeoutException("timeout");
        when(hubMapper.toAvro(add)).thenThrow(mappingFailure).thenReturn(avro);
        when(producer.sendHubEvent(avro)).thenThrow(sendFailure).thenReturn(CompletableFuture.completedFuture(metadata));

        assertThatThrownBy(() -> service.collectHubEvent(add)).isSameAs(mappingFailure);
        verifyNoInteractions(producer);
        assertThatThrownBy(() -> service.collectHubEvent(add)).isSameAs(sendFailure);
        assertThat(service.collectHubEvent(add)).isCompletedWithValue(null);
    }

    @Test
    void removalWaitsForPendingAdditionAndLateRemovalCannotClearNewAddition() {
        ScenarioAddedEvent add = addition();
        ScenarioRemovedEvent remove = new ScenarioRemovedEvent();
        remove.setHubId(add.getHubId());
        remove.setName(add.getName());
        HubEventAvro added = new HubEventAvro(add.getHubId(), add.getTimestamp(),
                new ScenarioAddedEventAvro(add.getName(), List.of(), List.of()));
        HubEventAvro removed = new HubEventAvro(remove.getHubId(), remove.getTimestamp(),
                new ScenarioRemovedEventAvro(remove.getName()));
        CompletableFuture<RecordMetadata> adding = new CompletableFuture<>();
        CompletableFuture<RecordMetadata> removing = new CompletableFuture<>();
        CompletableFuture<RecordMetadata> lateRemoval = new CompletableFuture<>();
        when(hubMapper.toAvro(add)).thenReturn(added);
        when(hubMapper.toAvro(remove)).thenReturn(removed);
        when(producer.sendHubEvent(same(added))).thenReturn(adding)
                .thenReturn(CompletableFuture.completedFuture(metadata));
        when(producer.sendHubEvent(same(removed))).thenReturn(removing).thenReturn(lateRemoval);

        CompletableFuture<Void> first = service.collectHubEvent(add);
        CompletableFuture<Void> removal = service.collectHubEvent(remove);
        verify(producer, never()).sendHubEvent(same(removed));
        assertThat(removal).isNotDone();
        adding.complete(metadata);
        assertThat(first).isCompletedWithValue(null);
        CompletableFuture<Void> secondRemoval = service.collectHubEvent(remove);
        removing.complete(metadata);
        assertThat(removal).isCompletedWithValue(null);
        assertThat(service.collectHubEvent(add)).isCompletedWithValue(null);
        lateRemoval.complete(metadata);
        assertThat(secondRemoval).isCompletedWithValue(null);
        assertThatThrownBy(() -> service.collectHubEvent(add)).isInstanceOf(DuplicateScenarioException.class);
    }

    private ScenarioAddedEvent addition() {
        ScenarioAddedEvent event = new ScenarioAddedEvent();
        event.setHubId("hub-1");
        event.setName("Night");
        return event;
    }
}
