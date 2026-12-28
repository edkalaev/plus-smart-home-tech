package ru.yandex.practicum.collector.service;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.model.hub.DeviceRemovedEvent;
import ru.yandex.practicum.collector.model.sensor.SwitchSensorEvent;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.same;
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
        HubEventAvro avro = new HubEventAvro();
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
        HubEventAvro avro = new HubEventAvro();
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
}
