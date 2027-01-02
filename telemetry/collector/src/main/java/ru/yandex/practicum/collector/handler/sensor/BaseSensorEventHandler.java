package ru.yandex.practicum.collector.handler.sensor;

import lombok.RequiredArgsConstructor;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@RequiredArgsConstructor
abstract class BaseSensorEventHandler implements SensorEventHandler {
    private final KafkaEventProducer producer;

    @Override
    public final CompletableFuture<Void> handle(SensorEventProto event) {
        if (event.getPayloadCase() != getMessageType()) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(
                    "Expected " + getMessageType() + ", got " + event.getPayloadCase()));
        }

        var timestamp = event.getTimestamp();
        Instant time = Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
        SensorEventAvro avro = new SensorEventAvro(event.getId(), event.getHubId(), time, mapPayload(event));
        return producer.sendSensorEvent(avro).thenApply(metadata -> null);
    }

    protected abstract SpecificRecord mapPayload(SensorEventProto event);
}
