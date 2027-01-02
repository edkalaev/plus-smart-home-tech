package ru.yandex.practicum.collector.handler.hub;

import lombok.RequiredArgsConstructor;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.collector.service.EventService;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@RequiredArgsConstructor
abstract class BaseHubEventHandler implements HubEventHandler {
    private final EventService eventService;

    @Override
    public final CompletableFuture<Void> handle(HubEventProto event) {
        if (event.getPayloadCase() != getMessageType()) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(
                    "Expected " + getMessageType() + ", got " + event.getPayloadCase()));
        }

        try {
            var timestamp = event.getTimestamp();
            Instant time = Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
            HubEventAvro avro = new HubEventAvro(event.getHubId(), time, mapPayload(event));
            return eventService.collectHubEventAvro(avro);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    protected abstract SpecificRecord mapPayload(HubEventProto event);
}
