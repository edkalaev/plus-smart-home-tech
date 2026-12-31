package ru.yandex.practicum.collector.handler.hub;

import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;

import java.util.concurrent.CompletableFuture;

public interface HubEventHandler {
    HubEventProto.PayloadCase getMessageType();

    CompletableFuture<Void> handle(HubEventProto event);
}
