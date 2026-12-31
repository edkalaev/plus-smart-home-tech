package ru.yandex.practicum.collector.handler.sensor;

import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

import java.util.concurrent.CompletableFuture;

public interface SensorEventHandler {
    SensorEventProto.PayloadCase getMessageType();

    CompletableFuture<Void> handle(SensorEventProto event);
}
