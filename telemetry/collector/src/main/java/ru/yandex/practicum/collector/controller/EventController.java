package ru.yandex.practicum.collector.controller;

import com.google.protobuf.Empty;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import net.devh.boot.grpc.server.service.GrpcService;
import org.apache.kafka.common.errors.RetriableException;
import ru.yandex.practicum.collector.exception.DuplicateScenarioException;
import ru.yandex.practicum.collector.handler.hub.HubEventHandler;
import ru.yandex.practicum.collector.handler.sensor.SensorEventHandler;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Function;
import java.util.stream.Collectors;

@GrpcService
public class EventController extends CollectorControllerGrpc.CollectorControllerImplBase {
    private final Map<SensorEventProto.PayloadCase, SensorEventHandler> sensorHandlers;
    private final Map<HubEventProto.PayloadCase, HubEventHandler> hubHandlers;

    public EventController(List<SensorEventHandler> sensors, List<HubEventHandler> hubs) {
        sensorHandlers = sensors.stream().collect(Collectors.toMap(SensorEventHandler::getMessageType, Function.identity()));
        hubHandlers = hubs.stream().collect(Collectors.toMap(HubEventHandler::getMessageType, Function.identity()));
    }

    @Override
    public void collectSensorEvent(SensorEventProto request, StreamObserver<Empty> responseObserver) {
        process(request, responseObserver, event -> {
            EventValidator.validate(event);
            return handler(sensorHandlers, event.getPayloadCase()).handle(event);
        });
    }

    @Override
    public void collectHubEvent(HubEventProto request, StreamObserver<Empty> responseObserver) {
        process(request, responseObserver, event -> {
            EventValidator.validate(event);
            return handler(hubHandlers, event.getPayloadCase()).handle(event);
        });
    }

    private <K, H> H handler(Map<K, H> handlers, K type) {
        H handler = handlers.get(type);
        if (handler == null) {
            throw new EventValidator.InvalidEventException("Missing or unsupported payload: " + type);
        }
        return handler;
    }

    private <T> void process(T request, StreamObserver<Empty> observer,
                             Function<T, CompletableFuture<Void>> operation) {
        CompletableFuture.completedFuture(request).thenCompose(operation).whenComplete((ignored, error) -> {
            if (error != null) {
                observer.onError(grpcError(error));
                return;
            }
            observer.onNext(Empty.getDefaultInstance());
            observer.onCompleted();
        });
    }

    private RuntimeException grpcError(Throwable cause) {
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        Status status = switch (cause) {
            case EventValidator.InvalidEventException e -> Status.INVALID_ARGUMENT.withDescription(e.getMessage());
            case DuplicateScenarioException e -> Status.ALREADY_EXISTS.withDescription(e.getMessage());
            case RetriableException e -> Status.UNAVAILABLE.withDescription("Kafka temporarily unavailable");
            default -> Status.INTERNAL.withDescription("Event processing failed");
        };
        return status.withCause(cause).asRuntimeException();
    }
}
