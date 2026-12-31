package ru.yandex.practicum.collector.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.config.CollectorKafkaProperties;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaEventProducer {
    private final Producer<String, SpecificRecord> producer;
    private final CollectorKafkaProperties properties;

    public CompletableFuture<RecordMetadata> sendSensorEvent(SensorEventAvro event) {
        return send(properties.topics().sensors(), event.getHubId(), event.getTimestamp(), event);
    }

    public CompletableFuture<RecordMetadata> sendHubEvent(HubEventAvro event) {
        return send(properties.topics().hubs(), event.getHubId(), event.getTimestamp(), event);
    }

    private CompletableFuture<RecordMetadata> send(String topic, String key, Instant timestamp, SpecificRecord event) {
        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();
        Callback callback = (metadata, exception) -> {
            if (exception == null) {
                future.complete(metadata);
            } else {
                future.completeExceptionally(exception);
                log.error("Failed to send event to topic {} with key {}", topic, key, exception);
            }
        };

        try {
            ProducerRecord<String, SpecificRecord> record =
                    new ProducerRecord<>(topic, null, timestamp.toEpochMilli(), key, event);
            producer.send(record, callback);
        } catch (RuntimeException e) {
            callback.onCompletion(null, e);
        }
        return future;
    }
}
