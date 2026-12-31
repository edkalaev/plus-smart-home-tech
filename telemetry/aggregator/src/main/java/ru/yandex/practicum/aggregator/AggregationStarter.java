package ru.yandex.practicum.aggregator;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.aggregator.config.AggregatorKafkaProperties;
import ru.yandex.practicum.aggregator.service.SnapshotService;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

@Slf4j
@Lazy
@Component
@RequiredArgsConstructor
public class AggregationStarter {
    private final Consumer<String, SensorEventAvro> consumer;
    private final Producer<String, SensorsSnapshotAvro> producer;
    private final SnapshotService snapshotService;
    private final AggregatorKafkaProperties properties;
    private final CountDownLatch finished = new CountDownLatch(1);

    private Thread owner;
    private boolean interrupted;
    private volatile boolean stopping;

    public void start() {
        begin();
        log.info("Starting Aggregator");
        try (producer; consumer) {
            boolean pendingCommit;
            try {
                pendingCommit = pollEvents();
            } catch (RuntimeException e) {
                try {
                    producer.flush();
                } catch (RuntimeException flushError) {
                    e.addSuppressed(flushError);
                }
                throw e;
            }
            producer.flush();
            if (pendingCommit) {
                commit();
            }
        } catch (RuntimeException e) {
            log.error("Aggregator failed", e);
            throw e;
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            log.info("Finished closing Kafka consumer and producer");
            finished.countDown();
        }
    }

    private synchronized void begin() {
        if (owner != null) {
            throw new IllegalStateException("Aggregator has already started");
        }
        owner = Thread.currentThread();
    }

    private boolean pollEvents() {
        String topic = properties.topics().sensors();
        consumer.subscribe(List.of(topic));
        log.info("Subscribed to {}", topic);
        while (!stopping) {
            ConsumerRecords<String, SensorEventAvro> records;
            try {
                records = consumer.poll(properties.consumer().pollTimeout());
            } catch (WakeupException e) {
                if (stopping) {
                    break;
                }
                throw e;
            }
            if (records.count() > 0) {
                process(records);
                if (stopping) {
                    return true;
                }
                commit();
            }
        }
        return false;
    }

    private void process(ConsumerRecords<String, SensorEventAvro> records) {
        try (var sends = new BatchSends()) {
            for (var record : records) {
                try {
                    snapshotService.updateState(record.value()).ifPresent(snapshot -> {
                        var message = new ProducerRecord<>(properties.topics().snapshots(), null,
                                snapshot.getTimestamp().toEpochMilli(), snapshot.getHubId(), snapshot);
                        sends.results.add(producer.send(message));
                    });
                } catch (RuntimeException e) {
                    log.error("Processing or snapshot send failed at {}-{} offset {}",
                            record.topic(), record.partition(), record.offset(), e);
                    throw e;
                }
            }
        }
    }

    private void commit() {
        try {
            try {
                consumer.commitSync();
            } catch (WakeupException e) {
                if (!stopping) {
                    throw e;
                }
                // Shutdown may wake the commit instead of poll.
                consumer.commitSync();
            }
        } catch (RuntimeException e) {
            log.error("Offset commit failed", e);
            throw e;
        }
    }

    @PreDestroy
    synchronized void shutdown() {
        if (!stopping && finished.getCount() != 0) {
            stopping = true;
            log.info("Stopping Aggregator");
            consumer.wakeup();
        }
        if (owner != null && owner != Thread.currentThread()) {
            try {
                finished.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private class BatchSends implements AutoCloseable {
        private final List<Future<RecordMetadata>> results = new ArrayList<>();

        @Override
        public void close() {
            RuntimeException failure = null;
            for (var result : results) {
                try {
                    result.get();
                } catch (InterruptedException e) {
                    // Restore after flush and close so Kafka can finish cleanup.
                    interrupted = true;
                    throw new IllegalStateException("Interrupted waiting for snapshot delivery", e);
                } catch (ExecutionException e) {
                    log.error("Snapshot delivery failed", e.getCause());
                    if (failure == null) {
                        failure = new IllegalStateException("Snapshot delivery failed", e.getCause());
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }
}
