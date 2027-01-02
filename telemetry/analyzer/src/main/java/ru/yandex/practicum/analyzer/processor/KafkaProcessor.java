package ru.yandex.practicum.analyzer.processor;

import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.beans.factory.ObjectFactory;
import ru.yandex.practicum.analyzer.config.AnalyzerKafkaProperties.ConsumerSettings;
import ru.yandex.practicum.analyzer.service.ScenarioSensorException;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
abstract class KafkaProcessor<T> {
    private static final int MAX_SENSOR_ATTEMPTS = 3;
    private static final long SENSOR_RECHECK_SECONDS = 30;
    private final Map<TopicPartition, Instant> pausedUntil = new HashMap<>();
    private final Map<TopicPartition, MissingAttempts> missingAttempts = new HashMap<>();
    private final ObjectFactory<Consumer<String, T>> consumers;
    private final String topic;
    private final ConsumerSettings settings;
    private final AtomicBoolean started = new AtomicBoolean();
    private volatile boolean stopping;
    private Consumer<String, T> polling;

    KafkaProcessor(ObjectFactory<Consumer<String, T>> consumers, String topic, ConsumerSettings settings) {
        if (settings.enableAutoCommit()) {
            throw new IllegalArgumentException("Automatic commits must be disabled for " + topic);
        }
        this.consumers = consumers;
        this.topic = topic;
        this.settings = settings;
    }

    protected abstract void process(T value);

    protected final void consume() {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("Processor already started for " + topic);
        }
        if (stopping) {
            return;
        }
        log.info("Starting {} topic={} group={}", getClass().getSimpleName(), topic, settings.groupId());
        try (var consumer = consumers.getObject()) {
            consumer.subscribe(List.of(topic));
            while (beginPoll(consumer)) {
                var records = poll(consumer);
                for (var partition : records.partitions()) {
                    if (stopping) {
                        return;
                    }
                    processPartition(consumer, partition, records.records(partition));
                }
                resumeDuePartitions(consumer);
            }
        } catch (RecordDeserializationException e) {
            log.error("Deserialization failed topic={} partition={} offset={}",
                    e.topicPartition().topic(), e.topicPartition().partition(), e.offset(), e);
            throw e;
        } catch (RuntimeException e) {
            log.error("Consumer failed topic={} group={}", topic, settings.groupId(), e);
            throw e;
        } finally {
            log.info("Consumer stopped topic={} group={}", topic, settings.groupId());
        }
    }

    private ConsumerRecords<String, T> poll(Consumer<String, T> consumer) {
        try {
            return consumer.poll(settings.pollTimeout());
        } catch (WakeupException e) {
            if (!stopping) {
                throw e;
            }
            return ConsumerRecords.empty();
        } finally {
            endPoll();
        }
    }

    private void processPartition(Consumer<String, T> consumer, TopicPartition partition,
                                  List<ConsumerRecord<String, T>> records) {
        // Rebalances can clear Kafka's pause. Do not replay a partially executed snapshot.
        Instant until = pausedUntil.get(partition);
        if (until != null && !records.isEmpty()) {
            pause(consumer, partition, records.getFirst().offset(), until);
            return;
        }
        for (var record : records) {
            try {
                if (stopping || !processAndCommit(consumer, partition, record)) {
                    return;
                }
            } catch (RuntimeException e) {
                log.error("Processing or commit failed {} offset={}", partition, record.offset());
                throw e;
            }
        }
    }

    private boolean processAndCommit(Consumer<String, T> consumer, TopicPartition partition,
                                     ConsumerRecord<String, T> record) {
        long offset = record.offset();
        log.debug("Processing {} offset={} key={} recordTimestampMs={}",
                partition, offset, record.key(), record.timestamp());
        try {
            process(record.value());
        } catch (ScenarioSensorException e) {
            if (e.reason() == ScenarioSensorException.Reason.MISSING) {
                var previous = missingAttempts.get(partition);
                int attempts = previous != null && previous.offset() == offset ? previous.count() + 1 : 1;
                if (attempts < MAX_SENSOR_ATTEMPTS) {
                    missingAttempts.put(partition, new MissingAttempts(offset, attempts));
                    log.warn("Deferring {} offset={} attempt={} for {}s: {}",
                            partition, offset, attempts, SENSOR_RECHECK_SECONDS, e.getMessage());
                    pause(consumer, partition, offset, Instant.now().plusSeconds(SENSOR_RECHECK_SECONDS));
                    return false;
                }
                log.error("Rejecting scenario permanently: {} topic={} partition={} offset={} attempts={}",
                        e.getMessage(), partition.topic(), partition.partition(), offset, attempts);
            } else {
                log.warn("Rejecting {} offset={} permanently: {}", partition, offset, e.getMessage());
            }
            commit(consumer, partition, offset);
            return true;
        } catch (StatusRuntimeException e) {
            if (!stopping) {
                log.error("RPC failed at {} offset={}. Check device state before restart. Partition paused",
                        partition, offset, e);
                pause(consumer, partition, offset, Instant.MAX);
            }
            return false;
        }
        commit(consumer, partition, offset);
        return true;
    }

    private void commit(Consumer<String, T> consumer, TopicPartition partition, long offset) {
        consumer.commitSync(Map.of(partition, new OffsetAndMetadata(offset + 1)));
        log.debug("Committed {} offset={} nextOffset={}", partition, offset, offset + 1);
        missingAttempts.remove(partition);
    }

    // Processing stops at the first deferred record in each partition.
    private record MissingAttempts(long offset, int count) {
    }

    private void pause(Consumer<String, T> consumer, TopicPartition partition, long offset, Instant until) {
        // poll already advanced the position past the entire batch.
        consumer.seek(partition, offset);
        consumer.pause(List.of(partition));
        pausedUntil.put(partition, until);
    }

    private void resumeDuePartitions(Consumer<String, T> consumer) {
        if (pausedUntil.isEmpty() || stopping) {
            return;
        }
        var now = Instant.now();
        pausedUntil.entrySet().removeIf(entry -> {
            if (entry.getValue().isAfter(now)) {
                return false;
            }
            if (consumer.assignment().contains(entry.getKey())) {
                consumer.resume(List.of(entry.getKey()));
            }
            return true;
        });
    }

    // Only wake a poll. An in-flight service call can still finish and commit its record.
    private synchronized boolean beginPoll(Consumer<String, T> consumer) {
        if (stopping) {
            return false;
        }
        polling = consumer;
        return true;
    }

    private synchronized void endPoll() {
        polling = null;
    }

    public synchronized void stop() {
        if (stopping) {
            return;
        }
        stopping = true;
        if (polling != null) {
            polling.wakeup();
        }
    }
}
