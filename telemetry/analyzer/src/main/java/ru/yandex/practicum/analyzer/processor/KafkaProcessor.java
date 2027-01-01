package ru.yandex.practicum.analyzer.processor;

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

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
abstract class KafkaProcessor<T> {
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
                for (var record : records) {
                    if (stopping) {
                        return;
                    }
                    processAndCommit(consumer, record);
                }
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

    private void processAndCommit(Consumer<String, T> consumer, ConsumerRecord<String, T> record) {
        var partition = new TopicPartition(record.topic(), record.partition());
        try {
            log.debug("Processing {} offset={}", partition, record.offset());
            process(record.value());
            consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
            log.debug("Processed and committed {} offset={}", partition, record.offset());
        } catch (RuntimeException e) {
            log.error("Processing or commit failed topic={} partition={} offset={}",
                    record.topic(), record.partition(), record.offset());
            throw e;
        }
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
