package ru.yandex.practicum.collector.kafka;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.collector.config.CollectorKafkaProperties;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.AvroSerializer;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaEventProducerTest {
    private static final Instant TIMESTAMP = Instant.parse("2024-08-06T15:11:24.157Z");
    private final MockProducer<String, SpecificRecord> producer =
            new MockProducer<>(false, new StringSerializer(), new AvroSerializer());
    private final CollectorKafkaProperties properties = new CollectorKafkaProperties(
            "test:9092", new CollectorKafkaProperties.Topics("test.sensors", "test.hubs"));
    private final KafkaEventProducer eventProducer = new KafkaEventProducer(producer, properties);
    private final SensorEventAvro sensor = new SensorEventAvro(
            "sensor-1", "hub-1", TIMESTAMP, new SwitchSensorAvro(false));
    private final HubEventAvro hub = new HubEventAvro(
            "hub-2", TIMESTAMP.plusMillis(1), new DeviceRemovedEventAvro("device-2"));

    @Test
    void sendsSensorEventToConfiguredTopic() {
        eventProducer.sendSensorEvent(sensor);

        assertThat(producer.history()).singleElement().satisfies(record ->
                assertRecord(record, "test.sensors", sensor.getHubId(), sensor.getTimestamp(), sensor));
        assertThat(producer.closed()).isFalse();
    }

    @Test
    void sendsHubEventToConfiguredTopic() {
        eventProducer.sendHubEvent(hub);

        assertThat(producer.history()).singleElement().satisfies(record ->
                assertRecord(record, "test.hubs", hub.getHubId(), hub.getTimestamp(), hub));
        assertThat(producer.closed()).isFalse();
    }

    @Test
    void completesEachFutureOnlyAfterItsAcknowledgement() {
        CompletableFuture<RecordMetadata> first = eventProducer.sendSensorEvent(sensor);
        CompletableFuture<RecordMetadata> second = eventProducer.sendHubEvent(hub);

        assertThat(producer.history()).hasSize(2);
        assertThat(first).isNotDone();
        assertThat(second).isNotDone();

        assertThat(producer.completeNext()).isTrue();
        assertThat(first).isCompletedWithValueMatching(metadata -> metadata.topic().equals("test.sensors"));
        assertThat(second).isNotDone();

        assertThat(producer.completeNext()).isTrue();
        assertThat(second).isCompletedWithValueMatching(metadata -> metadata.topic().equals("test.hubs"));
        assertThat(producer.closed()).isFalse();
    }

    @Test
    void propagatesCallbackFailure() {
        TimeoutException failure = new TimeoutException("Delivery failed");
        CompletableFuture<RecordMetadata> result = eventProducer.sendHubEvent(hub);

        assertThat(result).isNotDone();
        assertThat(producer.errorNext(failure)).isTrue();

        assertThat(result).isCompletedExceptionally();
        assertThat(result.exceptionNow()).isSameAs(failure);
    }

    @Test
    void propagatesSynchronousSendFailure() {
        SerializationException failure = new SerializationException("Encoding failed");
        producer.sendException = failure;

        CompletableFuture<RecordMetadata> result = eventProducer.sendSensorEvent(sensor);

        assertThat(result).isCompletedExceptionally();
        assertThat(result.exceptionNow()).isSameAs(failure);
        assertThat(producer.history()).isEmpty();
    }

    private void assertRecord(ProducerRecord<String, SpecificRecord> record, String topic, String key,
                              Instant timestamp, SpecificRecord event) {
        assertThat(record.topic()).isEqualTo(topic);
        assertThat(record.partition()).isNull();
        assertThat(record.key()).isEqualTo(key);
        assertThat(record.timestamp()).isEqualTo(timestamp.toEpochMilli());
        assertThat(record.value()).isSameAs(event);
    }
}
