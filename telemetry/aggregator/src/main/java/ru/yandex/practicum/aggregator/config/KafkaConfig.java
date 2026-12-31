package ru.yandex.practicum.aggregator.config;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.AvroSerializer;
import ru.yandex.practicum.kafka.telemetry.serialization.SensorEventDeserializer;

import java.util.Map;

@Configuration
@EnableConfigurationProperties(AggregatorKafkaProperties.class)
public class KafkaConfig {

    // AggregationStarter closes both clients when its event loop ends.
    @Lazy
    @Bean(destroyMethod = "")
    public Consumer<String, SensorEventAvro> kafkaConsumer(AggregatorKafkaProperties properties) {
        return new KafkaConsumer<>(consumerSettings(properties));
    }

    @Lazy
    @Bean(destroyMethod = "")
    public Producer<String, SensorsSnapshotAvro> kafkaProducer(AggregatorKafkaProperties properties) {
        return new KafkaProducer<>(producerSettings(properties));
    }

    static Map<String, Object> consumerSettings(AggregatorKafkaProperties properties) {
        var consumer = properties.consumer();
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, consumer.groupId(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, consumer.enableAutoCommit(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, consumer.autoOffsetReset(),
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, consumer.maxPollRecords(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, SensorEventDeserializer.class
        );
    }

    static Map<String, Object> producerSettings(AggregatorKafkaProperties properties) {
        var producer = properties.producer();
        return Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.bootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, AvroSerializer.class,
                ProducerConfig.ACKS_CONFIG, producer.acks(),
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, producer.enableIdempotence()
        );
    }
}
