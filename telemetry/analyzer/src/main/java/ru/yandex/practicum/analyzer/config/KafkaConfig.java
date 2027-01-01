package ru.yandex.practicum.analyzer.config;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.HubEventDeserializer;
import ru.yandex.practicum.kafka.telemetry.serialization.SensorsSnapshotDeserializer;

import java.util.Map;

@Configuration
@EnableConfigurationProperties(AnalyzerKafkaProperties.class)
public class KafkaConfig {

    @Lazy
    @Bean(name = "hubEventConsumer", destroyMethod = "")
    public Consumer<String, HubEventAvro> hubEventConsumer(AnalyzerKafkaProperties properties) {
        return new KafkaConsumer<>(hubEventSettings(properties));
    }

    @Lazy
    @Bean(name = "snapshotConsumer", destroyMethod = "")
    public Consumer<String, SensorsSnapshotAvro> snapshotConsumer(AnalyzerKafkaProperties properties) {
        return new KafkaConsumer<>(snapshotSettings(properties));
    }

    static Map<String, Object> hubEventSettings(AnalyzerKafkaProperties properties) {
        return consumerSettings(properties.bootstrapServers(), properties.consumers().hubs(),
                HubEventDeserializer.class);
    }

    static Map<String, Object> snapshotSettings(AnalyzerKafkaProperties properties) {
        return consumerSettings(properties.bootstrapServers(), properties.consumers().snapshots(),
                SensorsSnapshotDeserializer.class);
    }

    private static Map<String, Object> consumerSettings(
            String bootstrapServers,
            AnalyzerKafkaProperties.ConsumerSettings consumer,
            Class<? extends Deserializer<?>> valueDeserializer
    ) {
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG, consumer.groupId(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, consumer.enableAutoCommit(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, consumer.autoOffsetReset(),
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, consumer.maxPollRecords(),
                ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, consumer.maxPollIntervalMs(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer
        );
    }
}
