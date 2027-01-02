package ru.yandex.practicum.aggregator.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties(prefix = "aggregator.kafka")
public record AggregatorKafkaProperties(
        String bootstrapServers,
        Topics topics,
        Consumer consumer,
        Producer producer
) {
    public record Topics(String sensors, String snapshots) {
    }

    public record Consumer(
            String groupId,
            boolean enableAutoCommit,
            String autoOffsetReset,
            int maxPollRecords,
            Duration pollTimeout
    ) {
    }

    public record Producer(String acks, boolean enableIdempotence) {
    }
}
