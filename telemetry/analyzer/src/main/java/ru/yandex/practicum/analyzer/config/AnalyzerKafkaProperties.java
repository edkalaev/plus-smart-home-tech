package ru.yandex.practicum.analyzer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties(prefix = "analyzer.kafka")
public record AnalyzerKafkaProperties(
        String bootstrapServers,
        Topics topics,
        Consumers consumers
) {
    public record Topics(String hubs, String snapshots) {
    }

    public record Consumers(ConsumerSettings hubs, ConsumerSettings snapshots) {
        public Consumers {
            if (hubs.groupId().equals(snapshots.groupId())) {
                throw new IllegalArgumentException("Kafka group IDs for hubs and snapshots must differ");
            }
        }
    }

    public record ConsumerSettings(
            String groupId,
            boolean enableAutoCommit,
            String autoOffsetReset,
            int maxPollRecords,
            int maxPollIntervalMs,
            Duration pollTimeout
    ) {
    }
}
