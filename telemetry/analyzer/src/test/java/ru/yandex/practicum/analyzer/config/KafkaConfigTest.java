package ru.yandex.practicum.analyzer.config;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.ResolvableType;
import org.springframework.core.env.StandardEnvironment;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.HubEventDeserializer;
import ru.yandex.practicum.kafka.telemetry.serialization.SensorsSnapshotDeserializer;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaConfigTest {
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withInitializer(context -> context.getEnvironment().getPropertySources()
                    .remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME))
            .withInitializer(new ConfigDataApplicationContextInitializer())
            .withUserConfiguration(KafkaConfig.class);

    @Test
    void bindsKafkaDefaults() {
        runner.run(context -> {
            var properties = context.getBean(AnalyzerKafkaProperties.class);
            var hubs = properties.consumers().hubs();
            var snapshots = properties.consumers().snapshots();

            assertThat(properties.bootstrapServers()).isEqualTo("localhost:9092");
            assertThat(properties.topics().hubs()).isEqualTo("telemetry.hubs.v1");
            assertThat(properties.topics().snapshots()).isEqualTo("telemetry.snapshots.v1");
            assertThat(hubs.groupId()).isNotEqualTo(snapshots.groupId());
            assertThat(hubs.pollTimeout()).isEqualTo(Duration.ofMillis(500));
            assertThat(snapshots.pollTimeout()).isEqualTo(Duration.ofMillis(500));
        });
    }

    @Test
    void buildsConsumerSettingsWithoutPollTimeout() {
        runner.run(context -> {
            var properties = context.getBean(AnalyzerKafkaProperties.class);
            var hubs = KafkaConfig.hubEventSettings(properties);
            var snapshots = KafkaConfig.snapshotSettings(properties);

            for (var settings : List.of(hubs, snapshots)) {
                assertThat(settings)
                        .hasSize(8)
                        .containsEntry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                        .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
                        .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                        .containsEntry(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000)
                        .containsEntry(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            }
            assertThat(hubs)
                    .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10)
                    .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "telemetry.analyzer.hubs")
                    .containsEntry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, HubEventDeserializer.class);
            assertThat(snapshots)
                    .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1)
                    .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "telemetry.analyzer.snapshots")
                    .containsEntry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, SensorsSnapshotDeserializer.class);
        });
    }

    @Test
    void appliesIndependentConsumerOverrides() {
        runner.withPropertyValues(
                "KAFKA_BOOTSTRAP_SERVERS=broker:29092",
                "KAFKA_ANALYZER_HUBS_GROUP_ID=other-hubs",
                "KAFKA_ANALYZER_SNAPSHOTS_GROUP_ID=other-snapshots",
                "analyzer.kafka.consumers.hubs.enable-auto-commit=true",
                "analyzer.kafka.consumers.hubs.auto-offset-reset=latest",
                "analyzer.kafka.consumers.hubs.max-poll-records=25",
                "analyzer.kafka.consumers.hubs.poll-timeout=2s",
                "analyzer.kafka.consumers.snapshots.auto-offset-reset=none",
                "analyzer.kafka.consumers.snapshots.max-poll-records=5",
                "analyzer.kafka.consumers.snapshots.max-poll-interval-ms=600000",
                "analyzer.kafka.consumers.snapshots.poll-timeout=250ms"
        ).run(context -> {
            var properties = context.getBean(AnalyzerKafkaProperties.class);

            assertThat(properties.consumers().hubs().pollTimeout()).isEqualTo(Duration.ofSeconds(2));
            assertThat(properties.consumers().snapshots().pollTimeout()).isEqualTo(Duration.ofMillis(250));
            assertThat(KafkaConfig.hubEventSettings(properties))
                    .containsEntry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker:29092")
                    .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "other-hubs")
                    .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true)
                    .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest")
                    .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 25);
            assertThat(KafkaConfig.snapshotSettings(properties))
                    .containsEntry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker:29092")
                    .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "other-snapshots")
                    .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
                    .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
                    .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5)
                    .containsEntry(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600000);
        });
    }

    @Test
    void rejectsIdenticalGroupIds() {
        runner.withPropertyValues(
                "KAFKA_ANALYZER_HUBS_GROUP_ID=shared",
                "KAFKA_ANALYZER_SNAPSHOTS_GROUP_ID=shared"
        ).run(context -> assertThat(context.getStartupFailure())
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Kafka group IDs for hubs and snapshots must differ"));
    }

    @Test
    void registersTypedLazySingletonsWithoutSpringCloseCallback() {
        runner.run(context -> {
            var factory = context.getBeanFactory();
            var hubs = ResolvableType.forClassWithGenerics(Consumer.class, String.class, HubEventAvro.class);
            var snapshots = ResolvableType.forClassWithGenerics(Consumer.class, String.class, SensorsSnapshotAvro.class);

            assertThat(factory.getBeanNamesForType(hubs)).containsExactly("hubEventConsumer");
            assertThat(factory.getBeanNamesForType(snapshots)).containsExactly("snapshotConsumer");
            for (String name : List.of("hubEventConsumer", "snapshotConsumer")) {
                var definition = factory.getBeanDefinition(name);
                assertThat(definition.isSingleton()).isTrue();
                assertThat(definition.isLazyInit()).isTrue();
                assertThat(definition.getDestroyMethodName()).isEmpty();
                assertThat(factory.containsSingleton(name)).isFalse();
            }
        });
    }

    @Test
    void preservesApplicationSettings() {
        runner.run(context -> {
            var env = context.getEnvironment();

            assertThat(env.getProperty("spring.application.name")).isEqualTo("analyzer");
            assertThat(env.getProperty("spring.datasource.url"))
                    .isEqualTo("jdbc:postgresql://localhost:5432/telemetry_analyzer");
            assertThat(env.getProperty("spring.datasource.username")).isEqualTo("dbuser");
            assertThat(env.getProperty("spring.datasource.password")).isNotBlank();
            assertThat(env.getProperty("spring.sql.init.mode")).isEqualTo("always");
            assertThat(env.getProperty("spring.sql.init.schema-locations")).isEqualTo("classpath:schema.sql");
            assertThat(env.getProperty("spring.jpa.hibernate.ddl-auto")).isEqualTo("none");
            assertThat(env.getProperty("spring.jpa.open-in-view")).isEqualTo("false");
            assertThat(env.getProperty("grpc.client.hub-router.address")).isEqualTo("static://localhost:59090");
            assertThat(env.getProperty("grpc.client.hub-router.enableKeepAlive")).isEqualTo("true");
            assertThat(env.getProperty("grpc.client.hub-router.keepAliveWithoutCalls")).isEqualTo("true");
            assertThat(env.getProperty("grpc.client.hub-router.negotiationType")).isEqualTo("plaintext");
        });
    }
}
