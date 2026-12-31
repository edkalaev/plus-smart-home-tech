package ru.yandex.practicum.aggregator.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.StandardEnvironment;
import ru.yandex.practicum.kafka.telemetry.serialization.AvroSerializer;
import ru.yandex.practicum.kafka.telemetry.serialization.SensorEventDeserializer;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaConfigTest {
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withInitializer(context -> context.getEnvironment().getPropertySources()
                    .remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME))
            .withInitializer(new ConfigDataApplicationContextInitializer())
            .withUserConfiguration(KafkaConfig.class);

    @Test
    void bindsApplicationDefaults() {
        runner.run(context -> {
            var properties = context.getBean(AggregatorKafkaProperties.class);

            assertThat(properties.bootstrapServers()).isEqualTo("localhost:9092");
            assertThat(properties.topics().sensors()).isEqualTo("telemetry.sensors.v1");
            assertThat(properties.topics().snapshots()).isEqualTo("telemetry.snapshots.v1");
            assertThat(properties.consumer().pollTimeout()).isEqualTo(Duration.ofMillis(500));
        });
    }

    @Test
    void buildsConsumerSettingsWithoutPollTimeout() {
        runner.run(context -> {
            var properties = context.getBean(AggregatorKafkaProperties.class);

            assertThat(KafkaConfig.consumerSettings(properties))
                    .hasSize(7)
                    .containsEntry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                    .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "telemetry.aggregator")
                    .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
                    .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                    .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100)
                    .containsEntry(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
                    .containsEntry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, SensorEventDeserializer.class);
        });
    }

    @Test
    void buildsProducerSettings() {
        runner.run(context -> {
            var properties = context.getBean(AggregatorKafkaProperties.class);

            assertThat(KafkaConfig.producerSettings(properties))
                    .hasSize(5)
                    .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                    .containsEntry(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                    .containsEntry(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, AvroSerializer.class)
                    .containsEntry(ProducerConfig.ACKS_CONFIG, "all")
                    .containsEntry(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        });
    }

    @Test
    void appliesExternalOverrides() {
        runner.withPropertyValues(
                "KAFKA_BOOTSTRAP_SERVERS=broker:29092",
                "KAFKA_AGGREGATOR_GROUP_ID=other-group",
                "aggregator.kafka.topics.sensors=other.sensors",
                "aggregator.kafka.topics.snapshots=other.snapshots",
                "aggregator.kafka.consumer.enable-auto-commit=true",
                "aggregator.kafka.consumer.auto-offset-reset=latest",
                "aggregator.kafka.consumer.max-poll-records=25",
                "aggregator.kafka.consumer.poll-timeout=2s",
                "aggregator.kafka.producer.acks=1",
                "aggregator.kafka.producer.enable-idempotence=false"
        ).run(context -> {
            var properties = context.getBean(AggregatorKafkaProperties.class);

            assertThat(properties.topics().sensors()).isEqualTo("other.sensors");
            assertThat(properties.topics().snapshots()).isEqualTo("other.snapshots");
            assertThat(properties.consumer().pollTimeout()).isEqualTo(Duration.ofSeconds(2));
            assertThat(KafkaConfig.consumerSettings(properties))
                    .containsEntry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker:29092")
                    .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "other-group")
                    .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true)
                    .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest")
                    .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 25);
            assertThat(KafkaConfig.producerSettings(properties))
                    .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker:29092")
                    .containsEntry(ProducerConfig.ACKS_CONFIG, "1")
                    .containsEntry(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        });
    }

    @Test
    void registersLazySingletonsWithoutSpringCloseCallback() {
        runner.run(context -> {
            var factory = context.getBeanFactory();
            for (String name : new String[]{"kafkaConsumer", "kafkaProducer"}) {
                var definition = factory.getBeanDefinition(name);
                assertThat(definition.isSingleton()).isTrue();
                assertThat(definition.isLazyInit()).isTrue();
                assertThat(definition.getDestroyMethodName()).isEmpty();
                assertThat(factory.containsSingleton(name)).isFalse();
            }
        });
    }
}
