package ru.yandex.practicum.analyzer.processor;

import org.apache.kafka.clients.consumer.Consumer;
import org.springframework.beans.factory.ObjectFactory;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.config.AnalyzerKafkaProperties;
import ru.yandex.practicum.analyzer.service.SnapshotService;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Component
public class SnapshotProcessor extends KafkaProcessor<SensorsSnapshotAvro> {
    private final SnapshotService snapshots;

    public SnapshotProcessor(ObjectFactory<Consumer<String, SensorsSnapshotAvro>> consumers,
                             AnalyzerKafkaProperties properties, SnapshotService snapshots) {
        super(consumers, properties.topics().snapshots(), properties.consumers().snapshots());
        this.snapshots = snapshots;
    }

    public void start() {
        consume();
    }

    @Override
    protected void process(SensorsSnapshotAvro snapshot) {
        snapshots.process(snapshot);
    }

    @Override
    public void stop() {
        super.stop();
        snapshots.stopRetries();
    }
}
