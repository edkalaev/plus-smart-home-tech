package ru.yandex.practicum.analyzer.processor;

import org.apache.kafka.clients.consumer.Consumer;
import org.springframework.beans.factory.ObjectFactory;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.config.AnalyzerKafkaProperties;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.analyzer.service.SensorService;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

@Component
public class HubEventProcessor extends KafkaProcessor<HubEventAvro> implements Runnable {
    private final SensorService sensors;
    private final ScenarioService scenarios;

    public HubEventProcessor(ObjectFactory<Consumer<String, HubEventAvro>> consumers,
                             AnalyzerKafkaProperties properties, SensorService sensors, ScenarioService scenarios) {
        super(consumers, properties.topics().hubs(), properties.consumers().hubs());
        this.sensors = sensors;
        this.scenarios = scenarios;
    }

    @Override
    public void run() {
        consume();
    }

    @Override
    protected void process(HubEventAvro event) {
        String hub = event.getHubId();
        switch (event.getPayload()) {
            case DeviceAddedEventAvro added -> sensors.addSensor(hub, added);
            case DeviceRemovedEventAvro removed -> sensors.removeSensor(hub, removed);
            case ScenarioAddedEventAvro added -> scenarios.addScenario(hub, added);
            case ScenarioRemovedEventAvro removed -> scenarios.removeScenario(hub, removed);
            default -> throw new IllegalArgumentException("Unsupported hub event");
        }
    }
}
