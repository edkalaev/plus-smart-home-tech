package ru.yandex.practicum.collector.handler.hub;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.service.EventService;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;

@Component
public class ScenarioAddedEventHandler extends BaseHubEventHandler {
    public ScenarioAddedEventHandler(EventService eventService) {
        super(eventService);
    }

    @Override
    public HubEventProto.PayloadCase getMessageType() {
        return HubEventProto.PayloadCase.SCENARIO_ADDED;
    }

    @Override
    protected ScenarioAddedEventAvro mapPayload(HubEventProto event) {
        var scenario = event.getScenarioAdded();
        return new ScenarioAddedEventAvro(scenario.getName(),
                scenario.getConditionList().stream().map(this::mapCondition).toList(),
                scenario.getActionList().stream().map(this::mapAction).toList());
    }

    private ScenarioConditionAvro mapCondition(ScenarioConditionProto condition) {
        Object value = switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        };
        return new ScenarioConditionAvro(condition.getSensorId(),
                ConditionTypeAvro.valueOf(condition.getType().name()),
                ConditionOperationAvro.valueOf(condition.getOperation().name()), value);
    }

    private DeviceActionAvro mapAction(DeviceActionProto action) {
        return new DeviceActionAvro(action.getSensorId(), ActionTypeAvro.valueOf(action.getType().name()),
                action.hasValue() ? action.getValue() : null);
    }
}
