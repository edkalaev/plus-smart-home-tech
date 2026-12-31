package ru.yandex.practicum.analyzer.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EnabledIfEnvironmentVariable(named = "RUN_POSTGRES_TESTS", matches = "true")
class HubRouterClientContextTest {

    @Test
    void injectsBlockingStubWithoutStartingConsumers(@Autowired ConfigurableApplicationContext context) {
        HubRouterClient client = context.getBean(HubRouterClient.class);
        assertThat(ReflectionTestUtils.getField(client, "hubRouterClient"))
                .isInstanceOf(HubRouterControllerBlockingStub.class);
        assertThat(context.getBeanFactory().containsSingleton("hubEventConsumer")).isFalse();
        assertThat(context.getBeanFactory().containsSingleton("snapshotConsumer")).isFalse();
    }
}
