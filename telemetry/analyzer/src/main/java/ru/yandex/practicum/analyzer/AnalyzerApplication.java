package ru.yandex.practicum.analyzer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.event.ContextClosedEvent;
import ru.yandex.practicum.analyzer.processor.HubEventProcessor;
import ru.yandex.practicum.analyzer.processor.SnapshotProcessor;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@SpringBootApplication
public class AnalyzerApplication {

    public static void main(String[] args) {
        try (var context = SpringApplication.run(AnalyzerApplication.class, args)) {
            runProcessors(context);
        }
    }

    static void runProcessors(ConfigurableApplicationContext context) {
        var hubs = context.getBean(HubEventProcessor.class);
        var snapshots = context.getBean(SnapshotProcessor.class);
        var finished = new CountDownLatch(2);
        var hubFailure = new AtomicReference<Throwable>();

        context.addApplicationListener(event -> {
            if (event instanceof ContextClosedEvent closed && closed.getApplicationContext() == context) {
                hubs.stop();
                snapshots.stop();
                awaitShutdown(finished);
            }
        });

        Thread hubThread = new Thread(() -> {
            try {
                hubs.run();
            } catch (Throwable failure) {
                hubFailure.set(failure);
            } finally {
                snapshots.stop();
                finished.countDown();
            }
        }, "HubEventHandlerThread");
        hubThread.setDaemon(true);
        hubThread.start();
        try {
            snapshots.start();
        } finally {
            hubs.stop();
            finished.countDown();
        }
        if (hubFailure.get() != null) {
            throw new IllegalStateException("Hub event processing failed", hubFailure.get());
        }
    }

    private static void awaitShutdown(CountDownLatch finished) {
        try {
            if (!finished.await(30, TimeUnit.SECONDS)) {
                log.warn("Timed out waiting for Analyzer processors to stop");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted waiting for Analyzer processors to stop");
        }
    }
}
