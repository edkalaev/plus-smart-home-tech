package ru.yandex.practicum.aggregator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class AggregatorApplication {

    public static void main(String[] args) {
        try (var context = SpringApplication.run(AggregatorApplication.class, args)) {
            context.getBean(AggregationStarter.class).start();
        }
    }
}
