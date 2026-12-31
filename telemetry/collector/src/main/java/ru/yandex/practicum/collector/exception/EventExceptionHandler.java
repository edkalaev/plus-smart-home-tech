package ru.yandex.practicum.collector.exception;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.RetriableException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class EventExceptionHandler {

    @ExceptionHandler(DuplicateScenarioException.class)
    public ResponseEntity<Void> handleDuplicateScenario() {
        return ResponseEntity.status(HttpStatus.CONFLICT).build();
    }

    @ExceptionHandler(RetriableException.class)
    public ResponseEntity<Void> handleRetriableException() {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
    }

    @ExceptionHandler(KafkaException.class)
    public ResponseEntity<Void> handleKafkaException() {
        return ResponseEntity.internalServerError().build();
    }
}
