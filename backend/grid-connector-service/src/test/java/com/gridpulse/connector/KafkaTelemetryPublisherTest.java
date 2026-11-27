package com.gridpulse.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gridpulse.connector.config.ConnectorProperties;
import com.gridpulse.connector.model.CanonicalTelemetryEvent;
import com.gridpulse.connector.model.CanonicalTelemetryEvent.CanonicalMeasurements;
import com.gridpulse.connector.service.KafkaTelemetryPublisher;
import com.gridpulse.connector.service.TelemetryTransformService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.validation.Validation;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class KafkaTelemetryPublisherTest {

    private CanonicalTelemetryEvent sampleEvent() {
        return new CanonicalTelemetryEvent(
                "22222222-2222-4222-8222-222222222222",
                "corr-1",
                "1.0",
                "grid-connector-service",
                true,
                "SUB-NORTH-01",
                "SUB-NORTH-01-PMU-01",
                "PMU_MULTISENSOR",
                "2026-11-27T16:00:00Z",
                "normal",
                new CanonicalMeasurements(13.8, 220.0, 60.0, 5.0, 1.2, 0.96, 52.0),
                Map.of("mqtt_qos", 1));
    }

    @SuppressWarnings("unchecked")
    @Test
    void retriesTransientKafkaFailureAndSucceeds() {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("Transient broker timeout"));
        CompletableFuture<SendResult<String, String>> ok = CompletableFuture.completedFuture(null);

        when(template.send(anyString(), anyString(), anyString())).thenReturn(failed).thenReturn(ok);

        ConnectorProperties props = new ConnectorProperties();
        props.setKafkaMaxRetries(2);
        props.setKafkaRetryBaseDelayMs(5L);

        TelemetryTransformService transform =
                new TelemetryTransformService(
                        new ObjectMapper(),
                        Validation.buildDefaultValidatorFactory().getValidator());
        KafkaTelemetryPublisher publisher =
                new KafkaTelemetryPublisher(template, props, transform, new SimpleMeterRegistry());

        publisher.publishWithRetry(sampleEvent());

        verify(template, times(2)).send(anyString(), anyString(), anyString());
        assertEquals(1L, publisher.getPublishedCount());
        assertEquals(0L, publisher.getFailureCount());
    }

    @SuppressWarnings("unchecked")
    @Test
    void exhaustsRetriesAndIncrementsFailureCounter() {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("Kafka unavailable"));

        when(template.send(anyString(), anyString(), anyString())).thenReturn(failed);

        ConnectorProperties props = new ConnectorProperties();
        props.setKafkaMaxRetries(2);
        props.setKafkaRetryBaseDelayMs(5L);

        TelemetryTransformService transform =
                new TelemetryTransformService(
                        new ObjectMapper(),
                        Validation.buildDefaultValidatorFactory().getValidator());
        KafkaTelemetryPublisher publisher =
                new KafkaTelemetryPublisher(template, props, transform, new SimpleMeterRegistry());

        assertThrows(
                IllegalStateException.class, () -> publisher.publishWithRetry(sampleEvent()));
        verify(template, times(3)).send(anyString(), anyString(), anyString());
        assertEquals(1L, publisher.getFailureCount());
    }
}
