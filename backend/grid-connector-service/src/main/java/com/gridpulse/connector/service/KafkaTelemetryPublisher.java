package com.gridpulse.connector.service;

import com.gridpulse.connector.config.ConnectorProperties;
import com.gridpulse.connector.model.CanonicalTelemetryEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaTelemetryPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaTelemetryPublisher.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ConnectorProperties properties;
    private final TelemetryTransformService transformService;
    private final Counter publishedCounter;
    private final Counter failureCounter;
    private final AtomicLong publishedCount = new AtomicLong();
    private final AtomicLong failureCount = new AtomicLong();

    public KafkaTelemetryPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            ConnectorProperties properties,
            TelemetryTransformService transformService,
            MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.transformService = transformService;
        this.publishedCounter =
                Counter.builder("connector_kafka_published_total")
                        .description("Total telemetry events published from MQTT to Kafka")
                        .register(meterRegistry);
        this.failureCounter =
                Counter.builder("connector_kafka_failures_total")
                        .description("Total Kafka publish failures after retry exhaustion")
                        .register(meterRegistry);
    }

    public void publishWithRetry(CanonicalTelemetryEvent event) {
        String payloadJson = transformService.serializeCanonical(event);
        int maxRetries = properties.getKafkaMaxRetries();
        long baseDelayMs = properties.getKafkaRetryBaseDelayMs();

        int attempt = 0;
        while (true) {
            try {
                kafkaTemplate
                        .send(properties.getKafkaTopicRaw(), event.substationCode(), payloadJson)
                        .get(10, TimeUnit.SECONDS);
                publishedCount.incrementAndGet();
                publishedCounter.increment();
                return;
            } catch (Exception ex) {
                if (ex instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (attempt >= maxRetries) {
                    failureCount.incrementAndGet();
                    failureCounter.increment();
                    log.error(
                            "Exhausted {} Kafka publish attempts for event {} on substation {}",
                            attempt + 1,
                            event.eventId(),
                            event.substationCode(),
                            ex);
                    throw new IllegalStateException("Kafka publish failed after retries", ex);
                }
                attempt++;
                long cap = Math.min(5000L, baseDelayMs * (1L << Math.min(attempt - 1, 6)));
                long jitterDelay = ThreadLocalRandom.current().nextLong(cap / 2 + 1, cap + 1);
                log.warn(
                        "Transient Kafka publish error (attempt {}/{}), retrying in {} ms: {}",
                        attempt,
                        maxRetries,
                        jitterDelay,
                        ex.getMessage());
                sleepQuietly(jitterDelay);
            }
        }
    }

    public long getPublishedCount() {
        return publishedCount.get();
    }

    public long getFailureCount() {
        return failureCount.get();
    }

    protected void sleepQuietly(long delayMs) {
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }
}
