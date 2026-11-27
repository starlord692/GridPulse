package com.gridpulse.connector.controller;

import com.gridpulse.connector.service.KafkaTelemetryPublisher;
import com.gridpulse.connector.service.MqttTelemetrySubscriber;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ConnectorStatusController {

    private static final String SERVICE_NAME = "grid-connector-service";

    private final MqttTelemetrySubscriber subscriber;
    private final KafkaTelemetryPublisher publisher;

    public ConnectorStatusController(
            MqttTelemetrySubscriber subscriber, KafkaTelemetryPublisher publisher) {
        this.subscriber = subscriber;
        this.publisher = publisher;
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        return Map.of(
                "status", "ok",
                "service", SERVICE_NAME,
                "version", "1.0.0",
                "timestamp", Instant.now().toString());
    }

    @GetMapping("/ready")
    public ResponseEntity<Map<String, Object>> ready() {
        boolean mqttOk = subscriber.isMqttConnected();
        Map<String, Object> dep = new LinkedHashMap<>();
        dep.put("name", "mosquitto-mqtt");
        dep.put("healthy", mqttOk);
        dep.put("detail", subscriber.getLastError());

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", mqttOk ? "ready" : "unready");
        body.put("service", SERVICE_NAME);
        body.put("version", "1.0.0");
        body.put("timestamp", Instant.now().toString());
        body.put("dependencies", List.of(dep));

        return ResponseEntity.status(mqttOk ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE)
                .body(body);
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("service", SERVICE_NAME);
        body.put("mqtt_connected", subscriber.isMqttConnected());
        body.put("messages_received", subscriber.getReceivedCount());
        body.put("kafka_published", publisher.getPublishedCount());
        body.put("invalid_messages", subscriber.getInvalidCount());
        body.put("kafka_failures", publisher.getFailureCount());
        body.put("last_error", subscriber.getLastError());
        return body;
    }
}
