package com.gridpulse.connector.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gridpulse.connector.model.CanonicalTelemetryEvent;
import com.gridpulse.connector.model.CanonicalTelemetryEvent.CanonicalMeasurements;
import com.gridpulse.connector.model.IncomingMqttTelemetry;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.springframework.stereotype.Service;

@Service
public class TelemetryTransformService {

    private static final Pattern TOPIC_PATTERN =
            Pattern.compile("^gridpulse/substations/([^/]+)/sensors/([^/]+)/telemetry$");

    private final ObjectMapper objectMapper;
    private final Validator validator;

    public TelemetryTransformService(ObjectMapper objectMapper, Validator validator) {
        this.objectMapper = objectMapper;
        this.validator = validator;
    }

    public CanonicalTelemetryEvent parseAndTransform(String mqttTopic, byte[] payloadBytes, int qos) {
        if (payloadBytes == null || payloadBytes.length == 0) {
            throw new IllegalArgumentException("MQTT payload must not be empty");
        }

        Matcher matcher = TOPIC_PATTERN.matcher(mqttTopic);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Unexpected MQTT topic format: " + mqttTopic);
        }
        String topicSubstation = matcher.group(1);
        String topicSensor = matcher.group(2);

        IncomingMqttTelemetry incoming;
        try {
            incoming = objectMapper.readValue(payloadBytes, IncomingMqttTelemetry.class);
        } catch (Exception ex) {
            throw new IllegalArgumentException("Malformed JSON MQTT payload: " + ex.getMessage(), ex);
        }

        Set<ConstraintViolation<IncomingMqttTelemetry>> violations = validator.validate(incoming);
        if (!violations.isEmpty()) {
            String msg =
                    violations.stream()
                            .map(v -> v.getPropertyPath() + " " + v.getMessage())
                            .collect(Collectors.joining("; "));
            throw new IllegalArgumentException("Telemetry validation failed: " + msg);
        }

        String substationCode =
                (incoming.getSubstationCode() != null && !incoming.getSubstationCode().isBlank())
                        ? incoming.getSubstationCode()
                        : topicSubstation;
        String sensorCode =
                (incoming.getSensorCode() != null && !incoming.getSensorCode().isBlank())
                        ? incoming.getSensorCode()
                        : topicSensor;

        if (!substationCode.equals(topicSubstation) || !sensorCode.equals(topicSensor)) {
            throw new IllegalArgumentException(
                    "Topic identifiers (" + topicSubstation + "/" + topicSensor
                            + ") do not match payload (" + substationCode + "/" + sensorCode + ")");
        }

        String eventId = normalizeUuid(incoming.getEventId());
        String correlationId =
                (incoming.getCorrelationId() != null && !incoming.getCorrelationId().isBlank())
                        ? incoming.getCorrelationId()
                        : UUID.randomUUID().toString();
        String timestamp =
                (incoming.getTimestamp() != null && !incoming.getTimestamp().isBlank())
                        ? incoming.getTimestamp()
                        : Instant.now().toString();

        Map<String, Object> enrichedMeta = new HashMap<>();
        if (incoming.getMetadata() != null) {
            enrichedMeta.putAll(incoming.getMetadata());
        }
        enrichedMeta.put("mqtt_topic", mqttTopic);
        enrichedMeta.put("mqtt_qos", qos);
        enrichedMeta.put("ingested_via", "java-mqtt-connector");

        IncomingMqttTelemetry.Measurements m = incoming.getMeasurements();
        return new CanonicalTelemetryEvent(
                eventId,
                correlationId,
                "1.0",
                "grid-connector-service",
                true,
                substationCode,
                sensorCode,
                (incoming.getSensorType() != null && !incoming.getSensorType().isBlank())
                        ? incoming.getSensorType()
                        : "PMU_MULTISENSOR",
                timestamp,
                (incoming.getScenario() != null && !incoming.getScenario().isBlank())
                        ? incoming.getScenario()
                        : "normal",
                new CanonicalMeasurements(
                        m.getVoltageKv(),
                        m.getCurrentA(),
                        m.getFrequencyHz(),
                        m.getActivePowerMw(),
                        m.getReactivePowerMvar(),
                        m.getPowerFactor(),
                        m.getTemperatureC()),
                enrichedMeta);
    }

    public String serializeCanonical(CanonicalTelemetryEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to serialize canonical telemetry event", ex);
        }
    }

    private String normalizeUuid(String rawEventId) {
        if (rawEventId == null || rawEventId.isBlank()) {
            return UUID.randomUUID().toString();
        }
        return UUID.fromString(rawEventId).toString();
    }
}
