package com.gridpulse.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gridpulse.connector.model.CanonicalTelemetryEvent;
import com.gridpulse.connector.service.TelemetryTransformService;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TelemetryTransformServiceTest {

    private TelemetryTransformService service;

    @BeforeEach
    void setUp() {
        Validator validator = Validation.buildDefaultValidatorFactory().getValidator();
        service = new TelemetryTransformService(new ObjectMapper(), validator);
    }

    @Test
    void transformsValidMqttPayloadToCanonicalEvent() {
        String topic = "gridpulse/substations/SUB-NORTH-01/sensors/SUB-NORTH-01-PMU-01/telemetry";
        String json =
                """
                {
                  "event_id": "11111111-1111-4111-8111-111111111111",
                  "correlation_id": "sim-10-SUB-NORTH-01",
                  "simulated": true,
                  "substation_code": "SUB-NORTH-01",
                  "sensor_code": "SUB-NORTH-01-PMU-01",
                  "measurements": {
                    "voltage_kv": 13.82,
                    "current_a": 265.0,
                    "frequency_hz": 60.01,
                    "active_power_mw": 6.1,
                    "reactive_power_mvar": 1.5,
                    "power_factor": 0.97,
                    "temperature_c": 51.2
                  }
                }
                """;

        CanonicalTelemetryEvent evt =
                service.parseAndTransform(topic, json.getBytes(StandardCharsets.UTF_8), 1);

        assertEquals("11111111-1111-4111-8111-111111111111", evt.eventId());
        assertEquals("sim-10-SUB-NORTH-01", evt.correlationId());
        assertEquals("grid-connector-service", evt.sourceService());
        assertTrue(evt.simulated());
        assertEquals("SUB-NORTH-01", evt.substationCode());
        assertEquals("SUB-NORTH-01-PMU-01", evt.sensorCode());
        assertEquals(13.82, evt.measurements().voltageKv());
        assertEquals(topic, evt.metadata().get("mqtt_topic"));
        assertNotNull(evt.timestamp());
    }

    @Test
    void rejectsNonSimulatedPayload() {
        String topic = "gridpulse/substations/SUB-NORTH-01/sensors/SUB-NORTH-01-PMU-01/telemetry";
        String json =
                """
                {
                  "simulated": false,
                  "substation_code": "SUB-NORTH-01",
                  "sensor_code": "SUB-NORTH-01-PMU-01",
                  "measurements": {
                    "voltage_kv": 13.8,
                    "current_a": 200.0,
                    "frequency_hz": 60.0,
                    "active_power_mw": 4.5,
                    "reactive_power_mvar": 1.1,
                    "power_factor": 0.96,
                    "temperature_c": 50.0
                  }
                }
                """;

        assertThrows(
                IllegalArgumentException.class,
                () -> service.parseAndTransform(topic, json.getBytes(StandardCharsets.UTF_8), 1));
    }

    @Test
    void rejectsTopicPayloadMismatchAndOutOfBoundsFrequency() {
        String topic = "gridpulse/substations/SUB-NORTH-01/sensors/SUB-NORTH-01-PMU-01/telemetry";
        String mismatchJson =
                """
                {
                  "simulated": true,
                  "substation_code": "SUB-EAST-02",
                  "sensor_code": "SUB-NORTH-01-PMU-01",
                  "measurements": {
                    "voltage_kv": 13.8,
                    "current_a": 200.0,
                    "frequency_hz": 60.0,
                    "active_power_mw": 4.5,
                    "reactive_power_mvar": 1.1,
                    "power_factor": 0.96,
                    "temperature_c": 50.0
                  }
                }
                """;

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        service.parseAndTransform(
                                topic, mismatchJson.getBytes(StandardCharsets.UTF_8), 1));

        String badFreqJson =
                """
                {
                  "simulated": true,
                  "measurements": {
                    "voltage_kv": 13.8,
                    "current_a": 200.0,
                    "frequency_hz": 95.0,
                    "active_power_mw": 4.5,
                    "reactive_power_mvar": 1.1,
                    "power_factor": 0.96,
                    "temperature_c": 50.0
                  }
                }
                """;

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        service.parseAndTransform(
                                topic, badFreqJson.getBytes(StandardCharsets.UTF_8), 1));
    }
}
