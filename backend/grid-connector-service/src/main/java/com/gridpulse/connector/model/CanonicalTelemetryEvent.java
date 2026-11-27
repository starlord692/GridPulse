package com.gridpulse.connector.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;

/**
 * Canonical GridPulse event payload matching Python's TelemetryEventSchema (extra="forbid").
 */
public record CanonicalTelemetryEvent(
        @JsonProperty("event_id") String eventId,
        @JsonProperty("correlation_id") String correlationId,
        @JsonProperty("schema_version") String schemaVersion,
        @JsonProperty("source_service") String sourceService,
        @JsonProperty("simulated") boolean simulated,
        @JsonProperty("substation_code") String substationCode,
        @JsonProperty("sensor_code") String sensorCode,
        @JsonProperty("sensor_type") String sensorType,
        @JsonProperty("timestamp") String timestamp,
        @JsonProperty("scenario") String scenario,
        @JsonProperty("measurements") CanonicalMeasurements measurements,
        @JsonProperty("metadata") Map<String, Object> metadata) {

    public record CanonicalMeasurements(
            @JsonProperty("voltage_kv") double voltageKv,
            @JsonProperty("current_a") double currentA,
            @JsonProperty("frequency_hz") double frequencyHz,
            @JsonProperty("active_power_mw") double activePowerMw,
            @JsonProperty("reactive_power_mvar") double reactivePowerMvar,
            @JsonProperty("power_factor") double powerFactor,
            @JsonProperty("temperature_c") double temperatureC) {}
}
