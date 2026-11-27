package com.gridpulse.connector.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public class IncomingMqttTelemetry {

    @JsonProperty("event_id")
    private String eventId;

    @JsonProperty("correlation_id")
    private String correlationId;

    @JsonProperty("schema_version")
    private String schemaVersion;

    @JsonProperty("source_service")
    private String sourceService;

    @NotNull(message = "simulated flag must be provided")
    @AssertTrue(message = "GridPulse only accepts explicitly simulated telemetry")
    @JsonProperty("simulated")
    private Boolean simulated = Boolean.TRUE;

    @Size(min = 2, max = 64)
    @JsonProperty("substation_code")
    private String substationCode;

    @Size(min = 2, max = 64)
    @JsonProperty("sensor_code")
    private String sensorCode;

    @JsonProperty("sensor_type")
    private String sensorType;

    @JsonProperty("timestamp")
    private String timestamp;

    @JsonProperty("scenario")
    private String scenario;

    @NotNull(message = "measurements object is required")
    @Valid
    @JsonProperty("measurements")
    private Measurements measurements;

    @JsonProperty("metadata")
    private Map<String, Object> metadata;

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public void setCorrelationId(String correlationId) {
        this.correlationId = correlationId;
    }

    public String getSchemaVersion() {
        return schemaVersion;
    }

    public void setSchemaVersion(String schemaVersion) {
        this.schemaVersion = schemaVersion;
    }

    public String getSourceService() {
        return sourceService;
    }

    public void setSourceService(String sourceService) {
        this.sourceService = sourceService;
    }

    public Boolean getSimulated() {
        return simulated;
    }

    public void setSimulated(Boolean simulated) {
        this.simulated = simulated;
    }

    public String getSubstationCode() {
        return substationCode;
    }

    public void setSubstationCode(String substationCode) {
        this.substationCode = substationCode;
    }

    public String getSensorCode() {
        return sensorCode;
    }

    public void setSensorCode(String sensorCode) {
        this.sensorCode = sensorCode;
    }

    public String getSensorType() {
        return sensorType;
    }

    public void setSensorType(String sensorType) {
        this.sensorType = sensorType;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    public String getScenario() {
        return scenario;
    }

    public void setScenario(String scenario) {
        this.scenario = scenario;
    }

    public Measurements getMeasurements() {
        return measurements;
    }

    public void setMeasurements(Measurements measurements) {
        this.measurements = measurements;
    }

    public Map<String, Object> getMetadata() {
        return metadata;
    }

    public void setMetadata(Map<String, Object> metadata) {
        this.metadata = metadata;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Measurements {

        @NotNull
        @DecimalMin("0.0")
        @DecimalMax("1000.0")
        @JsonProperty("voltage_kv")
        private Double voltageKv;

        @NotNull
        @DecimalMin("0.0")
        @DecimalMax("50000.0")
        @JsonProperty("current_a")
        private Double currentA;

        @NotNull
        @DecimalMin("40.0")
        @DecimalMax("75.0")
        @JsonProperty("frequency_hz")
        private Double frequencyHz;

        @NotNull
        @DecimalMin("-5000.0")
        @DecimalMax("5000.0")
        @JsonProperty("active_power_mw")
        private Double activePowerMw;

        @NotNull
        @DecimalMin("-5000.0")
        @DecimalMax("5000.0")
        @JsonProperty("reactive_power_mvar")
        private Double reactivePowerMvar;

        @NotNull
        @DecimalMin("0.0")
        @DecimalMax("1.0")
        @JsonProperty("power_factor")
        private Double powerFactor;

        @NotNull
        @DecimalMin("-50.0")
        @DecimalMax("300.0")
        @JsonProperty("temperature_c")
        private Double temperatureC;

        public Double getVoltageKv() {
            return voltageKv;
        }

        public void setVoltageKv(Double voltageKv) {
            this.voltageKv = voltageKv;
        }

        public Double getCurrentA() {
            return currentA;
        }

        public void setCurrentA(Double currentA) {
            this.currentA = currentA;
        }

        public Double getFrequencyHz() {
            return frequencyHz;
        }

        public void setFrequencyHz(Double frequencyHz) {
            this.frequencyHz = frequencyHz;
        }

        public Double getActivePowerMw() {
            return activePowerMw;
        }

        public void setActivePowerMw(Double activePowerMw) {
            this.activePowerMw = activePowerMw;
        }

        public Double getReactivePowerMvar() {
            return reactivePowerMvar;
        }

        public void setReactivePowerMvar(Double reactivePowerMvar) {
            this.reactivePowerMvar = reactivePowerMvar;
        }

        public Double getPowerFactor() {
            return powerFactor;
        }

        public void setPowerFactor(Double powerFactor) {
            this.powerFactor = powerFactor;
        }

        public Double getTemperatureC() {
            return temperatureC;
        }

        public void setTemperatureC(Double temperatureC) {
            this.temperatureC = temperatureC;
        }
    }
}
