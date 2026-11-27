package com.gridpulse.connector.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "gridpulse.connector")
public class ConnectorProperties {

    private String mqttBrokerUrl = "tcp://localhost:1883";
    private String mqttClientId = "gridpulse-java-connector-01";
    private String mqttUsername = "gridpulse_mqtt";
    private String mqttPassword = "change_me_mqtt_local";
    private String mqttTopicFilter = "gridpulse/substations/+/sensors/+/telemetry";
    private int mqttQos = 1;
    private boolean mqttCleanSession = false;
    private boolean mqttEnabled = true;
    private int mqttConnectionTimeoutSeconds = 5;
    private int mqttKeepAliveSeconds = 20;
    private long mqttReconnectIntervalMs = 2000L;

    private String kafkaTopicRaw = "grid.telemetry.raw";
    private int kafkaMaxRetries = 3;
    private long kafkaRetryBaseDelayMs = 200L;

    public String getMqttBrokerUrl() {
        return mqttBrokerUrl;
    }

    public void setMqttBrokerUrl(String mqttBrokerUrl) {
        this.mqttBrokerUrl = mqttBrokerUrl;
    }

    public String getMqttClientId() {
        return mqttClientId;
    }

    public void setMqttClientId(String mqttClientId) {
        this.mqttClientId = mqttClientId;
    }

    public String getMqttUsername() {
        return mqttUsername;
    }

    public void setMqttUsername(String mqttUsername) {
        this.mqttUsername = mqttUsername;
    }

    public String getMqttPassword() {
        return mqttPassword;
    }

    public void setMqttPassword(String mqttPassword) {
        this.mqttPassword = mqttPassword;
    }

    public String getMqttTopicFilter() {
        return mqttTopicFilter;
    }

    public void setMqttTopicFilter(String mqttTopicFilter) {
        this.mqttTopicFilter = mqttTopicFilter;
    }

    public int getMqttQos() {
        return mqttQos;
    }

    public void setMqttQos(int mqttQos) {
        this.mqttQos = mqttQos;
    }

    public boolean isMqttCleanSession() {
        return mqttCleanSession;
    }

    public void setMqttCleanSession(boolean mqttCleanSession) {
        this.mqttCleanSession = mqttCleanSession;
    }

    public boolean isMqttEnabled() {
        return mqttEnabled;
    }

    public void setMqttEnabled(boolean mqttEnabled) {
        this.mqttEnabled = mqttEnabled;
    }

    public int getMqttConnectionTimeoutSeconds() {
        return mqttConnectionTimeoutSeconds;
    }

    public void setMqttConnectionTimeoutSeconds(int mqttConnectionTimeoutSeconds) {
        this.mqttConnectionTimeoutSeconds = mqttConnectionTimeoutSeconds;
    }

    public int getMqttKeepAliveSeconds() {
        return mqttKeepAliveSeconds;
    }

    public void setMqttKeepAliveSeconds(int mqttKeepAliveSeconds) {
        this.mqttKeepAliveSeconds = mqttKeepAliveSeconds;
    }

    public long getMqttReconnectIntervalMs() {
        return mqttReconnectIntervalMs;
    }

    public void setMqttReconnectIntervalMs(long mqttReconnectIntervalMs) {
        this.mqttReconnectIntervalMs = mqttReconnectIntervalMs;
    }

    public String getKafkaTopicRaw() {
        return kafkaTopicRaw;
    }

    public void setKafkaTopicRaw(String kafkaTopicRaw) {
        this.kafkaTopicRaw = kafkaTopicRaw;
    }

    public int getKafkaMaxRetries() {
        return kafkaMaxRetries;
    }

    public void setKafkaMaxRetries(int kafkaMaxRetries) {
        this.kafkaMaxRetries = kafkaMaxRetries;
    }

    public long getKafkaRetryBaseDelayMs() {
        return kafkaRetryBaseDelayMs;
    }

    public void setKafkaRetryBaseDelayMs(long kafkaRetryBaseDelayMs) {
        this.kafkaRetryBaseDelayMs = kafkaRetryBaseDelayMs;
    }
}
