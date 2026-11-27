package com.gridpulse.connector.service;

import com.gridpulse.connector.config.ConnectorProperties;
import com.gridpulse.connector.model.CanonicalTelemetryEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Service;

@Service
public class MqttTelemetrySubscriber implements SmartLifecycle, MqttCallbackExtended {

    private static final Logger log = LoggerFactory.getLogger(MqttTelemetrySubscriber.class);

    private final ConnectorProperties properties;
    private final TelemetryTransformService transformService;
    private final KafkaTelemetryPublisher kafkaPublisher;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean mqttConnected = new AtomicBoolean(false);
    private final AtomicLong receivedCount = new AtomicLong();
    private final AtomicLong invalidCount = new AtomicLong();
    private final AtomicReference<String> lastError = new AtomicReference<>(null);

    private final Counter receivedCounter;
    private final Counter invalidCounter;
    private final ScheduledExecutorService connectScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "mqtt-connect-loop");
                t.setDaemon(true);
                return t;
            });

    private MqttClient client;

    public MqttTelemetrySubscriber(
            ConnectorProperties properties,
            TelemetryTransformService transformService,
            KafkaTelemetryPublisher kafkaPublisher,
            MeterRegistry meterRegistry) {
        this.properties = properties;
        this.transformService = transformService;
        this.kafkaPublisher = kafkaPublisher;
        this.receivedCounter =
                Counter.builder("connector_mqtt_messages_received_total")
                        .description("Total MQTT telemetry messages received")
                        .register(meterRegistry);
        this.invalidCounter =
                Counter.builder("connector_invalid_messages_total")
                        .description("Total malformed or invalid MQTT telemetry messages rejected")
                        .register(meterRegistry);
        Gauge.builder("connector_mqtt_connected", mqttConnected, b -> b.get() ? 1.0 : 0.0)
                .description("MQTT broker connection state (1 = connected, 0 = disconnected)")
                .register(meterRegistry);
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        if (!properties.isMqttEnabled()) {
            log.info("MQTT subscriber disabled by configuration");
            return;
        }
        connectScheduler.scheduleWithFixedDelay(
                this::ensureConnected,
                0L,
                properties.getMqttReconnectIntervalMs(),
                TimeUnit.MILLISECONDS);
    }

    private void ensureConnected() {
        if (!running.get() || mqttConnected.get()) {
            return;
        }
        try {
            if (client == null) {
                client =
                        new MqttClient(
                                properties.getMqttBrokerUrl(),
                                properties.getMqttClientId(),
                                new MemoryPersistence());
                client.setCallback(this);
            }
            if (!client.isConnected()) {
                MqttConnectOptions options = new MqttConnectOptions();
                options.setAutomaticReconnect(true);
                options.setCleanSession(properties.isMqttCleanSession());
                options.setConnectionTimeout(properties.getMqttConnectionTimeoutSeconds());
                options.setKeepAliveInterval(properties.getMqttKeepAliveSeconds());
                if (properties.getMqttUsername() != null && !properties.getMqttUsername().isBlank()) {
                    options.setUserName(properties.getMqttUsername());
                    options.setPassword(
                            properties.getMqttPassword() != null
                                    ? properties.getMqttPassword().toCharArray()
                                    : new char[0]);
                }
                client.connect(options);
            }
            client.subscribe(properties.getMqttTopicFilter(), properties.getMqttQos());
            mqttConnected.set(true);
            lastError.set(null);
            log.info(
                    "Connected to MQTT broker {} and subscribed to {} (QoS {})",
                    properties.getMqttBrokerUrl(),
                    properties.getMqttTopicFilter(),
                    properties.getMqttQos());
        } catch (Exception ex) {
            mqttConnected.set(false);
            lastError.set(ex.getMessage());
            log.warn("Waiting for MQTT broker {}: {}", properties.getMqttBrokerUrl(), ex.getMessage());
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        connectScheduler.shutdownNow();
        if (client != null) {
            try {
                if (client.isConnected()) {
                    client.disconnect(3000L);
                }
                client.close();
            } catch (MqttException ex) {
                log.warn("Error closing MQTT client: {}", ex.getMessage());
            } finally {
                mqttConnected.set(false);
            }
        }
        log.info("MQTT subscriber stopped cleanly");
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public void connectComplete(boolean reconnect, String serverURI) {
        mqttConnected.set(true);
        lastError.set(null);
        if (reconnect && client != null) {
            try {
                client.subscribe(properties.getMqttTopicFilter(), properties.getMqttQos());
                log.info("Re-subscribed to {} after MQTT reconnect", properties.getMqttTopicFilter());
            } catch (MqttException ex) {
                lastError.set(ex.getMessage());
                log.error("Failed to re-subscribe after MQTT reconnect", ex);
            }
        }
    }

    @Override
    public void connectionLost(Throwable cause) {
        mqttConnected.set(false);
        lastError.set(cause != null ? cause.getMessage() : "connection lost");
        log.warn("MQTT connection lost: {}", lastError.get());
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) {
        receivedCount.incrementAndGet();
        receivedCounter.increment();
        try {
            CanonicalTelemetryEvent canonical =
                    transformService.parseAndTransform(
                            topic, message.getPayload(), message.getQos());
            MDC.put("correlationId", canonical.correlationId());
            MDC.put("eventId", canonical.eventId());
            MDC.put("mqttTopic", topic);
            kafkaPublisher.publishWithRetry(canonical);
        } catch (IllegalArgumentException validationEx) {
            // Invalid payloads are logged and rejected without crashing the MQTT consumer loop
            invalidCount.incrementAndGet();
            invalidCounter.increment();
            lastError.set(validationEx.getMessage());
            log.warn("Rejected invalid MQTT message on {}: {}", topic, validationEx.getMessage());
        } catch (Exception ex) {
            lastError.set(ex.getMessage());
            log.error("Failed forwarding MQTT message on {} to Kafka", topic, ex);
            throw ex;
        } finally {
            MDC.clear();
        }
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
        // Subscriber only
    }

    public boolean isMqttConnected() {
        return mqttConnected.get();
    }

    public long getReceivedCount() {
        return receivedCount.get();
    }

    public long getInvalidCount() {
        return invalidCount.get();
    }

    public String getLastError() {
        return lastError.get();
    }
}
