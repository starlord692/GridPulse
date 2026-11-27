package com.gridpulse.connector.health;

import com.gridpulse.connector.service.MqttTelemetrySubscriber;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("mqtt")
public class ConnectorHealthIndicator implements HealthIndicator {

    private final MqttTelemetrySubscriber subscriber;

    public ConnectorHealthIndicator(MqttTelemetrySubscriber subscriber) {
        this.subscriber = subscriber;
    }

    @Override
    public Health health() {
        if (subscriber.isMqttConnected()) {
            return Health.up()
                    .withDetail("received", subscriber.getReceivedCount())
                    .withDetail("invalid", subscriber.getInvalidCount())
                    .build();
        }
        Health.Builder builder = Health.down();
        if (subscriber.getLastError() != null) {
            builder.withDetail("error", subscriber.getLastError());
        }
        return builder.build();
    }
}
