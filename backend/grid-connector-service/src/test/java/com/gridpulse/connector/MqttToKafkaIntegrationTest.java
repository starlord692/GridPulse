package com.gridpulse.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gridpulse.connector.service.MqttTelemetrySubscriber;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

@SpringBootTest(
        properties = {
            "gridpulse.connector.mqtt-enabled=false",
            "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
            "gridpulse.connector.kafka-topic-raw=grid.telemetry.raw"
        })
@EmbeddedKafka(partitions = 1, topics = {"grid.telemetry.raw"})
class MqttToKafkaIntegrationTest {

    @Autowired private MqttTelemetrySubscriber subscriber;
    @Autowired private EmbeddedKafkaBroker embeddedKafka;

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void mqttMessageIsTransformedAndPublishedToKafkaAndInvalidMessageIsRejected() throws Exception {
        String topic = "gridpulse/substations/SUB-WEST-03/sensors/SUB-WEST-03-PMU-01/telemetry";
        String validJson =
                """
                {
                  "event_id": "33333333-3333-4333-8333-333333333333",
                  "correlation_id": "mqtt-it-001",
                  "simulated": true,
                  "substation_code": "SUB-WEST-03",
                  "sensor_code": "SUB-WEST-03-PMU-01",
                  "measurements": {
                    "voltage_kv": 13.79,
                    "current_a": 210.0,
                    "frequency_hz": 60.02,
                    "active_power_mw": 4.8,
                    "reactive_power_mvar": 1.3,
                    "power_factor": 0.96,
                    "temperature_c": 51.0
                  }
                }
                """;

        MqttMessage validMsg = new MqttMessage(validJson.getBytes(StandardCharsets.UTF_8));
        validMsg.setQos(1);
        subscriber.messageArrived(topic, validMsg);

        // Invalid message must be rejected safely without throwing out of subscriber
        MqttMessage invalidMsg = new MqttMessage("{broken".getBytes(StandardCharsets.UTF_8));
        invalidMsg.setQos(1);
        subscriber.messageArrived(topic, invalidMsg);
        assertTrue(subscriber.getInvalidCount() >= 1);

        Map<String, Object> consumerProps =
                KafkaTestUtils.consumerProps("java-it-consumer", "true", embeddedKafka);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> consumer =
                new DefaultKafkaConsumerFactory<>(
                                consumerProps, new StringDeserializer(), new StringDeserializer())
                        .createConsumer()) {
            consumer.subscribe(Collections.singletonList("grid.telemetry.raw"));
            ConsumerRecord<String, String> record =
                    KafkaTestUtils.getSingleRecord(
                            consumer, "grid.telemetry.raw", Duration.ofSeconds(10));
            assertEquals("SUB-WEST-03", record.key());
            JsonNode tree = mapper.readTree(record.value());
            assertEquals("33333333-3333-4333-8333-333333333333", tree.get("event_id").asText());
            assertEquals("grid-connector-service", tree.get("source_service").asText());
            assertTrue(tree.get("simulated").asBoolean());
        }
    }
}
