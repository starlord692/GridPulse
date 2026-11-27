package com.gridpulse.connector;

import com.gridpulse.connector.config.ConnectorProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(ConnectorProperties.class)
public class GridConnectorApplication {

    public static void main(String[] args) {
        SpringApplication.run(GridConnectorApplication.class, args);
    }
}
