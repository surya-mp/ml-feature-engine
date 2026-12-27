package io.mlfeatureengine;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.cassandra.CassandraAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import io.mlfeatureengine.integration.EngineIntegrationProperties;

@SpringBootApplication(exclude = CassandraAutoConfiguration.class)
@EnableConfigurationProperties(EngineIntegrationProperties.class)
public class FeatureEngineApplication {
    public static void main(String[] args) { SpringApplication.run(FeatureEngineApplication.class, args); }
}
