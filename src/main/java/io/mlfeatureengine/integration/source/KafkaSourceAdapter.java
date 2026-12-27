package io.mlfeatureengine.integration.source;

import io.mlfeatureengine.integration.EngineIntegrationProperties;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Verifies Kafka topics named by feature sources; processing remains a Flink responsibility. */
@Component
@ConditionalOnProperty(name = "feature-engine.kafka.bootstrap-servers")
public class KafkaSourceAdapter implements AutoCloseable {
    private final AdminClient admin;
    public KafkaSourceAdapter(EngineIntegrationProperties properties) {
        admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getKafka().getBootstrapServers()));
    }
    public boolean topicExists(String topic) {
        try { return admin.listTopics().names().get(5, TimeUnit.SECONDS).contains(topic); }
        catch (Exception e) { throw new IllegalStateException("Kafka topic lookup failed: " + topic, e); }
    }
    public void close() { admin.close(Duration.ofSeconds(5)); }
}
