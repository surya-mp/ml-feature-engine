package io.mlfeatureengine.integration.source;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.mlfeatureengine.domain.Contracts.SourceEvent;
import io.mlfeatureengine.execution.LocalFeatureExecutionEngine;
import io.mlfeatureengine.integration.EngineIntegrationProperties;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.*;

/** Kafka source contract: JSON SourceEvent records are deduplicated and evaluated with shared feature semantics. */
@Component
@ConditionalOnProperty(name = "feature-engine.kafka.topic")
public class KafkaEventConsumer {
    private final KafkaConsumer<String,String> consumer; private final ObjectMapper json; private final LocalFeatureExecutionEngine engine; private final ExecutorService worker = Executors.newSingleThreadExecutor();
    public KafkaEventConsumer(EngineIntegrationProperties p, ObjectMapper json, LocalFeatureExecutionEngine engine) { this.json=json; this.engine=engine; Properties c=new Properties(); c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,p.getKafka().getBootstrapServers()); c.put(ConsumerConfig.GROUP_ID_CONFIG,p.getKafka().getGroupId()); c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class); c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class); c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,false); consumer=new KafkaConsumer<>(c); consumer.subscribe(List.of(p.getKafka().getTopic())); }
    @PostConstruct void start() { worker.submit(() -> { while (!Thread.currentThread().isInterrupted()) { for (var record: consumer.poll(Duration.ofMillis(500))) { engine.ingest(decode(record.value())); consumer.commitSync(); } } }); }
    private SourceEvent decode(String value) { try { return json.readValue(value, SourceEvent.class); } catch (Exception e) { throw new IllegalArgumentException("Kafka record is not a SourceEvent", e); } }
    @PreDestroy void stop() { worker.shutdownNow(); consumer.close(Duration.ofSeconds(5)); }
}
