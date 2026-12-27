package io.mlfeatureengine.integration.compute;

import io.mlfeatureengine.adapter.ExecutionAdapter;
import io.mlfeatureengine.domain.Contracts.MaterializationJob;
import io.mlfeatureengine.domain.FeatureDefinition;
import io.mlfeatureengine.integration.EngineIntegrationProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import java.util.List;
import java.util.Map;

/** Runs a pre-uploaded Flink feature job through the Flink JobManager REST API. */
@Component
@ConditionalOnProperty(name = "feature-engine.execution.adapter", havingValue = "flink")
public class FlinkRestExecutionAdapter implements ExecutionAdapter {
    private final EngineIntegrationProperties.Execution cfg;
    public FlinkRestExecutionAdapter(EngineIntegrationProperties properties) { this.cfg = properties.getExecution(); }
    public String name() { return "flink-rest"; }
    public void submit(MaterializationJob job, List<FeatureDefinition> features) {
        require(cfg.getFlinkRestUrl(), "feature-engine.execution.flink-rest-url"); require(cfg.getFlinkJarId(), "feature-engine.execution.flink-jar-id");
        RestClient.create(cfg.getFlinkRestUrl()).post().uri("/jars/{jarId}/run", cfg.getFlinkJarId()).body(Map.of(
                "entryClass", cfg.getJobClass() == null ? "io.mlfeatureengine.jobs.FeatureStreamingJob" : cfg.getJobClass(),
                "programArgsList", List.of(job.id(), job.start().toString(), job.end().toString(), String.join(",", job.features()), Boolean.toString(job.backfill())))).retrieve().toBodilessEntity();
    }
    private void require(String value, String name) { if (value == null || value.isBlank()) throw new IllegalStateException("Missing " + name); }
}
