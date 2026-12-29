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

/** Submits a feature materialization application to an existing Spark cluster through Livy. */
@Component
@ConditionalOnProperty(name = "feature-engine.execution.adapter", havingValue = "livy")
public class SparkLivyExecutionAdapter implements ExecutionAdapter {
    private final EngineIntegrationProperties.Execution cfg;
    public SparkLivyExecutionAdapter(EngineIntegrationProperties properties) { this.cfg = properties.getExecution(); }
    public String name() { return "spark-livy"; }
    public void submit(MaterializationJob job, List<FeatureDefinition> features) {
        require(cfg.getSparkLivyUrl(), "feature-engine.execution.spark-livy-url"); require(cfg.getJobJar(), "feature-engine.execution.job-jar");
        if (cfg.getJobJar().endsWith(".py")) {
            require(cfg.getEngineUrl(), "feature-engine.execution.engine-url");
            require(cfg.getSourcePath(), "feature-engine.execution.source-path");
            RestClient.create(cfg.getSparkLivyUrl()).post().uri("/batches").body(Map.of("file",cfg.getJobJar(),
                "args",List.of(cfg.getEngineUrl(),job.id(),cfg.getSourcePath()))).retrieve().toBodilessEntity();
            return;
        }
        RestClient.create(cfg.getSparkLivyUrl()).post().uri("/batches").body(Map.of("file", cfg.getJobJar(),
                "className", cfg.getJobClass() == null ? "io.mlfeatureengine.jobs.FeatureMaterializationJob" : cfg.getJobClass(),
                "args", List.of(job.id(), job.start().toString(), job.end().toString(), String.join(",", job.features()), Boolean.toString(job.backfill())))).retrieve().toBodilessEntity();
    }
    private void require(String value, String name) { if (value == null || value.isBlank()) throw new IllegalStateException("Missing " + name); }
}
