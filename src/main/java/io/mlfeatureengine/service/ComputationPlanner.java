package io.mlfeatureengine.service;

import io.mlfeatureengine.domain.FeatureDefinition;
import org.springframework.stereotype.Service;
import java.util.List;

@Service
public class ComputationPlanner {
    public ExecutionPlan plan(List<FeatureDefinition> features) {
        boolean streaming = features.stream().anyMatch(f -> f.computeMode() == FeatureDefinition.ComputeMode.STREAM);
        boolean mixed = streaming && features.stream().anyMatch(f -> f.computeMode() == FeatureDefinition.ComputeMode.BATCH);
        return new ExecutionPlan(streaming ? "flink" : "spark", mixed ? "split-by-mode" : "single-runtime",
                features.stream().map(FeatureDefinition::name).toList(), "iceberg", "cassandra");
    }
    public record ExecutionPlan(String runner, String strategy, List<String> features, String offlineTarget, String onlineTarget) { }
}
