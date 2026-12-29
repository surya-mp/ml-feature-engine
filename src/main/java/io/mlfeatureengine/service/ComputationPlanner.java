package io.mlfeatureengine.service;

import io.mlfeatureengine.domain.FeatureDefinition;
import io.mlfeatureengine.expression.FeatureExpressionParser;
import io.mlfeatureengine.expression.LogicalFeaturePlan;
import org.springframework.stereotype.Service;
import java.util.List;

@Service
public class ComputationPlanner {
    private final FeatureRegistry registry; private final FeatureExpressionParser expressions;
    public ComputationPlanner(FeatureRegistry registry, FeatureExpressionParser expressions) { this.registry = registry; this.expressions = expressions; }
    public ExecutionPlan plan(List<FeatureDefinition> features) {
        boolean streaming = features.stream().anyMatch(f -> f.computeMode() == FeatureDefinition.ComputeMode.STREAM);
        boolean mixed = streaming && features.stream().anyMatch(f -> f.computeMode() == FeatureDefinition.ComputeMode.BATCH);
        return new ExecutionPlan(streaming ? "flink" : "spark", mixed ? "split-by-mode" : "single-runtime",
                features.stream().map(FeatureDefinition::name).toList(), "iceberg", "cassandra");
    }
    public LogicalFeaturePlan logicalPlan(List<String> requestedFeatures) {
        java.util.LinkedHashMap<String, FeatureDefinition> ordered = new java.util.LinkedHashMap<>();
        java.util.HashSet<String> visiting = new java.util.HashSet<>();
        requestedFeatures.forEach(name -> resolve(name, ordered, visiting));
        return new LogicalFeaturePlan(ordered.values().stream().map(f -> new LogicalFeaturePlan.LogicalNode(f.name(), f.version(), expressions.parse(f.expression()), f.dependencies(), f.entity(), f.valueType(), f.sources())).toList());
    }
    private void resolve(String name, java.util.LinkedHashMap<String, FeatureDefinition> ordered, java.util.Set<String> visiting) {
        if (ordered.containsKey(name)) return; if (!visiting.add(name)) throw new IllegalArgumentException("Cyclic feature dependency: " + name);
        FeatureDefinition feature = registry.get(name); for (String dependency : feature.dependencies()) resolve(dependency, ordered, visiting);
        visiting.remove(name); ordered.put(name, feature);
    }
    public record ExecutionPlan(String runner, String strategy, List<String> features, String offlineTarget, String onlineTarget) { }
}
