package io.mlfeatureengine.expression;

import java.util.List;

/** Dependency-ordered representation consumed by every compute backend. */
public record LogicalFeaturePlan(List<LogicalNode> nodes) {
    public record LogicalNode(String feature, int version, FeatureExpression expression, List<String> dependencies, String entity, String valueType, List<String> sources) { }
}
