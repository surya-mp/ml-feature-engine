package io.mlfeatureengine.integration.compute;

import io.mlfeatureengine.expression.LogicalFeaturePlan;
import org.springframework.stereotype.Component;
import java.util.List;

/** Compiles the backend-neutral DSL plan into Flink SQL aggregation expressions. */
@Component
public class FlinkSqlCompiler {
    /** One typed INSERT statement per feature; callers submit the statements in dependency order. */
    public List<String> compileStatements(LogicalFeaturePlan plan, String sourceTable, String sinkTable) {
        return plan.nodes().stream().map(node -> {
            var e = node.expression(); String aggregate = switch (e.operation()) {
                case SUM -> "SUM(" + e.field() + ")"; case COUNT -> "COUNT(" + e.field() + ")";
                case COUNT_DISTINCT -> "COUNT(DISTINCT " + e.field() + ")"; case AVG -> "AVG(" + e.field() + ")";
                case MIN -> "MIN(" + e.field() + ")"; case MAX -> "MAX(" + e.field() + ")";
                case LAST_VALUE -> "MAX_BY(" + e.field() + ", event_timestamp)"; };
            String source = quote(sourceTable), sink = quote(sinkTable);
            if (e.window() == null) return "INSERT INTO " + sink + " SELECT entity, entity_id, '" + node.feature() + "' AS feature_name, " + aggregate + " AS feature_value, MAX(event_timestamp) AS event_timestamp FROM " + source + " GROUP BY entity, entity_id";
            long seconds = e.window().toSeconds();
            return "INSERT INTO " + sink + " SELECT entity, entity_id, '" + node.feature() + "' AS feature_name, " + aggregate + " AS feature_value, window_end AS event_timestamp FROM TABLE(TUMBLE(TABLE " + source + ", DESCRIPTOR(event_timestamp), INTERVAL '" + seconds + "' SECOND)) GROUP BY entity, entity_id, window_start, window_end";
        }).toList();
    }
    /** Compatibility convenience for REST callers that want a script instead of a statement list. */
    public String compile(LogicalFeaturePlan plan, String sourceTable) { return String.join(";\n", compileStatements(plan, sourceTable, "feature_values")); }
    private String quote(String identifier) {
        if (!identifier.matches("[A-Za-z_][A-Za-z0-9_.]*")) throw new IllegalArgumentException("Invalid SQL identifier: " + identifier);
        return identifier;
    }
}
