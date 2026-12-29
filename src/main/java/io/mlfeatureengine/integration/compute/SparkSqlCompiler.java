package io.mlfeatureengine.integration.compute;

import io.mlfeatureengine.expression.LogicalFeaturePlan;
import org.springframework.stereotype.Component;

/** Emits deterministic Spark SQL from the shared logical plan; the submitted Spark application executes this text. */
@Component
public class SparkSqlCompiler {
    public String compile(LogicalFeaturePlan plan, String sourceTable) {
        return plan.nodes().stream().map(node -> {
            var expression = node.expression();
            String aggregation = switch (expression.operation()) {
                case SUM -> "SUM(" + expression.field() + ")";
                case COUNT -> "COUNT(" + expression.field() + ")";
                case COUNT_DISTINCT -> "COUNT(DISTINCT " + expression.field() + ")";
                case AVG -> "AVG(" + expression.field() + ")";
                case MIN -> "MIN(" + expression.field() + ")";
                case MAX -> "MAX(" + expression.field() + ")";
                case LAST_VALUE -> "MAX_BY(" + expression.field() + ", event_timestamp)";
            };
            String where = expression.window() == null ? "" : " WHERE event_timestamp >= window_end - INTERVAL " + expression.window().toSeconds() + " SECONDS";
            return "SELECT entity, entity_id, window_end AS event_timestamp, " + aggregation + " AS " + node.feature() + " FROM " + sourceTable + where + " GROUP BY entity, entity_id, window_end";
        }).reduce((left, right) -> left + "\nUNION ALL\n" + right).orElse("");
    }
}
