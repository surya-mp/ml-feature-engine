package io.mlfeatureengine.expression;

import java.time.Duration;

/** Backend-neutral feature DSL: aggregate(field) over duration or last_value(field) by event timestamp. */
public record FeatureExpression(Operation operation, String field, Duration window, String orderingField) {
    public enum Operation { SUM, COUNT, COUNT_DISTINCT, AVG, MIN, MAX, LAST_VALUE }
    public boolean isWindowed() { return window != null; }
}
