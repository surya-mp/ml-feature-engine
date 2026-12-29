package io.mlfeatureengine.execution;

import io.mlfeatureengine.domain.Contracts.*;
import io.mlfeatureengine.domain.FeatureDefinition;
import io.mlfeatureengine.expression.FeatureExpression;
import io.mlfeatureengine.expression.FeatureExpressionParser;
import io.mlfeatureengine.service.FeatureRegistry;
import io.mlfeatureengine.service.FeatureServingService;
import org.springframework.stereotype.Service;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/** Reference event-time executor for the shared DSL; establishes semantics mirrored by Spark and Flink jobs. */
@Service
public class LocalFeatureExecutionEngine {
    private final FeatureRegistry registry; private final FeatureExpressionParser parser; private final FeatureServingService serving; private final MeterRegistry metrics;
    private final Map<String, SourceEvent> events = new ConcurrentHashMap<>();
    public LocalFeatureExecutionEngine(FeatureRegistry registry, FeatureExpressionParser parser, FeatureServingService serving, MeterRegistry metrics) { this.registry = registry; this.parser = parser; this.serving = serving; this.metrics = metrics; }
    public EventIngestResult ingest(SourceEvent event) {
        if (events.putIfAbsent(event.eventId(), event) != null) { metrics.counter("feature_events_duplicate_total", "source", event.source()).increment(); return new EventIngestResult(event.eventId(), true, List.of()); }
        List<FeatureDefinition> features = registry.list().stream().filter(f -> f.entity().equals(event.entity()) && f.sources().contains(event.source())).toList();
        Map<String, Object> materialized = new HashMap<>();
        for (FeatureDefinition feature : features) materialized.put(feature.name(), evaluate(parser.parse(feature.expression()), event, feature.sources()));
        if (!materialized.isEmpty()) serving.write(new WriteVectorRequest(event.entity(), event.entityId(), materialized, event.eventTimestamp()));
        metrics.counter("feature_events_processed_total", "source", event.source()).increment(); metrics.counter("features_materialized_total").increment(materialized.size()); return new EventIngestResult(event.eventId(), false, List.copyOf(materialized.keySet()));
    }
    private Object evaluate(FeatureExpression expression, SourceEvent trigger, List<String> sources) {
        List<SourceEvent> window = events.values().stream().filter(e -> e.entity().equals(trigger.entity()) && e.entityId().equals(trigger.entityId()) && sources.contains(e.source()) && !e.eventTimestamp().isAfter(trigger.eventTimestamp()))
                .filter(e -> !expression.isWindowed() || !e.eventTimestamp().isBefore(trigger.eventTimestamp().minus(expression.window()))).sorted(Comparator.comparing(SourceEvent::eventTimestamp)).toList();
        List<Object> values = window.stream().map(e -> e.values().get(expression.field())).filter(Objects::nonNull).toList();
        return switch (expression.operation()) {
            case COUNT -> values.size(); case COUNT_DISTINCT -> values.stream().distinct().count();
            case SUM -> values.stream().mapToDouble(this::number).sum(); case AVG -> values.isEmpty() ? null : values.stream().mapToDouble(this::number).average().orElseThrow();
            case MIN -> values.stream().mapToDouble(this::number).min().isPresent() ? values.stream().mapToDouble(this::number).min().getAsDouble() : null;
            case MAX -> values.stream().mapToDouble(this::number).max().isPresent() ? values.stream().mapToDouble(this::number).max().getAsDouble() : null;
            case LAST_VALUE -> values.isEmpty() ? null : values.get(values.size() - 1);
        };
    }
    private double number(Object value) { if (!(value instanceof Number n)) throw new IllegalArgumentException("Aggregation input must be numeric: " + value); return n.doubleValue(); }
}
