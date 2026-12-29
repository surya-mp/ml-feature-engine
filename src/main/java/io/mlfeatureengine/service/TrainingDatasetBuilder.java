package io.mlfeatureengine.service;

import io.mlfeatureengine.domain.Contracts.DatasetPlan;
import io.mlfeatureengine.domain.Contracts.DatasetRequest;
import io.mlfeatureengine.domain.FeatureDefinition;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import io.mlfeatureengine.domain.Contracts.*;
import io.mlfeatureengine.offline.OfflineStore;

/** Produces the auditable as-of join plan. Spark executes this plan through its adapter. */
@Service
public class TrainingDatasetBuilder {
    private final FeatureRegistry registry; private final OfflineStore offline;
    public TrainingDatasetBuilder(FeatureRegistry registry, OfflineStore offline) { this.registry = registry; this.offline = offline; }
    public DatasetPlan build(DatasetRequest request) {
        registry.label(request.label());
        List<FeatureDefinition> features = registry.getAll(request.features());
        if (features.stream().anyMatch(f -> !f.entity().equals(request.entity())))
            throw new IllegalArgumentException("Every requested feature must belong to entity " + request.entity());
        String joins = features.stream().map(f -> "LEFT JOIN iceberg.feature_values " + f.name()
                + " ON " + f.name() + ".entity_id = e." + request.entity() + "_id"
                + " AND " + f.name() + ".feature_name = '" + f.name() + "'"
                + " AND " + f.name() + ".event_timestamp <= e." + request.eventTimestampColumn()
                + " QUALIFY ROW_NUMBER() OVER (PARTITION BY e." + request.entity() + "_id, e."
                + request.eventTimestampColumn() + " ORDER BY " + f.name() + ".event_timestamp DESC) = 1").reduce("", (a, b) -> a + "\n" + b);
        String sql = "SELECT e.*, l.value AS " + request.label() + "\nFROM " + request.entitySource() + " e\n"
                + joins + "\nLEFT JOIN iceberg.label_values l ON l.entity_id = e." + request.entity() + "_id"
                + " AND l.label_name = '" + request.label() + "' AND l.event_timestamp >= e." + request.eventTimestampColumn();
        return new DatasetPlan(UUID.randomUUID().toString(), "iceberg.training_datasets", sql,
                features.stream().map(FeatureDefinition::name).toList(), request.label(), Instant.now());
    }
    public TrainingDataset execute(DatasetExecutionRequest request) {
        List<FeatureDefinition> definitions = registry.getAll(request.features());
        if (definitions.stream().anyMatch(f -> !f.entity().equals(request.entity()))) throw new IllegalArgumentException("All features must belong to requested entity");
        List<TrainingRow> rows = new java.util.ArrayList<>(); int dropped = 0;
        for (TrainingEvent event : request.events()) {
            if (event.labelTimestamp() != null && event.labelTimestamp().isBefore(event.eventTimestamp())) throw new IllegalArgumentException("Label timestamp cannot precede entity event timestamp");
            var asOf = offline.asOf(request.entity(), event.entityId(), request.features(), event.eventTimestamp());
            if (request.missingValuePolicy() == MissingValuePolicy.DROP_ROW && asOf.size() != request.features().size()) { dropped++; continue; }
            java.util.Map<String, Object> values = new java.util.HashMap<>(); java.util.Map<String, Instant> timestamps = new java.util.HashMap<>();
            for (String feature : request.features()) { var value = asOf.get(feature); values.put(feature, value == null ? null : value.value()); timestamps.put(feature, value == null ? null : value.eventTimestamp()); }
            Object label = event.label();
            if (label == null && request.label() != null) label = offline.history(request.entity(), event.entityId(), "__label__" + request.label(), event.eventTimestamp(), event.labelTimestamp() == null ? Instant.now() : event.labelTimestamp()).stream().findFirst().map(io.mlfeatureengine.offline.FeatureValue::value).orElse(null);
            rows.add(new TrainingRow(event.entityId(), event.eventTimestamp(), label, java.util.Collections.unmodifiableMap(values), java.util.Collections.unmodifiableMap(timestamps)));
        }
        return new TrainingDataset(List.copyOf(rows), dropped);
    }
}
