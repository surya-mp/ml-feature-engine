package io.mlfeatureengine.service;

import io.mlfeatureengine.domain.Contracts.DatasetPlan;
import io.mlfeatureengine.domain.Contracts.DatasetRequest;
import io.mlfeatureengine.domain.FeatureDefinition;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Produces the auditable as-of join plan. Spark executes this plan through its adapter. */
@Service
public class TrainingDatasetBuilder {
    private final FeatureRegistry registry;
    public TrainingDatasetBuilder(FeatureRegistry registry) { this.registry = registry; }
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
}
