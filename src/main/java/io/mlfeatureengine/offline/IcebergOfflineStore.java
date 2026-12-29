package io.mlfeatureengine.offline;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import java.time.Instant;
import java.util.*;

/** Iceberg-backed write path. Table scans are the next implementation step. */
@Component
@ConditionalOnProperty(name = "feature-engine.offline-store", havingValue = "iceberg")
public class IcebergOfflineStore implements OfflineStore {
    private final IcebergAppendService append; private final ObjectMapper json;
    public IcebergOfflineStore(IcebergAppendService append, ObjectMapper json) { this.append = append; this.json = json; }
    public void write(Collection<FeatureValue> values) { append.append(values); }
    public Map<String, FeatureValue> asOf(String entity, String entityId, Collection<String> features, Instant timestamp) {
        Map<String, FeatureValue> result = new HashMap<>(); for (String feature : features) history(entity, entityId, feature, Instant.EPOCH, timestamp).stream().max(Comparator.comparing(FeatureValue::eventTimestamp)).ifPresent(v -> result.put(feature, v)); return Map.copyOf(result);
    }
    public List<FeatureValue> history(String entity, String entityId, String feature, Instant start, Instant end) {
        var filter = Expressions.and(Expressions.equal("entity", entity), Expressions.and(Expressions.equal("entity_id", entityId), Expressions.equal("feature_name", feature)));
        List<FeatureValue> values = new ArrayList<>(); for (Record row : IcebergGenerics.read(append.table()).where(filter).build()) { FeatureValue value = map(row); if (!value.eventTimestamp().isBefore(start) && !value.eventTimestamp().isAfter(end)) values.add(value); }
        return values.stream().sorted(Comparator.comparing(FeatureValue::eventTimestamp)).toList();
    }
    private FeatureValue map(Record row) { try { return new FeatureValue((String) row.getField("feature_name"), (Integer) row.getField("feature_version"), (String) row.getField("entity"), (String) row.getField("entity_id"), toInstant(row.getField("event_timestamp")), json.readValue((String) row.getField("value_json"), Object.class), (String) row.getField("commit_id"), toInstant(row.getField("ingested_at"))); } catch (Exception e) { throw new IllegalStateException("Could not read Iceberg feature row", e); } }
    private Instant toInstant(Object value) {
        if (value instanceof Long micros) return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1_000L);
        if (value instanceof java.time.OffsetDateTime time) return time.toInstant();
        return (Instant) value;
    }
}
