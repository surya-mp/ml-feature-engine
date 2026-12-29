package io.mlfeatureengine.offline;

import org.springframework.stereotype.Component;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/** Local Iceberg-compatible semantics: append-only event-time values with commit-level idempotency. */
@Component
@ConditionalOnProperty(name = "feature-engine.offline-store", havingValue = "in-memory", matchIfMissing = true)
public class InMemoryOfflineStore implements OfflineStore {
    private final Map<String, FeatureValue> values = new ConcurrentHashMap<>();
    public void write(Collection<FeatureValue> incoming) {
        incoming.forEach(value -> values.putIfAbsent(key(value), value));
    }
    public Map<String, FeatureValue> asOf(String entity, String entityId, Collection<String> features, Instant timestamp) {
        Map<String, FeatureValue> out = new HashMap<>();
        for (String feature : features) values.values().stream().filter(v -> v.entity().equals(entity) && v.entityId().equals(entityId) && v.feature().equals(feature) && !v.eventTimestamp().isAfter(timestamp))
                .max(Comparator.comparing(FeatureValue::eventTimestamp).thenComparing(FeatureValue::ingestedAt)).ifPresent(v -> out.put(feature, v));
        return Map.copyOf(out);
    }
    public List<FeatureValue> history(String entity, String entityId, String feature, Instant start, Instant end) {
        return values.values().stream().filter(v -> v.entity().equals(entity) && v.entityId().equals(entityId) && v.feature().equals(feature) && !v.eventTimestamp().isBefore(start) && !v.eventTimestamp().isAfter(end)).sorted(Comparator.comparing(FeatureValue::eventTimestamp)).toList();
    }
    private String key(FeatureValue value) { return String.join("|", value.commitId(), value.feature(), value.entity(), value.entityId(), value.eventTimestamp().toString()); }
}
