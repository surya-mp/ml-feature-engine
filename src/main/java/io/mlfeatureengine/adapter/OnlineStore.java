package io.mlfeatureengine.adapter;

import io.mlfeatureengine.domain.Contracts.FeatureVector;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Collection;

/** Online storage boundary; Cassandra implementation belongs behind this contract. */
public interface OnlineStore {
    void upsert(String entity, String entityId, Map<String, Object> values, Instant eventTimestamp);
    Optional<FeatureVector> get(String entity, String entityId);
    default Map<String, FeatureVector> getBatch(String entity, Collection<String> entityIds) {
        Map<String, FeatureVector> values = new java.util.LinkedHashMap<>();
        for (String entityId : entityIds) get(entity, entityId).ifPresent(vector -> values.put(entityId, vector));
        return Map.copyOf(values);
    }
    Optional<Instant> latestFeatureTimestamp(String featureName);
}
