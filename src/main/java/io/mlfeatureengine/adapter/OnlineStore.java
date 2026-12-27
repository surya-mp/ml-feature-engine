package io.mlfeatureengine.adapter;

import io.mlfeatureengine.domain.Contracts.FeatureVector;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

/** Online storage boundary; Cassandra implementation belongs behind this contract. */
public interface OnlineStore {
    void upsert(String entity, String entityId, Map<String, Object> values, Instant eventTimestamp);
    Optional<FeatureVector> get(String entity, String entityId);
    Optional<Instant> latestFeatureTimestamp(String featureName);
}
