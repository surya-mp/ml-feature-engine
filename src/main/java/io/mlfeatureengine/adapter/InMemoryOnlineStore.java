package io.mlfeatureengine.adapter;

import io.mlfeatureengine.domain.Contracts.FeatureVector;
import org.springframework.stereotype.Component;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Component
@ConditionalOnProperty(name = "feature-engine.online-store", havingValue = "in-memory", matchIfMissing = true)
public class InMemoryOnlineStore implements OnlineStore {
    private final Map<String, FeatureVector> vectors = new ConcurrentHashMap<>();
    public void upsert(String entity, String entityId, Map<String, Object> values, Instant timestamp) {
        Instant at = timestamp == null ? Instant.now() : timestamp;
        String key = entity + ":" + entityId;
        vectors.compute(key, (ignored, previous) -> {
            Map<String, Object> merged = new java.util.HashMap<>(previous == null ? Map.of() : previous.values());
            Map<String, Instant> observed = new java.util.HashMap<>(previous == null ? Map.of() : previous.featureTimestamps());
            merged.putAll(values); values.keySet().forEach(name -> observed.put(name, at));
            return new FeatureVector(entity, entityId, at, Map.copyOf(merged), Map.copyOf(observed));
        });
    }
    public Optional<FeatureVector> get(String entity, String entityId) { return Optional.ofNullable(vectors.get(entity + ":" + entityId)); }
    public Optional<Instant> latestFeatureTimestamp(String featureName) {
        return vectors.values().stream().map(v -> v.featureTimestamps().get(featureName)).filter(java.util.Objects::nonNull).max(Instant::compareTo);
    }
}
