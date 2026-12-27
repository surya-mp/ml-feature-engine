package io.mlfeatureengine.integration.registry;

import io.mlfeatureengine.domain.Contracts.EntityDefinition;
import io.mlfeatureengine.domain.Contracts.LabelDefinition;
import io.mlfeatureengine.domain.FeatureDefinition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Component
@ConditionalOnProperty(name = "feature-engine.registry-store", havingValue = "in-memory", matchIfMissing = true)
public class InMemoryRegistryStore implements RegistryStore {
    private final Map<String, NavigableMap<Integer, FeatureDefinition>> features = new ConcurrentHashMap<>();
    private final Map<String, EntityDefinition> entities = new ConcurrentHashMap<>();
    private final Map<String, LabelDefinition> labels = new ConcurrentHashMap<>();
    public FeatureDefinition saveFeature(FeatureDefinition candidate) {
        synchronized (features) {
            var versions = features.computeIfAbsent(candidate.name(), ignored -> new TreeMap<>());
            var saved = candidate.versioned(versions.isEmpty() ? 1 : versions.lastKey() + 1); versions.put(saved.version(), saved); return saved;
        }
    }
    public Optional<FeatureDefinition> latestFeature(String name) { return Optional.ofNullable(features.get(name)).map(v -> v.lastEntry().getValue()); }
    public List<FeatureDefinition> latestFeatures() { return features.values().stream().map(v -> v.lastEntry().getValue()).toList(); }
    public EntityDefinition saveEntity(EntityDefinition entity) { entities.put(entity.name(), entity); return entity; }
    public Optional<EntityDefinition> entity(String name) { return Optional.ofNullable(entities.get(name)); }
    public LabelDefinition saveLabel(LabelDefinition label) { labels.put(label.name(), label); return label; }
    public Optional<LabelDefinition> label(String name) { return Optional.ofNullable(labels.get(name)); }
}
