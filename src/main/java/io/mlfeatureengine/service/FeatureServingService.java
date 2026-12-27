package io.mlfeatureengine.service;

import io.mlfeatureengine.adapter.OnlineStore;
import io.mlfeatureengine.domain.Contracts.FeatureVector;
import io.mlfeatureengine.domain.Contracts.QualityReport;
import io.mlfeatureengine.domain.Contracts.WriteVectorRequest;
import io.mlfeatureengine.domain.FeatureDefinition;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

@Service
public class FeatureServingService {
    private final OnlineStore store; private final FeatureRegistry registry;
    public FeatureServingService(OnlineStore store, FeatureRegistry registry) { this.store = store; this.registry = registry; }
    public void write(WriteVectorRequest request) { store.upsert(request.entity(), request.entityId(), request.values(), request.eventTimestamp()); }
    public FeatureVector get(String entity, String entityId, List<String> requested) {
        FeatureVector vector = store.get(entity, entityId).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No online features for entity " + entityId));
        Map<String, Object> values = requested == null || requested.isEmpty() ? vector.values() : vector.values().entrySet().stream()
                .filter(e -> requested.contains(e.getKey())).collect(java.util.stream.Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Map<String, Instant> timestamps = values.keySet().stream().collect(java.util.stream.Collectors.toMap(n -> n, n -> vector.featureTimestamps().get(n)));
        return new FeatureVector(vector.entity(), vector.entityId(), vector.eventTimestamp(), values, timestamps);
    }
    public QualityReport quality(String featureName) {
        FeatureDefinition feature = registry.get(featureName);
        Instant latest = store.latestFeatureTimestamp(featureName).orElse(null);
        if (latest == null) return new QualityReport(featureName, feature.version(), null, "NO_DATA", "No value materialized to the online store");
        boolean stale = feature.freshnessSla() != null && latest.plus(feature.freshnessSla()).isBefore(Instant.now());
        return new QualityReport(featureName, feature.version(), latest, stale ? "STALE" : "HEALTHY",
                stale ? "Latest value exceeds freshness SLA" : "Latest value is within freshness SLA");
    }
}
