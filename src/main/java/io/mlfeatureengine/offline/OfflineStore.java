package io.mlfeatureengine.offline;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;

public interface OfflineStore {
    void write(Collection<FeatureValue> values);
    Map<String, FeatureValue> asOf(String entity, String entityId, Collection<String> features, Instant timestamp);
    List<FeatureValue> history(String entity, String entityId, String feature, Instant start, Instant end);
}
