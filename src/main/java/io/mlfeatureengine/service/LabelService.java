package io.mlfeatureengine.service;

import io.mlfeatureengine.domain.Contracts.WriteLabelRequest;
import io.mlfeatureengine.offline.FeatureValue;
import io.mlfeatureengine.offline.OfflineStore;
import org.springframework.stereotype.Service;
import java.time.Instant;

@Service
public class LabelService {
    private final FeatureRegistry registry; private final OfflineStore offline;
    public LabelService(FeatureRegistry registry, OfflineStore offline) { this.registry = registry; this.offline = offline; }
    public void write(WriteLabelRequest request) {
        registry.label(request.label());
        offline.write(java.util.List.of(new FeatureValue("__label__" + request.label(), 1, request.entity(), request.entityId(), request.eventTimestamp(), request.value(), "label-" + request.entityId() + "-" + request.label() + "-" + request.eventTimestamp(), Instant.now())));
    }
}
