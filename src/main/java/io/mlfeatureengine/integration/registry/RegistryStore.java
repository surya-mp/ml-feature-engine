package io.mlfeatureengine.integration.registry;

import io.mlfeatureengine.domain.Contracts.EntityDefinition;
import io.mlfeatureengine.domain.Contracts.LabelDefinition;
import io.mlfeatureengine.domain.FeatureDefinition;
import java.util.List;
import java.util.Optional;

/** Persistence boundary for registry metadata. PostgreSQL and local implementations share this contract. */
public interface RegistryStore {
    FeatureDefinition saveFeature(FeatureDefinition definition);
    Optional<FeatureDefinition> latestFeature(String name);
    List<FeatureDefinition> latestFeatures();
    EntityDefinition saveEntity(EntityDefinition entity);
    Optional<EntityDefinition> entity(String name);
    LabelDefinition saveLabel(LabelDefinition label);
    Optional<LabelDefinition> label(String name);
}
