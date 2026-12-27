package io.mlfeatureengine.domain;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Immutable, declarative contract registered by a feature owner. */
public record FeatureDefinition(
        @NotBlank String name,
        @NotBlank String entity,
        @NotBlank String valueType,
        @NotBlank String expression,
        @NotEmpty List<String> sources,
        List<String> dependencies,
        @NotNull ComputeMode computeMode,
        @NotBlank String owner,
        Duration freshnessSla,
        Map<String, String> tags,
        Integer version,
        Instant registeredAt) {
    public enum ComputeMode { BATCH, STREAM }

    public FeatureDefinition versioned(int nextVersion) {
        return new FeatureDefinition(name, entity, valueType, expression, sources,
                dependencies == null ? List.of() : List.copyOf(dependencies), computeMode, owner,
                freshnessSla, tags == null ? Map.of() : Map.copyOf(tags), nextVersion, Instant.now());
    }
}
