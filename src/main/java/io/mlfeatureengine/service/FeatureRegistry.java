package io.mlfeatureengine.service;

import io.mlfeatureengine.domain.Contracts.EntityDefinition;
import io.mlfeatureengine.domain.Contracts.LabelDefinition;
import io.mlfeatureengine.domain.FeatureDefinition;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import io.mlfeatureengine.integration.registry.RegistryStore;
import io.mlfeatureengine.expression.FeatureExpressionParser;
import java.util.*;

@Service
public class FeatureRegistry {
    private final RegistryStore store;
    private final FeatureExpressionParser expressions;
    public FeatureRegistry(RegistryStore store, FeatureExpressionParser expressions) { this.store = store; this.expressions = expressions; }

    public FeatureDefinition register(FeatureDefinition candidate) {
        validate(candidate);
        return store.saveFeature(candidate);
    }
    public List<FeatureDefinition> list() { return store.latestFeatures().stream().sorted(Comparator.comparing(FeatureDefinition::name)).toList(); }
    public List<FeatureDefinition> search(String query, String entity, String owner, String tag) {
        String needle = query == null ? "" : query.toLowerCase(Locale.ROOT);
        return list().stream().filter(f -> entity == null || entity.equals(f.entity())).filter(f -> owner == null || owner.equals(f.owner()))
                .filter(f -> tag == null || f.tags().containsKey(tag) || f.tags().containsValue(tag))
                .filter(f -> needle.isBlank() || f.name().toLowerCase(Locale.ROOT).contains(needle) || f.expression().toLowerCase(Locale.ROOT).contains(needle) || f.owner().toLowerCase(Locale.ROOT).contains(needle)).toList();
    }
    public FeatureDefinition get(String name) {
        return store.latestFeature(name).orElseThrow(() -> notFound("Feature", name));
    }
    public List<FeatureDefinition> getAll(List<String> names) { return names.stream().map(this::get).toList(); }
    public EntityDefinition register(EntityDefinition entity) { return store.saveEntity(entity); }
    public LabelDefinition register(LabelDefinition label) { return store.saveLabel(label); }
    public LabelDefinition label(String name) { return store.label(name).orElseThrow(() -> notFound("Label", name)); }

    private void validate(FeatureDefinition f) {
        expressions.validateResultType(expressions.parse(f.expression()), f.valueType());
        if (store.entity(f.entity()).isEmpty()) throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, "Unknown entity: " + f.entity());
        store.latestFeature(f.name()).ifPresent(existing -> {
            if (!existing.entity().equals(f.entity()) || !existing.valueType().equalsIgnoreCase(f.valueType()))
                throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, "Feature versions cannot change entity or valueType; register a new feature name");
        });
        if (f.dependencies() != null) for (String dependency : f.dependencies()) {
            if (dependency.equals(f.name())) throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, "A feature cannot depend on itself");
            if (store.latestFeature(dependency).isEmpty()) throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, "Unknown dependency: " + dependency);
        }
    }
    private ResponseStatusException notFound(String type, String name) { return new ResponseStatusException(HttpStatus.NOT_FOUND, type + " not found: " + name); }
}
