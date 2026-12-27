package io.mlfeatureengine.api;

import io.mlfeatureengine.domain.Contracts.*;
import io.mlfeatureengine.domain.FeatureDefinition;
import io.mlfeatureengine.service.*;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import java.util.List;
import java.util.NoSuchElementException;

@RestController
@RequestMapping("/v1")
public class FeatureEngineController {
    private final FeatureRegistry registry; private final ComputationPlanner planner;
    private final MaterializationManager materializations; private final TrainingDatasetBuilder datasets;
    private final FeatureServingService serving;
    public FeatureEngineController(FeatureRegistry registry, ComputationPlanner planner, MaterializationManager materializations,
                                   TrainingDatasetBuilder datasets, FeatureServingService serving) {
        this.registry = registry; this.planner = planner; this.materializations = materializations; this.datasets = datasets; this.serving = serving;
    }
    @PostMapping("/entities") @ResponseStatus(HttpStatus.CREATED)
    public EntityDefinition registerEntity(@Valid @RequestBody EntityDefinition entity) { return registry.register(entity); }
    @PostMapping("/labels") @ResponseStatus(HttpStatus.CREATED)
    public LabelDefinition registerLabel(@Valid @RequestBody LabelDefinition label) { return registry.register(label); }
    @PostMapping("/features") @ResponseStatus(HttpStatus.CREATED)
    public FeatureDefinition registerFeature(@Valid @RequestBody FeatureDefinition feature) { return registry.register(feature); }
    @GetMapping("/features") public List<FeatureDefinition> listFeatures() { return registry.list(); }
    @GetMapping("/features/{name}") public FeatureDefinition feature(@PathVariable String name) { return registry.get(name); }
    @PostMapping("/plans") public ComputationPlanner.ExecutionPlan plan(@RequestBody List<String> features) { return planner.plan(registry.getAll(features)); }
    @PostMapping("/materializations") @ResponseStatus(HttpStatus.ACCEPTED)
    public MaterializationJob materialize(@Valid @RequestBody MaterializationRequest request) { return materializations.submit(request); }
    @GetMapping("/materializations/{id}") public MaterializationJob materialization(@PathVariable String id) { return materializations.get(id); }
    @PostMapping("/datasets") public DatasetPlan dataset(@Valid @RequestBody DatasetRequest request) { return datasets.build(request); }
    @PutMapping("/online/{entity}/{entityId}") @ResponseStatus(HttpStatus.NO_CONTENT)
    public void writeOnline(@PathVariable String entity, @PathVariable String entityId, @Valid @RequestBody WriteVectorRequest request) {
        if (!entity.equals(request.entity()) || !entityId.equals(request.entityId())) throw new IllegalArgumentException("Path and body entity identifiers must match");
        serving.write(request);
    }
    @GetMapping("/online/{entity}/{entityId}")
    public FeatureVector online(@PathVariable String entity, @PathVariable String entityId,
                                @RequestParam(required = false) List<String> features) { return serving.get(entity, entityId, features); }
    @GetMapping("/quality/{feature}") public QualityReport quality(@PathVariable String feature) { return serving.quality(feature); }

    @ExceptionHandler({IllegalArgumentException.class, NoSuchElementException.class})
    @ResponseStatus(HttpStatus.UNPROCESSABLE_ENTITY)
    public ErrorResponse invalid(RuntimeException ex) { return new ErrorResponse("INVALID_REQUEST", ex.getMessage()); }
    public record ErrorResponse(String code, String message) { }
}
