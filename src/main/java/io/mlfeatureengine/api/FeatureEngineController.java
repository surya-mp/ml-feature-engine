package io.mlfeatureengine.api;

import io.mlfeatureengine.domain.Contracts.*;
import io.mlfeatureengine.domain.FeatureDefinition;
import io.mlfeatureengine.service.*;
import io.mlfeatureengine.consistency.ConsistencyService;
import io.mlfeatureengine.execution.LocalFeatureExecutionEngine;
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
    private final ConsistencyService consistency;
    private final LabelService labels;
    private final LocalFeatureExecutionEngine execution;
    public FeatureEngineController(FeatureRegistry registry, ComputationPlanner planner, MaterializationManager materializations,
                                   TrainingDatasetBuilder datasets, FeatureServingService serving, ConsistencyService consistency, LabelService labels, LocalFeatureExecutionEngine execution) {
        this.registry = registry; this.planner = planner; this.materializations = materializations; this.datasets = datasets; this.serving = serving; this.consistency = consistency; this.labels = labels; this.execution = execution;
    }
    @PostMapping("/entities") @ResponseStatus(HttpStatus.CREATED)
    public EntityDefinition registerEntity(@Valid @RequestBody EntityDefinition entity) { return registry.register(entity); }
    @PostMapping("/labels") @ResponseStatus(HttpStatus.CREATED)
    public LabelDefinition registerLabel(@Valid @RequestBody LabelDefinition label) { return registry.register(label); }
    @PutMapping("/labels/{name}/values") @ResponseStatus(HttpStatus.NO_CONTENT)
    public void writeLabel(@PathVariable String name, @Valid @RequestBody WriteLabelRequest request) { if (!name.equals(request.label())) throw new IllegalArgumentException("Path and body label must match"); labels.write(request); }
    @PostMapping("/events") @ResponseStatus(HttpStatus.ACCEPTED)
    public EventIngestResult ingest(@Valid @RequestBody SourceEvent event) { return execution.ingest(event); }
    @PostMapping("/features") @ResponseStatus(HttpStatus.CREATED)
    public FeatureDefinition registerFeature(@Valid @RequestBody FeatureDefinition feature) { return registry.register(feature); }
    @GetMapping("/features") public List<FeatureDefinition> listFeatures(@RequestParam(required = false) String query, @RequestParam(required = false) String entity,
                                                                           @RequestParam(required = false) String owner, @RequestParam(required = false) String tag) { return registry.search(query, entity, owner, tag); }
    @GetMapping("/features/{name}") public FeatureDefinition feature(@PathVariable String name) { return registry.get(name); }
    @PostMapping("/plans") public ComputationPlanner.ExecutionPlan plan(@RequestBody List<String> features) { return planner.plan(registry.getAll(features)); }
    @PostMapping("/plans/logical") public io.mlfeatureengine.expression.LogicalFeaturePlan logicalPlan(@RequestBody List<String> features) { return planner.logicalPlan(features); }
    @PostMapping("/materializations") @ResponseStatus(HttpStatus.ACCEPTED)
    public MaterializationJob materialize(@Valid @RequestBody MaterializationRequest request) { return materializations.submit(request); }
    @GetMapping("/materializations/{id}") public MaterializationJob materialization(@PathVariable String id) { return materializations.get(id); }
    @GetMapping("/materializations") public java.util.List<MaterializationJob> materializations() { return materializations.jobs(); }
    @PostMapping("/materializations/{id}/cancel") public MaterializationJob cancel(@PathVariable String id) { return materializations.cancel(id); }
    @PostMapping("/materializations/{id}/retry") public MaterializationJob retry(@PathVariable String id) { return materializations.retry(id); }
    @PutMapping("/materializations/{id}/checkpoint") public Checkpoint checkpoint(@PathVariable String id, @RequestBody Checkpoint checkpoint) { return materializations.checkpoint(id, checkpoint.sourceOffset(), checkpoint.watermark()); }
    @GetMapping("/materializations/{id}/checkpoint") public Checkpoint checkpoint(@PathVariable String id) { return materializations.checkpoint(id).orElseThrow(() -> new java.util.NoSuchElementException("Checkpoint not found: " + id)); }
    @PostMapping("/datasets") public DatasetPlan dataset(@Valid @RequestBody DatasetRequest request) { return datasets.build(request); }
    @PostMapping("/datasets/execute") public TrainingDataset executeDataset(@Valid @RequestBody DatasetExecutionRequest request) { return datasets.execute(request); }
    @PutMapping("/online/{entity}/{entityId}") @ResponseStatus(HttpStatus.NO_CONTENT)
    public void writeOnline(@PathVariable String entity, @PathVariable String entityId, @Valid @RequestBody WriteVectorRequest request) {
        if (!entity.equals(request.entity()) || !entityId.equals(request.entityId())) throw new IllegalArgumentException("Path and body entity identifiers must match");
        serving.write(request);
    }
    @GetMapping("/online/{entity}/{entityId}")
    public FeatureVector online(@PathVariable String entity, @PathVariable String entityId,
                                @RequestParam(required = false) List<String> features) { return serving.get(entity, entityId, features); }
    @PostMapping("/online/batch") public List<FeatureVector> onlineBatch(@Valid @RequestBody BatchFeatureRequest request) { return serving.getBatch(request.entity(), request.entityIds(), request.features()); }
    @GetMapping("/quality/{feature}") public QualityReport quality(@PathVariable String feature) { return serving.quality(feature); }
    @PostMapping("/consistency/check") public ConsistencyReport consistency(@Valid @RequestBody ConsistencyRequest request) { return consistency.compare(request); }

    @ExceptionHandler({IllegalArgumentException.class, NoSuchElementException.class})
    @ResponseStatus(HttpStatus.UNPROCESSABLE_ENTITY)
    public ErrorResponse invalid(RuntimeException ex) { return new ErrorResponse("INVALID_REQUEST", ex.getMessage()); }
    public record ErrorResponse(String code, String message) { }
}
