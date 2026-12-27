package io.mlfeatureengine.service;

import io.mlfeatureengine.adapter.ExecutionAdapter;
import io.mlfeatureengine.domain.Contracts.MaterializationJob;
import io.mlfeatureengine.domain.Contracts.MaterializationRequest;
import io.mlfeatureengine.domain.Contracts.JobStatus;
import io.mlfeatureengine.domain.Contracts.Checkpoint;
import io.mlfeatureengine.domain.FeatureDefinition;
import io.mlfeatureengine.integration.materialization.MaterializationStore;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class MaterializationManager {
    private final FeatureRegistry registry;
    private final ComputationPlanner planner;
    private final ExecutionAdapter execution;
    private final MaterializationStore store;
    public MaterializationManager(FeatureRegistry registry, ComputationPlanner planner, ExecutionAdapter execution, MaterializationStore store) {
        this.registry = registry; this.planner = planner; this.execution = execution; this.store = store;
    }
    public MaterializationJob submit(MaterializationRequest request) {
        if (!request.end().isAfter(request.start())) throw new IllegalArgumentException("end must be after start");
        List<FeatureDefinition> features = registry.getAll(request.features());
        ComputationPlanner.ExecutionPlan plan = planner.plan(features);
        String runner = plan.runner();
        MaterializationJob job = new MaterializationJob(UUID.randomUUID().toString(), request.features(), runner,
                request.start(), request.end(), request.backfill(), JobStatus.SUBMITTED, Instant.now());
        store.save(job);
        execution.submit(job, features);
        return job;
    }
    public MaterializationJob get(String id) { return store.findJob(id).orElseThrow(() -> new NoSuchElementException("Materialization job not found: " + id)); }
    public MaterializationJob transition(String id, JobStatus target) {
        MaterializationJob current = get(id);
            if (current.status() == JobStatus.SUCCEEDED || current.status() == JobStatus.FAILED) throw new IllegalStateException("Terminal jobs cannot transition");
            if (target == JobStatus.PLANNED) throw new IllegalArgumentException("Cannot transition back to PLANNED");
        return store.save(new MaterializationJob(current.id(), current.features(), current.runner(), current.start(), current.end(), current.backfill(), target, current.createdAt()));
    }
    public Checkpoint checkpoint(String id, String sourceOffset, Instant watermark) { get(id); return store.saveCheckpoint(new Checkpoint(id, sourceOffset, watermark, Instant.now())); }
    public Optional<Checkpoint> checkpoint(String id) { return store.findCheckpoint(id); }
}
