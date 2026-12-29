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
        rejectOverlappingWork(request);
        List<FeatureDefinition> features = registry.getAll(request.features());
        ComputationPlanner.ExecutionPlan plan = planner.plan(features);
        String runner = plan.runner();
        MaterializationJob job = new MaterializationJob(UUID.randomUUID().toString(), request.features(), runner,
                request.start(), request.end(), request.backfill(), JobStatus.SUBMITTED, Instant.now());
        store.save(job); // Persist before submission so a process crash cannot lose the intent.
        try {
            execution.submit(job, features);
        } catch (RuntimeException failure) {
            store.save(withStatus(job, JobStatus.FAILED));
            throw failure;
        }
        return job;
    }
    public MaterializationJob get(String id) { return store.findJob(id).orElseThrow(() -> new NoSuchElementException("Materialization job not found: " + id)); }
    public MaterializationJob transition(String id, JobStatus target) {
        MaterializationJob current = get(id);
            if (current.status() == JobStatus.SUCCEEDED || current.status() == JobStatus.FAILED || current.status() == JobStatus.CANCELLED) throw new IllegalStateException("Terminal jobs cannot transition");
            if (target == JobStatus.PLANNED) throw new IllegalArgumentException("Cannot transition back to PLANNED");
        return store.save(withStatus(current, target));
    }
    public MaterializationJob cancel(String id) { return transition(id, JobStatus.CANCELLED); }
    /** Retry only a failed submission, preserving the job id so downstream commit ids stay idempotent. */
    public MaterializationJob retry(String id) {
        MaterializationJob current = get(id);
        if (current.status() != JobStatus.FAILED) throw new IllegalStateException("Only FAILED jobs can be retried");
        MaterializationJob submitted = withStatus(current, JobStatus.SUBMITTED);
        store.save(submitted);
        try {
            execution.submit(submitted, registry.getAll(submitted.features()));
            return submitted;
        } catch (RuntimeException failure) {
            store.save(withStatus(submitted, JobStatus.FAILED));
            throw failure;
        }
    }
    public List<MaterializationJob> jobs() { return store.findAllJobs(); }
    public Checkpoint checkpoint(String id, String sourceOffset, Instant watermark) { get(id); return store.saveCheckpoint(new Checkpoint(id, sourceOffset, watermark, Instant.now())); }
    public Optional<Checkpoint> checkpoint(String id) { return store.findCheckpoint(id); }
    private MaterializationJob withStatus(MaterializationJob job, JobStatus status) {
        return new MaterializationJob(job.id(), job.features(), job.runner(), job.start(), job.end(), job.backfill(), status, job.createdAt());
    }
    private void rejectOverlappingWork(MaterializationRequest request) {
        boolean conflict = store.findAllJobs().stream().anyMatch(existing ->
                existing.status() == JobStatus.SUBMITTED && overlaps(existing.start(), existing.end(), request.start(), request.end()) &&
                        existing.features().stream().anyMatch(request.features()::contains));
        if (conflict) throw new IllegalStateException("An active materialization already overlaps this feature interval");
    }
    private boolean overlaps(Instant leftStart, Instant leftEnd, Instant rightStart, Instant rightEnd) {
        return leftStart.isBefore(rightEnd) && rightStart.isBefore(leftEnd);
    }
}
