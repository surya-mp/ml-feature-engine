package io.mlfeatureengine.service;

import io.mlfeatureengine.adapter.ExecutionAdapter;
import io.mlfeatureengine.domain.Contracts.MaterializationJob;
import io.mlfeatureengine.domain.Contracts.MaterializationRequest;
import io.mlfeatureengine.domain.Contracts.JobStatus;
import io.mlfeatureengine.domain.FeatureDefinition;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class MaterializationManager {
    private final FeatureRegistry registry;
    private final ComputationPlanner planner;
    private final ExecutionAdapter execution;
    private final Map<String, MaterializationJob> jobs = new ConcurrentHashMap<>();
    public MaterializationManager(FeatureRegistry registry, ComputationPlanner planner, ExecutionAdapter execution) {
        this.registry = registry; this.planner = planner; this.execution = execution;
    }
    public MaterializationJob submit(MaterializationRequest request) {
        if (!request.end().isAfter(request.start())) throw new IllegalArgumentException("end must be after start");
        List<FeatureDefinition> features = registry.getAll(request.features());
        ComputationPlanner.ExecutionPlan plan = planner.plan(features);
        String runner = plan.runner();
        MaterializationJob job = new MaterializationJob(UUID.randomUUID().toString(), request.features(), runner,
                request.start(), request.end(), request.backfill(), JobStatus.SUBMITTED, Instant.now());
        jobs.put(job.id(), job);
        execution.submit(job, features);
        return job;
    }
    public MaterializationJob get(String id) { return Optional.ofNullable(jobs.get(id)).orElseThrow(() -> new NoSuchElementException("Materialization job not found: " + id)); }
}
