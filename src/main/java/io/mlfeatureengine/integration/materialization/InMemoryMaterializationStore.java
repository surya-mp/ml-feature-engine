package io.mlfeatureengine.integration.materialization;

import io.mlfeatureengine.domain.Contracts.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Component
@ConditionalOnProperty(name = "feature-engine.registry-store", havingValue = "in-memory", matchIfMissing = true)
public class InMemoryMaterializationStore implements MaterializationStore {
    private final Map<String, MaterializationJob> jobs = new ConcurrentHashMap<>(); private final Map<String, Checkpoint> checkpoints = new ConcurrentHashMap<>();
    public MaterializationJob save(MaterializationJob job) { jobs.put(job.id(), job); return job; }
    public Optional<MaterializationJob> findJob(String id) { return Optional.ofNullable(jobs.get(id)); }
    public Checkpoint saveCheckpoint(Checkpoint checkpoint) { checkpoints.put(checkpoint.jobId(), checkpoint); return checkpoint; }
    public Optional<Checkpoint> findCheckpoint(String jobId) { return Optional.ofNullable(checkpoints.get(jobId)); }
}
