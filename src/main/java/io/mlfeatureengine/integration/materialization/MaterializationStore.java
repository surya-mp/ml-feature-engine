package io.mlfeatureengine.integration.materialization;

import io.mlfeatureengine.domain.Contracts.Checkpoint;
import io.mlfeatureengine.domain.Contracts.MaterializationJob;
import java.util.Optional;
import java.util.List;

/** Durable lifecycle boundary. Implementations must atomically persist job status and checkpoints. */
public interface MaterializationStore {
    MaterializationJob save(MaterializationJob job);
    Optional<MaterializationJob> findJob(String id);
    List<MaterializationJob> findAllJobs();
    Checkpoint saveCheckpoint(Checkpoint checkpoint);
    Optional<Checkpoint> findCheckpoint(String jobId);
}
