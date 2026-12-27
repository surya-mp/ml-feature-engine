package io.mlfeatureengine.adapter;

import io.mlfeatureengine.domain.Contracts.MaterializationJob;
import io.mlfeatureengine.domain.FeatureDefinition;
import java.util.List;

/** Boundary to compute runtimes. Implementations submit jobs; they never execute transformations in the API. */
public interface ExecutionAdapter {
    String name();
    void submit(MaterializationJob job, List<FeatureDefinition> features);
}
