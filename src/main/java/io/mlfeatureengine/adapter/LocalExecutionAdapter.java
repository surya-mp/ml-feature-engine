package io.mlfeatureengine.adapter;

import io.mlfeatureengine.domain.Contracts.MaterializationJob;
import io.mlfeatureengine.domain.FeatureDefinition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import java.util.List;

/** Development adapter. Replace with Spark/Flink submitters in production. */
@Component
@ConditionalOnProperty(name = "feature-engine.execution.adapter", havingValue = "local", matchIfMissing = true)
public class LocalExecutionAdapter implements ExecutionAdapter {
    private static final Logger log = LoggerFactory.getLogger(LocalExecutionAdapter.class);
    public String name() { return "local"; }
    public void submit(MaterializationJob job, List<FeatureDefinition> features) {
        log.info("Accepted {} materialization {} for {} feature(s)", job.backfill() ? "backfill" : "incremental",
                job.id(), features.size());
    }
}
