package io.mlfeatureengine.integration.source;

import io.mlfeatureengine.service.MaterializationManager;
import org.springframework.stereotype.Component;
import java.time.Instant;

/** Callback target for Flink job status/checkpoint webhooks. */
@Component
public class FlinkCheckpointReporter {
    private final MaterializationManager materializations;
    public FlinkCheckpointReporter(MaterializationManager materializations) { this.materializations = materializations; }
    public void checkpoint(String materializationId, String kafkaOffset, Instant watermark) { materializations.checkpoint(materializationId, kafkaOffset, watermark); }
}
