package io.mlfeatureengine.domain;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.List;
import java.util.Map;

public final class Contracts {
    private Contracts() { }

    public record LabelDefinition(@NotBlank String name, @NotBlank String entity, @NotBlank String expression,
                                  @NotBlank String source, @NotBlank String owner) { }
    public record EntityDefinition(@NotBlank String name, @NotBlank String joinKey, String description) { }
    public record MaterializationRequest(@NotEmpty List<String> features, @NotNull Instant start,
                                         @NotNull Instant end, boolean backfill) { }
    public record MaterializationJob(String id, List<String> features, String runner, Instant start,
                                     Instant end, boolean backfill, JobStatus status, Instant createdAt) { }
    public enum JobStatus { PLANNED, SUBMITTED, SUCCEEDED, FAILED, CANCELLED }
    public record Checkpoint(String jobId, String sourceOffset, Instant watermark, Instant recordedAt) { }
    public record DatasetRequest(@NotBlank String entity, @NotBlank String entitySource,
                                 @NotBlank String eventTimestampColumn, @NotBlank String label,
                                 @NotEmpty List<String> features, Instant start, Instant end) { }
    public record DatasetPlan(String id, String offlineTable, String pointInTimeSql, List<String> features,
                              String label, Instant createdAt) { }
    public record TrainingEvent(@NotBlank String entityId, @NotNull Instant eventTimestamp, Object label, Instant labelTimestamp) { }
    public record DatasetExecutionRequest(@NotBlank String entity, String label, @NotEmpty List<String> features,
                                          @NotEmpty List<TrainingEvent> events, MissingValuePolicy missingValuePolicy) { }
    public enum MissingValuePolicy { KEEP_NULLS, DROP_ROW }
    public record TrainingRow(String entityId, Instant eventTimestamp, Object label, Map<String, Object> features,
                              Map<String, Instant> featureTimestamps) { }
    public record TrainingDataset(List<TrainingRow> rows, int droppedRows) { }
    public record FeatureVector(String entity, String entityId, Instant eventTimestamp, Map<String, Object> values,
                                Map<String, Instant> featureTimestamps) { }
    public record WriteVectorRequest(@NotBlank String entity, @NotBlank String entityId,
                                     @NotEmpty Map<String, Object> values, Instant eventTimestamp) { }
    public record WriteLabelRequest(@NotBlank String entity, @NotBlank String entityId, @NotBlank String label,
                                    Object value, @NotNull Instant eventTimestamp) { }
    public record SourceEvent(@NotBlank String eventId, @NotBlank String source, @NotBlank String entity,
                              @NotBlank String entityId, @NotNull Instant eventTimestamp, @NotEmpty Map<String, Object> values) { }
    public record EventIngestResult(String eventId, boolean duplicate, List<String> materializedFeatures) { }
    public record BatchFeatureRequest(@NotBlank String entity, @NotEmpty List<String> entityIds, List<String> features) { }
    public record QualityReport(String feature, int version, Instant latestEventTimestamp, String status,
                                String detail) { }
    public record ConsistencyRequest(@NotBlank String entity, @NotBlank String entityId, @NotEmpty List<String> features,
                                     @NotNull Instant asOf, Double numericTolerance) { }
    public record ConsistencyFinding(String feature, String status, Object offlineValue, Object onlineValue,
                                     Instant offlineTimestamp, Instant onlineTimestamp, String detail) { }
    public record ConsistencyReport(String entity, String entityId, Instant asOf, List<ConsistencyFinding> findings,
                                    String status) { }
}
