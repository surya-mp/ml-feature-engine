package io.mlfeatureengine.api;

import io.mlfeatureengine.adapter.OnlineStore;
import io.mlfeatureengine.domain.Contracts.JobStatus;
import io.mlfeatureengine.offline.FeatureValue;
import io.mlfeatureengine.offline.OfflineStore;
import io.mlfeatureengine.service.*;
import org.springframework.web.bind.annotation.*;
import java.time.Instant;
import java.util.*;

@RestController
@RequestMapping("/v1/materializations/{id}")
public class RuntimeResultsController {
    private final MaterializationManager jobs;
    private final FeatureRegistry registry;
    private final OnlineStore online;
    private final OfflineStore offline;
    public RuntimeResultsController(MaterializationManager jobs, FeatureRegistry registry, OnlineStore online, OfflineStore offline) {
        this.jobs = jobs; this.registry = registry; this.online = online; this.offline = offline;
    }
    public record Result(String feature, int version, String entityId, Instant eventTimestamp, Object value) {}
    @PostMapping("/results")
    public void store(@PathVariable String id, @RequestBody Result row) {
        var job = jobs.get(id);
        if (job.status() != JobStatus.SUBMITTED || !job.features().contains(row.feature()))
            throw new IllegalArgumentException("Feature does not belong to an active materialization");
        var definition = registry.get(row.feature());
        if (definition.version() != row.version() || row.eventTimestamp().isBefore(job.start()) || !row.eventTimestamp().isBefore(job.end()))
            throw new IllegalArgumentException("Feature version or timestamp outside the job contract");
        String commit = String.join("/", id, row.feature(), row.entityId(), row.eventTimestamp().toString());
        offline.write(List.of(new FeatureValue(row.feature(), row.version(), definition.entity(), row.entityId(),
            row.eventTimestamp(), row.value(), commit, Instant.now())));
        if (!job.backfill() && row.value() != null) {
            Instant latest = online.get(definition.entity(),row.entityId()).map(v -> v.featureTimestamps().get(row.feature())).orElse(Instant.MIN);
            if (!row.eventTimestamp().isBefore(latest)) online.upsert(definition.entity(),row.entityId(),Map.of(row.feature(),row.value()),row.eventTimestamp());
        }
    }
    @PostMapping("/complete")
    public void complete(@PathVariable String id) { jobs.transition(id,JobStatus.SUCCEEDED); }
}
