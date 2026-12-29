package io.mlfeatureengine.offline;

import org.apache.iceberg.Table;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import java.time.Instant;

/**
 * Safe table maintenance operations for the engine-owned Iceberg table. Snapshot expiry is
 * transactional; manifest rewriting compacts metadata without rewriting user data files.
 * Data-file rewrite policies deliberately remain an operator choice because they affect cost.
 */
@Service
@ConditionalOnProperty(name = "feature-engine.offline-store", havingValue = "iceberg")
public class IcebergMaintenanceService {
    private final IcebergAppendService append;
    public IcebergMaintenanceService(IcebergAppendService append) { this.append = append; }

    public MaintenanceResult maintain(Instant expireSnapshotsBefore, boolean compactMetadata) {
        Table table = append.table();
        int snapshotsBefore = snapshotCount(table);
        if (expireSnapshotsBefore != null) { append.safelyExpireSnapshots(expireSnapshotsBefore); table.refresh(); }
        if (compactMetadata) table.rewriteManifests().commit();
        table.refresh();
        return new MaintenanceResult(snapshotsBefore, snapshotCount(table), expireSnapshotsBefore, compactMetadata);
    }

    private int snapshotCount(Table table) { int count = 0; for (var ignored : table.snapshots()) count++; return count; }
    public record MaintenanceResult(int snapshotsBefore, int snapshotsAfter, Instant expiredBefore, boolean metadataCompacted) { }
}
