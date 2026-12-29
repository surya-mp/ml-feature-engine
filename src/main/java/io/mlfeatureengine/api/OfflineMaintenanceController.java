package io.mlfeatureengine.api;

import io.mlfeatureengine.offline.IcebergMaintenanceService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.web.bind.annotation.*;
import java.time.Instant;

/** Operator endpoint, enabled only when the real Iceberg offline store is selected. */
@RestController
@RequestMapping("/v1/offline/maintenance")
@ConditionalOnBean(IcebergMaintenanceService.class)
public class OfflineMaintenanceController {
    private final IcebergMaintenanceService maintenance;
    public OfflineMaintenanceController(IcebergMaintenanceService maintenance) { this.maintenance = maintenance; }
    @PostMapping public IcebergMaintenanceService.MaintenanceResult maintain(@RequestBody MaintenanceRequest request) {
        return maintenance.maintain(request.expireSnapshotsBefore(), request.compactMetadata());
    }
    public record MaintenanceRequest(Instant expireSnapshotsBefore, boolean compactMetadata) { }
}
