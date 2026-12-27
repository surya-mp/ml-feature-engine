package io.mlfeatureengine.consistency;

import io.mlfeatureengine.adapter.OnlineStore;
import io.mlfeatureengine.domain.Contracts;
import io.mlfeatureengine.offline.OfflineStore;
import org.springframework.stereotype.Service;
import java.time.Duration;
import java.util.*;

/** Compares an online vector with event-time-correct offline values to expose training/serving skew. */
@Service
public class ConsistencyService {
    private final OnlineStore online; private final OfflineStore offline;
    public ConsistencyService(OnlineStore online, OfflineStore offline) { this.online = online; this.offline = offline; }
    public Contracts.ConsistencyReport compare(Contracts.ConsistencyRequest request) {
        var served = online.get(request.entity(), request.entityId()).orElseThrow(() -> new NoSuchElementException("No online vector for entity " + request.entityId()));
        var historical = offline.asOf(request.entity(), request.entityId(), request.features(), request.asOf());
        List<Contracts.ConsistencyFinding> findings = new ArrayList<>();
        for (String feature : request.features()) {
            var offlineValue = historical.get(feature); Object onlineValue = served.values().get(feature);
            String status; String detail;
            if (offlineValue == null) { status = "MISSING_OFFLINE"; detail = "No historical value at requested timestamp"; }
            else if (!served.values().containsKey(feature)) { status = "MISSING_ONLINE"; detail = "No served value"; }
            else if (!equivalent(offlineValue.value(), onlineValue, request.numericTolerance())) { status = "VALUE_MISMATCH"; detail = "Offline and online values differ"; }
            else if (!Objects.equals(offlineValue.eventTimestamp(), served.featureTimestamps().get(feature))) { status = "TIMESTAMP_MISMATCH"; detail = "Values match but event timestamps differ"; }
            else { status = "CONSISTENT"; detail = "Value and event timestamp match"; }
            findings.add(new Contracts.ConsistencyFinding(feature, status, offlineValue == null ? null : offlineValue.value(), onlineValue, offlineValue == null ? null : offlineValue.eventTimestamp(), served.featureTimestamps().get(feature), detail));
        }
        long discrepancies = findings.stream().filter(f -> !f.status().equals("CONSISTENT")).count();
        return new Contracts.ConsistencyReport(request.entity(), request.entityId(), request.asOf(), List.copyOf(findings), discrepancies == 0 ? "CONSISTENT" : "INCONSISTENT");
    }
    private boolean equivalent(Object left, Object right, Double tolerance) {
        if (left instanceof Number a && right instanceof Number b) return Math.abs(a.doubleValue() - b.doubleValue()) <= (tolerance == null ? 0d : tolerance);
        return Objects.equals(left, right);
    }
}
