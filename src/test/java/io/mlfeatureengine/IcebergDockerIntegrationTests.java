package io.mlfeatureengine;

import io.mlfeatureengine.offline.FeatureValue;
import io.mlfeatureengine.offline.IcebergAppendService;
import io.mlfeatureengine.offline.OfflineStore;
import io.mlfeatureengine.offline.IcebergCatalogManager;
import io.mlfeatureengine.offline.IcebergParquetFeatureWriter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Opt-in Docker contract test. Start compose.integration.yaml, then run:
 * mvn test -Diceberg.integration=true -Dtest=IcebergDockerIntegrationTests
 */
@SpringBootTest(properties = {
        "feature-engine.offline-store=iceberg",
        "feature-engine.endpoints.iceberg-catalog-url=http://localhost:8181",
        "feature-engine.iceberg.warehouse=s3://warehouse/",
        "feature-engine.iceberg.s3-endpoint=http://localhost:4566",
        "feature-engine.iceberg.s3-access-key-id=test",
        "feature-engine.iceberg.s3-secret-access-key=test",
        "feature-engine.iceberg.region=us-east-1",
        "spring.datasource.url=jdbc:postgresql://localhost:5432/feature_engine",
        "spring.datasource.username=feature_engine",
        "spring.datasource.password=feature_engine_local_only"})
@EnabledIfSystemProperty(named = "iceberg.integration", matches = "true")
class IcebergDockerIntegrationTests {
    @Autowired OfflineStore offline;
    @Autowired IcebergAppendService appends;
    @Autowired IcebergCatalogManager catalog;
    @Autowired IcebergParquetFeatureWriter writer;
    @Autowired JdbcTemplate jdbc;
    @Autowired PlatformTransactionManager transactions;

    @Test void concurrentEngineInstancesCommitOnlyOnce() throws Exception {
        String id = "concurrent-" + java.util.UUID.randomUUID();
        FeatureValue row = value(id, Instant.parse("2026-01-01T10:00:00Z"), 12.0, id);
        var other = new IcebergAppendService(catalog, writer, jdbc, transactions);
        var start = new java.util.concurrent.CountDownLatch(1);
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var one = pool.submit(() -> { start.await(); appends.append(List.of(row)); return null; });
            var two = pool.submit(() -> { start.await(); other.append(List.of(row)); return null; });
            start.countDown();
            one.get(); two.get();
        } finally { pool.shutdownNow(); }
        assertThat(offline.history("customer", id, "customer_30d_spend", Instant.EPOCH, Instant.parse("2026-01-03T00:00:00Z"))).hasSize(1);
    }

    @Test void writesParquetCreatesSnapshotReadsAsOfAndDeduplicatesCommit() {
        String commit = "iceberg-it-" + System.nanoTime();
        String entityId = "c-" + System.nanoTime();
        FeatureValue initial = value(entityId, Instant.parse("2026-01-01T10:00:00Z"), 10.5, commit);
        FeatureValue updated = value(entityId, Instant.parse("2026-01-02T10:00:00Z"), 25.0, commit);

        offline.write(List.of(initial, updated));
        Long snapshotAfterFirstWrite = appends.table().currentSnapshot().snapshotId();

        assertThat(offline.history("customer", entityId, "customer_30d_spend", Instant.EPOCH, Instant.parse("2026-01-03T00:00:00Z")))
                .extracting(FeatureValue::value).containsExactly(10.5, 25.0);
        assertThat(offline.asOf("customer", entityId, List.of("customer_30d_spend"), Instant.parse("2026-01-01T12:00:00Z"))
                .get("customer_30d_spend").value()).isEqualTo(10.5);

        offline.write(List.of(initial, updated));
        assertThat(appends.table().currentSnapshot().snapshotId()).isEqualTo(snapshotAfterFirstWrite);
    }

    private FeatureValue value(String entityId, Instant timestamp, double amount, String commit) {
        return new FeatureValue("customer_30d_spend", 1, "customer", entityId, timestamp, amount, commit, Instant.now());
    }
}
