package io.mlfeatureengine.offline;

import org.apache.iceberg.Table;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.catalog.TableIdentifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import java.time.ZoneOffset;
import java.util.*;

@Service
@ConditionalOnProperty(name = "feature-engine.offline-store", havingValue = "iceberg")
public class IcebergAppendService {
    private static final String COMMIT_ID_SUMMARY = "feature-engine.commit-id";
    private final IcebergCatalogManager catalog; private final IcebergParquetFeatureWriter writer;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    public IcebergAppendService(IcebergCatalogManager catalog, IcebergParquetFeatureWriter writer, JdbcTemplate jdbc, PlatformTransactionManager transactionManager) {
        this.catalog = catalog; this.writer = writer; this.jdbc = jdbc;
        this.transactions = new TransactionTemplate(transactionManager);
        transactions.executeWithoutResult(status -> {
            jdbc.query("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", rs -> {}, "feature-engine.iceberg.schema");
            jdbc.execute("CREATE TABLE IF NOT EXISTS fe_iceberg_commits (table_name TEXT NOT NULL, commit_id TEXT NOT NULL, PRIMARY KEY(table_name, commit_id))");
        });
    }
    public void append(Collection<FeatureValue> values) {
        if (values.isEmpty()) return;
        String commitId = validateCommit(values);
        transactions.executeWithoutResult(status -> {
            jdbc.query("SELECT pg_advisory_xact_lock_shared(hashtextextended(?, 0))", rs -> {}, lockName());
            jdbc.query("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", rs -> {}, lockName() + "/" + commitId);
            appendLocked(values, commitId);
        });
    }
    private void appendLocked(Collection<FeatureValue> values, String commitId) {
        Integer recorded=jdbc.queryForObject("SELECT COUNT(*) FROM fe_iceberg_commits WHERE table_name=? AND commit_id=?", Integer.class, lockName(), commitId);
        if (recorded != null && recorded > 0) return;
        Table table = table();
        if (alreadyCommitted(table, commitId)) { record(commitId); return; }

        Map<Partition, List<FeatureValue>> partitions = new LinkedHashMap<>();
        for (FeatureValue value : values) partitions.computeIfAbsent(Partition.of(value), unused -> new ArrayList<>()).add(value);
        List<IcebergParquetFeatureWriter.WrittenParquetFile> dataFiles = new ArrayList<>();
        for (List<FeatureValue> partition : partitions.values()) {
            String path = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
            dataFiles.add(writer.write(table, table.io().newOutputFile(path), partition));
        }
        commitWithRetry(dataFiles, commitId);
        record(commitId);
    }
    private void record(String commitId) {
        jdbc.update("INSERT INTO fe_iceberg_commits(table_name, commit_id) VALUES (?, ?) ON CONFLICT DO NOTHING", lockName(),commitId);
        // Do not cache until the PostgreSQL transaction commits.
    }
    String lockName() { return "feature-engine.iceberg." + catalog.namespace() + ".feature_values"; }
    void safelyExpireSnapshots(java.time.Instant cutoff) {
        transactions.executeWithoutResult(status -> {
            jdbc.query("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", rs -> {}, lockName());
            Table current=table();
            for (Snapshot snapshot:current.snapshots()) {
                String id=snapshot.summary().get(COMMIT_ID_SUMMARY);
                if (id != null) record(id);
            }
            current.expireSnapshots().expireOlderThan(cutoff.toEpochMilli()).commit();
        });
    }
    private void commitWithRetry(List<IcebergParquetFeatureWriter.WrittenParquetFile> dataFiles, String commitId) {
        RuntimeException lastFailure = null;
        for (int attempt = 0; attempt < 3; attempt++) {
            try {
                Table current = table();
                if (alreadyCommitted(current, commitId)) return;
                AppendFiles append = current.newAppend().set(COMMIT_ID_SUMMARY, commitId);
                dataFiles.forEach(file -> append.appendFile(file.dataFile()));
                append.commit();
                return;
            } catch (RuntimeException failure) { lastFailure = failure; }
        }
        throw new IllegalStateException("Could not commit Iceberg feature values after retrying commit conflicts", lastFailure);
    }
    private boolean alreadyCommitted(Table table, String commitId) {
        for (Snapshot snapshot : table.snapshots()) if (commitId.equals(snapshot.summary().get(COMMIT_ID_SUMMARY))) return true;
        return false;
    }
    private String validateCommit(Collection<FeatureValue> values) {
        String commitId = values.iterator().next().commitId();
        if (commitId == null || commitId.isBlank() || values.stream().anyMatch(value -> !Objects.equals(commitId, value.commitId()))) throw new IllegalArgumentException("Every Iceberg write batch must have the same non-blank commitId");
        return commitId;
    }
    private String catalogNamespace() { return catalogNamespaceFromProperties(); }
    private String catalogNamespaceFromProperties() { return catalog.namespace(); }
    public Table table() { return catalog.catalog().loadTable(TableIdentifier.of(catalogNamespace(), "feature_values")); }
    private record Partition(String feature, java.time.LocalDate day) { static Partition of(FeatureValue value) { return new Partition(value.feature(), value.eventTimestamp().atZone(ZoneOffset.UTC).toLocalDate()); } }
}
