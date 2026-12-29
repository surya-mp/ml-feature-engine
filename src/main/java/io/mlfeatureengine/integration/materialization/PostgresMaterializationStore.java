package io.mlfeatureengine.integration.materialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.mlfeatureengine.domain.Contracts.*;
import jakarta.annotation.PostConstruct;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import java.util.Optional;
import java.util.List;

/** PostgreSQL persistence for restart-safe materialization jobs and source checkpoints. */
@Component
@ConditionalOnProperty(name = "feature-engine.materialization-store", havingValue = "postgres")
public class PostgresMaterializationStore implements MaterializationStore {
    private final JdbcTemplate jdbc; private final ObjectMapper json;
    public PostgresMaterializationStore(JdbcTemplate jdbc, ObjectMapper json) { this.jdbc = jdbc; this.json = json; }
    @PostConstruct void schema() {
        jdbc.execute("CREATE TABLE IF NOT EXISTS fe_materialization_jobs (id TEXT PRIMARY KEY, document JSONB NOT NULL)");
        jdbc.execute("CREATE TABLE IF NOT EXISTS fe_materialization_checkpoints (job_id TEXT PRIMARY KEY, document JSONB NOT NULL)");
    }
    public MaterializationJob save(MaterializationJob job) { upsert("fe_materialization_jobs", "id", job.id(), job); return job; }
    public Optional<MaterializationJob> findJob(String id) { return find("fe_materialization_jobs", "id", id, MaterializationJob.class); }
    public List<MaterializationJob> findAllJobs() { return jdbc.query("SELECT document::text FROM fe_materialization_jobs", (rs, n) -> read(rs.getString(1), MaterializationJob.class)); }
    public Checkpoint saveCheckpoint(Checkpoint checkpoint) { upsert("fe_materialization_checkpoints", "job_id", checkpoint.jobId(), checkpoint); return checkpoint; }
    public Optional<Checkpoint> findCheckpoint(String id) { return find("fe_materialization_checkpoints", "job_id", id, Checkpoint.class); }
    private void upsert(String table, String key, String id, Object document) { jdbc.update("INSERT INTO " + table + " (" + key + ", document) VALUES (?, CAST(? AS jsonb)) ON CONFLICT (" + key + ") DO UPDATE SET document=EXCLUDED.document", id, write(document)); }
    private <T> Optional<T> find(String table, String key, String id, Class<T> type) { return jdbc.query("SELECT document::text FROM " + table + " WHERE " + key + "=?", (rs, n) -> read(rs.getString(1), type), id).stream().findFirst(); }
    private String write(Object v) { try { return json.writeValueAsString(v); } catch (Exception e) { throw new IllegalStateException("Cannot serialize materialization state", e); } }
    private <T> T read(String v, Class<T> type) { try { return json.readValue(v, type); } catch (Exception e) { throw new IllegalStateException("Cannot parse materialization state", e); } }
}
