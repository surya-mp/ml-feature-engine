package io.mlfeatureengine.integration.registry;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.mlfeatureengine.domain.Contracts.EntityDefinition;
import io.mlfeatureengine.domain.Contracts.LabelDefinition;
import io.mlfeatureengine.domain.FeatureDefinition;
import jakarta.annotation.PostConstruct;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import java.util.List;
import java.util.Optional;

/** PostgreSQL-backed registry. Definitions are stored as immutable JSONB versions. */
@Component
@ConditionalOnProperty(name = "feature-engine.registry-store", havingValue = "postgres")
public class PostgresRegistryStore implements RegistryStore {
    private final JdbcTemplate jdbc; private final ObjectMapper json;
    public PostgresRegistryStore(JdbcTemplate jdbc, ObjectMapper json) { this.jdbc = jdbc; this.json = json; }
    @PostConstruct void createSchema() {
        jdbc.execute("CREATE TABLE IF NOT EXISTS fe_entities (name TEXT PRIMARY KEY, document JSONB NOT NULL)");
        jdbc.execute("CREATE TABLE IF NOT EXISTS fe_labels (name TEXT PRIMARY KEY, document JSONB NOT NULL)");
        jdbc.execute("CREATE TABLE IF NOT EXISTS fe_feature_versions (name TEXT NOT NULL, version INTEGER NOT NULL, document JSONB NOT NULL, PRIMARY KEY (name, version))");
    }
    @Transactional public FeatureDefinition saveFeature(FeatureDefinition definition) {
        Integer current = jdbc.queryForObject("SELECT COALESCE(MAX(version), 0) FROM fe_feature_versions WHERE name = ?", Integer.class, definition.name());
        FeatureDefinition saved = definition.versioned(current + 1);
        jdbc.update("INSERT INTO fe_feature_versions (name, version, document) VALUES (?, ?, CAST(? AS jsonb))", saved.name(), saved.version(), encode(saved));
        return saved;
    }
    public Optional<FeatureDefinition> latestFeature(String name) {
        return jdbc.query("SELECT document::text FROM fe_feature_versions WHERE name = ? ORDER BY version DESC LIMIT 1", (rs, row) -> decode(rs.getString(1), FeatureDefinition.class), name).stream().findFirst();
    }
    public List<FeatureDefinition> latestFeatures() {
        return jdbc.query("SELECT DISTINCT ON (name) document::text FROM fe_feature_versions ORDER BY name, version DESC", (rs, row) -> decode(rs.getString(1), FeatureDefinition.class));
    }
    public EntityDefinition saveEntity(EntityDefinition entity) { upsert("fe_entities", entity.name(), entity); return entity; }
    public Optional<EntityDefinition> entity(String name) { return find("fe_entities", name, EntityDefinition.class); }
    public LabelDefinition saveLabel(LabelDefinition label) { upsert("fe_labels", label.name(), label); return label; }
    public Optional<LabelDefinition> label(String name) { return find("fe_labels", name, LabelDefinition.class); }
    private void upsert(String table, String name, Object value) { jdbc.update("INSERT INTO " + table + " (name, document) VALUES (?, CAST(? AS jsonb)) ON CONFLICT (name) DO UPDATE SET document = EXCLUDED.document", name, encode(value)); }
    private <T> Optional<T> find(String table, String name, Class<T> type) { return jdbc.query("SELECT document::text FROM " + table + " WHERE name = ?", (rs, row) -> decode(rs.getString(1), type), name).stream().findFirst(); }
    private String encode(Object value) { try { return json.writeValueAsString(value); } catch (JsonProcessingException e) { throw new IllegalStateException("Could not serialize registry document", e); } }
    private <T> T decode(String value, Class<T> type) { try { return json.readValue(value, type); } catch (JsonProcessingException e) { throw new IllegalStateException("Could not parse registry document", e); } }
}
