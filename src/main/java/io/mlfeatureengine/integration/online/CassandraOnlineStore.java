package io.mlfeatureengine.integration.online;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.internal.core.metadata.DefaultEndPoint;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.mlfeatureengine.adapter.OnlineStore;
import io.mlfeatureengine.domain.Contracts.FeatureVector;
import io.mlfeatureengine.integration.EngineIntegrationProperties;
import jakarta.annotation.PreDestroy;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.*;

/** Cassandra latest-value store. Data is partitioned by entity and keyed by entity id. */
@Component
@ConditionalOnProperty(name = "feature-engine.online-store", havingValue = "cassandra")
public class CassandraOnlineStore implements OnlineStore {
    private final CqlSession session; private final ObjectMapper json; private final String keyspace;
    public CassandraOnlineStore(EngineIntegrationProperties properties, ObjectMapper json) {
        var cfg = properties.getCassandra(); this.json = json; this.keyspace = identifier(cfg.getKeyspace());
        this.session = CqlSession.builder().addContactEndPoint(new DefaultEndPoint(InetSocketAddress.createUnresolved(cfg.getHost(), cfg.getPort())))
                .withLocalDatacenter(cfg.getLocalDatacenter()).build(); createSchema();
    }
    private void createSchema() {
        session.execute("CREATE KEYSPACE IF NOT EXISTS " + keyspace + " WITH replication = {'class':'SimpleStrategy','replication_factor':1}");
        session.execute("CREATE TABLE IF NOT EXISTS " + keyspace + ".feature_vectors (entity text, entity_id text, event_timestamp timestamp, values_json text, timestamps_json text, PRIMARY KEY (entity, entity_id))");
        session.execute("CREATE TABLE IF NOT EXISTS " + keyspace + ".feature_freshness (feature_name text PRIMARY KEY, event_timestamp timestamp)");
    }
    public void upsert(String entity, String entityId, Map<String, Object> values, Instant eventTimestamp) {
        Instant at = eventTimestamp == null ? Instant.now() : eventTimestamp;
        FeatureVector previous = get(entity, entityId).orElse(null);
        Map<String, Object> merged = new HashMap<>(previous == null ? Map.of() : previous.values()); merged.putAll(values);
        Map<String, Instant> timestamps = new HashMap<>(previous == null ? Map.of() : previous.featureTimestamps()); values.keySet().forEach(k -> timestamps.put(k, at));
        session.execute("INSERT INTO " + keyspace + ".feature_vectors (entity, entity_id, event_timestamp, values_json, timestamps_json) VALUES ('"
                + quoted(entity) + "', '" + quoted(entityId) + "', '" + at + "', '" + quoted(encode(merged)) + "', '" + quoted(encode(timestamps)) + "')");
        values.keySet().forEach(feature -> updateFreshness(feature, at));
    }
    public Optional<FeatureVector> get(String entity, String entityId) {
        Row row = session.execute("SELECT event_timestamp, values_json, timestamps_json FROM " + keyspace + ".feature_vectors WHERE entity = '" + quoted(entity) + "' AND entity_id = '" + quoted(entityId) + "'").one();
        return row == null ? Optional.empty() : Optional.of(new FeatureVector(entity, entityId, row.getInstant("event_timestamp"), decode(row.getString("values_json"), new TypeReference<>() {}), decode(row.getString("timestamps_json"), new TypeReference<>() {})));
    }
    public Optional<Instant> latestFeatureTimestamp(String featureName) {
        Row row = session.execute("SELECT event_timestamp FROM " + keyspace + ".feature_freshness WHERE feature_name = '" + quoted(featureName) + "'").one();
        return row == null ? Optional.empty() : Optional.ofNullable(row.getInstant("event_timestamp"));
    }
    private void updateFreshness(String feature, Instant at) {
        Instant existing = latestFeatureTimestamp(feature).orElse(null); if (existing == null || at.isAfter(existing))
            session.execute("INSERT INTO " + keyspace + ".feature_freshness (feature_name, event_timestamp) VALUES ('" + quoted(feature) + "', '" + at + "')");
    }
    private String identifier(String value) { if (!value.matches("[A-Za-z][A-Za-z0-9_]*")) throw new IllegalArgumentException("Invalid Cassandra keyspace"); return value; }
    private String quoted(String value) { return value.replace("'", "''"); }
    private String encode(Object value) { try { return json.writeValueAsString(value); } catch (Exception e) { throw new IllegalStateException("Could not serialize online vector", e); } }
    private <T> T decode(String value, TypeReference<T> type) { try { return json.readValue(value, type); } catch (Exception e) { throw new IllegalStateException("Could not parse online vector", e); } }
    @PreDestroy void close() { session.close(); }
}
