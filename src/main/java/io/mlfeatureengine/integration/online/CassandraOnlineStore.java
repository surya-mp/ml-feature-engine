package io.mlfeatureengine.integration.online;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Cassandra latest-value store. Data is partitioned by entity and keyed by entity id. */
@Component
@ConditionalOnProperty(name = "feature-engine.online-store", havingValue = "cassandra")
public class CassandraOnlineStore implements OnlineStore {
    private final CqlSession session; private final ObjectMapper json; private final String keyspace;
    private final PreparedStatement insertVector, updateVector, readVector, insertFreshness, updateFreshness, readFreshness;
    public CassandraOnlineStore(EngineIntegrationProperties properties, ObjectMapper json) {
        var cfg = properties.getCassandra(); this.json = json; this.keyspace = identifier(cfg.getKeyspace());
        this.session = CqlSession.builder().addContactEndPoint(new DefaultEndPoint(InetSocketAddress.createUnresolved(cfg.getHost(), cfg.getPort())))
                .withLocalDatacenter(cfg.getLocalDatacenter()).build(); createSchema();
        String ttl = cfg.getDefaultTtlSeconds() > 0 ? " USING TTL " + cfg.getDefaultTtlSeconds() : "";
        insertVector = session.prepare("INSERT INTO " + keyspace + ".feature_vectors (entity, entity_id, event_timestamp, values_json, timestamps_json) VALUES (?, ?, ?, ?, ?) IF NOT EXISTS" + ttl);
        updateVector = session.prepare("UPDATE " + keyspace + ".feature_vectors" + ttl + " SET event_timestamp=?, values_json=?, timestamps_json=? WHERE entity=? AND entity_id=? IF values_json=? AND timestamps_json=?");
        readVector = session.prepare("SELECT event_timestamp, values_json, timestamps_json FROM " + keyspace + ".feature_vectors WHERE entity = ? AND entity_id = ?");
        insertFreshness = session.prepare("INSERT INTO " + keyspace + ".feature_freshness (feature_name, event_timestamp) VALUES (?, ?) IF NOT EXISTS");
        updateFreshness = session.prepare("UPDATE " + keyspace + ".feature_freshness SET event_timestamp=? WHERE feature_name=? IF event_timestamp=?");
        readFreshness = session.prepare("SELECT event_timestamp FROM " + keyspace + ".feature_freshness WHERE feature_name = ?");
    }
    private void createSchema() {
        executeSchemaChange("CREATE KEYSPACE IF NOT EXISTS " + keyspace + " WITH replication = {'class':'SimpleStrategy','replication_factor':1}");
        executeSchemaChange("CREATE TABLE IF NOT EXISTS " + keyspace + ".feature_vectors (entity text, entity_id text, event_timestamp timestamp, values_json text, timestamps_json text, PRIMARY KEY (entity, entity_id))");
        executeSchemaChange("CREATE TABLE IF NOT EXISTS " + keyspace + ".feature_freshness (feature_name text PRIMARY KEY, event_timestamp timestamp)");
    }
    private void executeSchemaChange(String cql) {
        session.execute(SimpleStatement.newInstance(cql).setTimeout(java.time.Duration.ofSeconds(60)));
    }
    public void upsert(String entity, String entityId, Map<String, Object> values, Instant eventTimestamp) {
        Instant at = eventTimestamp == null ? Instant.now() : eventTimestamp;
        for (int attempt = 0; attempt < 100; attempt++) {
            Row row = session.execute(readVector.bind(entity, entityId)).one();
            String oldValues = row == null ? null : row.getString("values_json");
            String oldTimestamps = row == null ? null : row.getString("timestamps_json");
            Map<String, Object> merged = new HashMap<>(row == null ? Map.of() : decode(oldValues, new TypeReference<Map<String, Object>>() {}));
            Map<String, Instant> timestamps = new HashMap<>(row == null ? Map.of() : decode(oldTimestamps, new TypeReference<Map<String, Instant>>() {}));
            values.forEach((feature, value) -> {
                Instant previous = timestamps.get(feature);
                if (previous == null || !at.isBefore(previous)) {
                    merged.put(feature, value);
                    timestamps.put(feature, at);
                }
            });
            Instant latest = timestamps.values().stream().max(Instant::compareTo).orElse(at);
            var statement = row == null
                ? insertVector.bind(entity, entityId, latest, encode(merged), encode(timestamps))
                : updateVector.bind(latest, encode(merged), encode(timestamps), entity, entityId, oldValues, oldTimestamps);
            if (session.execute(statement).wasApplied()) {
                values.keySet().forEach(feature -> updateFreshness(feature, at));
                return;
            }
        }
        throw new IllegalStateException("Cassandra feature vector update exceeded retry limit");
    }
    public Optional<FeatureVector> get(String entity, String entityId) {
        Row row = session.execute(readVector.bind(entity, entityId)).one();
        return row == null ? Optional.empty() : Optional.of(new FeatureVector(entity, entityId, row.getInstant("event_timestamp"), decode(row.getString("values_json"), new TypeReference<>() {}), decode(row.getString("timestamps_json"), new TypeReference<>() {})));
    }
    @Override public Map<String, FeatureVector> getBatch(String entity, Collection<String> entityIds) {
        Map<String, CompletableFuture<FeatureVector>> pending = new LinkedHashMap<>();
        for (String entityId : entityIds) pending.put(entityId, session.executeAsync(readVector.bind(entity, entityId)).toCompletableFuture().thenApply(result -> vector(entity, entityId, result.one())));
        Map<String, FeatureVector> values = new LinkedHashMap<>();
        pending.forEach((id, future) -> { FeatureVector value = future.orTimeout(3, TimeUnit.SECONDS).join(); if (value != null) values.put(id, value); });
        return Map.copyOf(values);
    }
    public Optional<Instant> latestFeatureTimestamp(String featureName) {
        Row row = session.execute(readFreshness.bind(featureName)).one();
        return row == null ? Optional.empty() : Optional.ofNullable(row.getInstant("event_timestamp"));
    }
    private void updateFreshness(String feature, Instant at) {
        for (int attempt = 0; attempt < 100; attempt++) {
            Instant existing = latestFeatureTimestamp(feature).orElse(null);
            if (existing != null && !at.isAfter(existing)) return;
            var statement = existing == null ? insertFreshness.bind(feature, at) : updateFreshness.bind(at, feature, existing);
            if (session.execute(statement).wasApplied()) return;
        }
        throw new IllegalStateException("Cassandra freshness update exceeded retry limit");
    }
    private String identifier(String value) { if (!value.matches("[A-Za-z][A-Za-z0-9_]*")) throw new IllegalArgumentException("Invalid Cassandra keyspace"); return value; }
    private FeatureVector vector(String entity, String entityId, Row row) { return row == null ? null : new FeatureVector(entity, entityId, row.getInstant("event_timestamp"), decode(row.getString("values_json"), new TypeReference<>() {}), decode(row.getString("timestamps_json"), new TypeReference<>() {})); }
    private String encode(Object value) { try { return json.writeValueAsString(value); } catch (Exception e) { throw new IllegalStateException("Could not serialize online vector", e); } }
    private <T> T decode(String value, TypeReference<T> type) { try { return json.readValue(value, type); } catch (Exception e) { throw new IllegalStateException("Could not parse online vector", e); } }
    @PreDestroy void close() { session.close(); }
}
