package io.mlfeatureengine.integration.ml;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import java.util.List;
import java.util.Map;

/** Generic embedding-service bridge; the engine stores references/feature values, not vectors' model lifecycle. */
@Component
@ConditionalOnProperty(name = "feature-engine.endpoints.embedding-service-url")
public class EmbeddingServiceAdapter {
    private final RestClient client;
    public EmbeddingServiceAdapter(io.mlfeatureengine.integration.EngineIntegrationProperties properties) { client = RestClient.create(properties.getEndpoints().getEmbeddingServiceUrl()); }
    @SuppressWarnings("unchecked") public List<Double> embed(String input) {
        Map<String, Object> response = client.post().uri("/embeddings").body(Map.of("input", input)).retrieve().body(Map.class);
        Object vector = response.get("embedding"); if (!(vector instanceof List<?> list)) throw new IllegalStateException("Embedding response must contain an embedding array");
        return list.stream().map(v -> ((Number) v).doubleValue()).toList();
    }
}
