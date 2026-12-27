package io.mlfeatureengine.integration.ml;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import java.util.Map;

/** Optional inference bridge; training and inference runtimes remain outside this engine. */
@Component
@ConditionalOnProperty(name = "feature-engine.endpoints.model-inference-url")
public class ModelInferenceAdapter {
    private final RestClient client;
    public ModelInferenceAdapter(io.mlfeatureengine.integration.EngineIntegrationProperties properties) { client = RestClient.create(properties.getEndpoints().getModelInferenceUrl()); }
    @SuppressWarnings("unchecked") public Map<String, Object> predict(Map<String, Object> featureVector) {
        return client.post().uri("/infer").body(Map.of("features", featureVector)).retrieve().body(Map.class);
    }
}
