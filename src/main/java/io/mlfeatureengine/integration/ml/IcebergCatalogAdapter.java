package io.mlfeatureengine.integration.ml;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import java.util.Map;

/** Connectivity boundary for an Iceberg REST catalog; Spark/Flink jobs own table writes. */
@Component
@ConditionalOnProperty(name = "feature-engine.endpoints.iceberg-catalog-url")
public class IcebergCatalogAdapter {
    private final RestClient client;
    public IcebergCatalogAdapter(io.mlfeatureengine.integration.EngineIntegrationProperties properties) { client = RestClient.create(properties.getEndpoints().getIcebergCatalogUrl()); }
    @SuppressWarnings("unchecked") public Map<String, Object> config() { return client.get().uri("/v1/config").retrieve().body(Map.class); }
}
