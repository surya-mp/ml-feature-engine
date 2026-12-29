package io.mlfeatureengine.offline;

import io.mlfeatureengine.integration.EngineIntegrationProperties;
import jakarta.annotation.PostConstruct;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTCatalog;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import java.util.HashMap;
import java.util.Map;

@Component
@ConditionalOnProperty(name = "feature-engine.endpoints.iceberg-catalog-url")
public class IcebergCatalogManager {
    private final EngineIntegrationProperties properties; private final IcebergFeatureValueSchema schema; private RESTCatalog catalog;
    public IcebergCatalogManager(EngineIntegrationProperties properties, IcebergFeatureValueSchema schema) { this.properties = properties; this.schema = schema; }
    @PostConstruct public void initialize() {
        catalog = new RESTCatalog();
        Map<String, String> configuration = new HashMap<>();
        configuration.put(CatalogProperties.URI, properties.getEndpoints().getIcebergCatalogUrl());
        configuration.put("warehouse", properties.getIceberg().getWarehouse());
        configuration.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        configuration.put("s3.endpoint", properties.getIceberg().getS3Endpoint());
        configuration.put("s3.path-style-access", "true");
        configuration.put("client.region", properties.getIceberg().getRegion());
        putIfPresent(configuration, "s3.access-key-id", properties.getIceberg().getS3AccessKeyId());
        putIfPresent(configuration, "s3.secret-access-key", properties.getIceberg().getS3SecretAccessKey());
        catalog.initialize("feature-engine", configuration);
        Namespace namespace = Namespace.of(properties.getIceberg().getNamespace());
        if (!catalog.namespaceExists(namespace)) catalog.createNamespace(namespace);
        TableIdentifier table = TableIdentifier.of(namespace, "feature_values");
        if (!catalog.tableExists(table)) catalog.createTable(table, schema.schema(), schema.partitionSpec());
    }
    public RESTCatalog catalog() { return catalog; }
    public String namespace() { return properties.getIceberg().getNamespace(); }
    private void putIfPresent(Map<String, String> values, String key, String value) { if (value != null && !value.isBlank()) values.put(key, value); }
}
