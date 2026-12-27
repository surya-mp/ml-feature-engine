package io.mlfeatureengine.integration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Connection settings only; inject passwords/tokens through the deployment secret manager. */
@ConfigurationProperties("feature-engine")
public class EngineIntegrationProperties {
    private String registryStore = "in-memory";
    private String onlineStore = "in-memory";
    private String materializationStore = "in-memory";
    private final Execution execution = new Execution();
    private final Cassandra cassandra = new Cassandra();
    private final Kafka kafka = new Kafka();
    private final Endpoints endpoints = new Endpoints();
    public String getRegistryStore() { return registryStore; } public void setRegistryStore(String v) { registryStore = v; }
    public String getOnlineStore() { return onlineStore; } public void setOnlineStore(String v) { onlineStore = v; }
    public String getMaterializationStore() { return materializationStore; } public void setMaterializationStore(String v) { materializationStore = v; }
    public Execution getExecution() { return execution; } public Cassandra getCassandra() { return cassandra; }
    public Kafka getKafka() { return kafka; } public Endpoints getEndpoints() { return endpoints; }
    public static class Execution {
        private String adapter = "local", sparkLivyUrl, flinkRestUrl, jobJar, jobClass, flinkJarId;
        public String getAdapter() { return adapter; } public void setAdapter(String v) { adapter = v; }
        public String getSparkLivyUrl() { return sparkLivyUrl; } public void setSparkLivyUrl(String v) { sparkLivyUrl = v; }
        public String getFlinkRestUrl() { return flinkRestUrl; } public void setFlinkRestUrl(String v) { flinkRestUrl = v; }
        public String getJobJar() { return jobJar; } public void setJobJar(String v) { jobJar = v; }
        public String getJobClass() { return jobClass; } public void setJobClass(String v) { jobClass = v; }
        public String getFlinkJarId() { return flinkJarId; } public void setFlinkJarId(String v) { flinkJarId = v; }
    }
    public static class Cassandra {
        private String host = "localhost", localDatacenter = "datacenter1", keyspace = "feature_engine"; private int port = 9042;
        public String getHost() { return host; } public void setHost(String v) { host = v; }
        public int getPort() { return port; } public void setPort(int v) { port = v; }
        public String getLocalDatacenter() { return localDatacenter; } public void setLocalDatacenter(String v) { localDatacenter = v; }
        public String getKeyspace() { return keyspace; } public void setKeyspace(String v) { keyspace = v; }
    }
    public static class Kafka {
        private String bootstrapServers;
        public String getBootstrapServers() { return bootstrapServers; } public void setBootstrapServers(String v) { bootstrapServers = v; }
    }
    public static class Endpoints {
        private String icebergCatalogUrl, embeddingServiceUrl, modelInferenceUrl;
        public String getIcebergCatalogUrl() { return icebergCatalogUrl; } public void setIcebergCatalogUrl(String v) { icebergCatalogUrl = v; }
        public String getEmbeddingServiceUrl() { return embeddingServiceUrl; } public void setEmbeddingServiceUrl(String v) { embeddingServiceUrl = v; }
        public String getModelInferenceUrl() { return modelInferenceUrl; } public void setModelInferenceUrl(String v) { modelInferenceUrl = v; }
    }
}
