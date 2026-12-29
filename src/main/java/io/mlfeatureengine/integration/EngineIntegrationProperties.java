package io.mlfeatureengine.integration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Connection settings only; inject passwords/tokens through the deployment secret manager. */
@ConfigurationProperties("feature-engine")
public class EngineIntegrationProperties {
    private String registryStore = "in-memory";
    private String onlineStore = "in-memory";
    private String offlineStore = "in-memory";
    private String materializationStore = "in-memory";
    private final Execution execution = new Execution();
    private final Cassandra cassandra = new Cassandra();
    private final Kafka kafka = new Kafka();
    private final Endpoints endpoints = new Endpoints();
    private final Iceberg iceberg = new Iceberg();
    private final Grpc grpc = new Grpc();
    public String getRegistryStore() { return registryStore; } public void setRegistryStore(String v) { registryStore = v; }
    public String getOnlineStore() { return onlineStore; } public void setOnlineStore(String v) { onlineStore = v; }
    public String getOfflineStore() { return offlineStore; } public void setOfflineStore(String v) { offlineStore = v; }
    public String getMaterializationStore() { return materializationStore; } public void setMaterializationStore(String v) { materializationStore = v; }
    public Execution getExecution() { return execution; } public Cassandra getCassandra() { return cassandra; }
    public Kafka getKafka() { return kafka; } public Endpoints getEndpoints() { return endpoints; }
    public Iceberg getIceberg() { return iceberg; }
    public Grpc getGrpc() { return grpc; }
    public static class Grpc {
        private boolean enabled; private int port = 9090;
        public boolean isEnabled() { return enabled; } public void setEnabled(boolean v) { enabled = v; }
        public int getPort() { return port; } public void setPort(int v) { port = v; }
    }
    public static class Iceberg {
        private String warehouse = "s3://warehouse/", s3Endpoint = "http://localhost:4566", namespace = "feature_engine", s3AccessKeyId, s3SecretAccessKey, region = "us-east-1";
        public String getWarehouse() { return warehouse; } public void setWarehouse(String v) { warehouse = v; }
        public String getS3Endpoint() { return s3Endpoint; } public void setS3Endpoint(String v) { s3Endpoint = v; }
        public String getNamespace() { return namespace; } public void setNamespace(String v) { namespace = v; }
        public String getS3AccessKeyId() { return s3AccessKeyId; } public void setS3AccessKeyId(String v) { s3AccessKeyId = v; }
        public String getS3SecretAccessKey() { return s3SecretAccessKey; } public void setS3SecretAccessKey(String v) { s3SecretAccessKey = v; }
        public String getRegion() { return region; } public void setRegion(String v) { region = v; }
    }
    public static class Execution {
        private String adapter = "local", sparkLivyUrl, flinkRestUrl, jobJar, jobClass, flinkJarId;
        private String sourcePath, engineUrl;
        public String getSourcePath() { return sourcePath; } public void setSourcePath(String v) { sourcePath=v; }
        public String getEngineUrl() { return engineUrl; } public void setEngineUrl(String v) { engineUrl=v; }
        public String getAdapter() { return adapter; } public void setAdapter(String v) { adapter = v; }
        public String getSparkLivyUrl() { return sparkLivyUrl; } public void setSparkLivyUrl(String v) { sparkLivyUrl = v; }
        public String getFlinkRestUrl() { return flinkRestUrl; } public void setFlinkRestUrl(String v) { flinkRestUrl = v; }
        public String getJobJar() { return jobJar; } public void setJobJar(String v) { jobJar = v; }
        public String getJobClass() { return jobClass; } public void setJobClass(String v) { jobClass = v; }
        public String getFlinkJarId() { return flinkJarId; } public void setFlinkJarId(String v) { flinkJarId = v; }
    }
    public static class Cassandra {
        private String host = "localhost", localDatacenter = "datacenter1", keyspace = "feature_engine"; private int port = 9042, defaultTtlSeconds = 0;
        public String getHost() { return host; } public void setHost(String v) { host = v; }
        public int getPort() { return port; } public void setPort(int v) { port = v; }
        public String getLocalDatacenter() { return localDatacenter; } public void setLocalDatacenter(String v) { localDatacenter = v; }
        public String getKeyspace() { return keyspace; } public void setKeyspace(String v) { keyspace = v; }
        public int getDefaultTtlSeconds() { return defaultTtlSeconds; } public void setDefaultTtlSeconds(int v) { defaultTtlSeconds = v; }
    }
    public static class Kafka {
        private String bootstrapServers, topic, groupId = "ml-feature-engine";
        public String getBootstrapServers() { return bootstrapServers; } public void setBootstrapServers(String v) { bootstrapServers = v; }
        public String getTopic() { return topic; } public void setTopic(String v) { topic = v; }
        public String getGroupId() { return groupId; } public void setGroupId(String v) { groupId = v; }
    }
    public static class Endpoints {
        private String icebergCatalogUrl, embeddingServiceUrl, modelInferenceUrl;
        public String getIcebergCatalogUrl() { return icebergCatalogUrl; } public void setIcebergCatalogUrl(String v) { icebergCatalogUrl = v; }
        public String getEmbeddingServiceUrl() { return embeddingServiceUrl; } public void setEmbeddingServiceUrl(String v) { embeddingServiceUrl = v; }
        public String getModelInferenceUrl() { return modelInferenceUrl; } public void setModelInferenceUrl(String v) { modelInferenceUrl = v; }
    }
}
