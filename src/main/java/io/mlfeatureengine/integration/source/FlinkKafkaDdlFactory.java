package io.mlfeatureengine.integration.source;

import org.springframework.stereotype.Component;

/** Generates Flink SQL Kafka source/DLQ definitions with event-time watermarks. */
@Component
public class FlinkKafkaDdlFactory {
    public String sourceDdl(FlinkKafkaSourceSpec spec, String tableName) {
        long seconds = spec.watermarkDelay() == null ? 30 : spec.watermarkDelay().toSeconds();
        return "CREATE TABLE " + tableName + " (event_id STRING, source STRING, entity STRING, entity_id STRING, event_timestamp TIMESTAMP_LTZ(3), payload MAP<STRING, STRING>, WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '" + seconds + "' SECOND, PRIMARY KEY (event_id) NOT ENFORCED) WITH ('connector'='kafka','topic'='" + spec.topic() + "','properties.bootstrap.servers'='" + spec.bootstrapServers() + "','properties.group.id'='" + spec.groupId() + "','format'='json')";
    }
    public String deadLetterDdl(FlinkKafkaSourceSpec spec, String tableName) {
        return "CREATE TABLE " + tableName + " (event_id STRING, reason STRING, raw_payload STRING, failed_at TIMESTAMP_LTZ(3)) WITH ('connector'='kafka','topic'='" + spec.deadLetterTopic() + "','properties.bootstrap.servers'='" + spec.bootstrapServers() + "','format'='json')";
    }
}
