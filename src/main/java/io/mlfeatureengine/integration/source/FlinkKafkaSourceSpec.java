package io.mlfeatureengine.integration.source;

import java.time.Duration;

/** Versioned Kafka event contract used to generate Flink source and DLQ tables. */
public record FlinkKafkaSourceSpec(String bootstrapServers, String topic, String groupId, String deadLetterTopic,
                                   Duration watermarkDelay) { }
