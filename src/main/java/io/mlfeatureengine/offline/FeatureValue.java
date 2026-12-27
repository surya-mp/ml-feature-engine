package io.mlfeatureengine.offline;

import java.time.Instant;

/** Versioned event-time value; commitId makes materialization writes safely repeatable. */
public record FeatureValue(String feature, int featureVersion, String entity, String entityId, Instant eventTimestamp,
                           Object value, String commitId, Instant ingestedAt) { }
