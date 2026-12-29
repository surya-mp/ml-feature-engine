package io.mlfeatureengine.offline;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.springframework.stereotype.Component;

/** Canonical Iceberg table layout for immutable, versioned feature events. */
@Component
public class IcebergFeatureValueSchema {
    public Schema schema() { return new Schema(
            Types.NestedField.required(1, "feature_name", Types.StringType.get()),
            Types.NestedField.required(2, "feature_version", Types.IntegerType.get()),
            Types.NestedField.required(3, "entity", Types.StringType.get()),
            Types.NestedField.required(4, "entity_id", Types.StringType.get()),
            Types.NestedField.required(5, "event_timestamp", Types.TimestampType.withZone()),
            Types.NestedField.optional(6, "value_json", Types.StringType.get()),
            Types.NestedField.required(7, "commit_id", Types.StringType.get()),
            Types.NestedField.required(8, "ingested_at", Types.TimestampType.withZone())); }
    public PartitionSpec partitionSpec() { Schema schema = schema(); return PartitionSpec.builderFor(schema).identity("feature_name").day("event_timestamp").build(); }
}
