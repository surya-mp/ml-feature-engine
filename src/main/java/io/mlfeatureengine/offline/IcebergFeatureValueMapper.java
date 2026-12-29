package io.mlfeatureengine.offline;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.data.GenericRecord;
import org.springframework.stereotype.Component;

/** Converts engine feature events into the canonical Iceberg row representation. */
@Component
public class IcebergFeatureValueMapper {
    private final IcebergFeatureValueSchema schema; private final ObjectMapper json;
    public IcebergFeatureValueMapper(IcebergFeatureValueSchema schema, ObjectMapper json) { this.schema = schema; this.json = json; }
    public GenericRecord map(FeatureValue value) {
        GenericRecord row = GenericRecord.create(schema.schema());
        row.setField("feature_name", value.feature()); row.setField("feature_version", value.featureVersion());
        row.setField("entity", value.entity()); row.setField("entity_id", value.entityId());
        row.setField("event_timestamp", value.eventTimestamp().atOffset(java.time.ZoneOffset.UTC)); row.setField("value_json", serialize(value.value()));
        row.setField("commit_id", value.commitId()); row.setField("ingested_at", value.ingestedAt().atOffset(java.time.ZoneOffset.UTC)); return row;
    }
    private String serialize(Object value) { try { return json.writeValueAsString(value); } catch (Exception e) { throw new IllegalArgumentException("Feature value is not JSON serializable", e); } }
}
