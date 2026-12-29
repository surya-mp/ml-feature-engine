package io.mlfeatureengine.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.time.Instant;

/** Kafka SourceEvent JSON ingestion with schema checks, watermarks, keyed dedupe, a DLQ and checkpoint reporting. */
public final class FeatureStreamJob {
  private static final ObjectMapper JSON = new ObjectMapper();
  static final OutputTag<String> DEAD_LETTER = new OutputTag<>("feature-events-dlq") {};

  public static void main(String[] args) throws Exception {
    String brokers = required("KAFKA_BOOTSTRAP_SERVERS"), topic = required("KAFKA_TOPIC"), engine = required("FEATURE_ENGINE_URL");
    String jobId = args.length > 0 ? args[0] : System.getenv("MATERIALIZATION_JOB_ID");
    long lateness = Long.parseLong(System.getenv().getOrDefault("FLINK_MAX_OUT_OF_ORDERNESS_SECONDS", "30"));
    long retention = Long.parseLong(System.getenv().getOrDefault("FLINK_DEDUPLICATION_RETENTION_SECONDS", "86400"));
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.enableCheckpointing(Long.parseLong(System.getenv().getOrDefault("FLINK_CHECKPOINT_INTERVAL_MS", "30000")), CheckpointingMode.EXACTLY_ONCE);
    String checkpointDir = System.getenv("FLINK_CHECKPOINT_DIR");
    if (checkpointDir != null && !checkpointDir.isBlank()) env.getCheckpointConfig().setCheckpointStorage(new Path(checkpointDir));
    var source = KafkaSource.<org.apache.flink.api.java.tuple.Tuple4<String,Integer,Long,String>>builder().setBootstrapServers(brokers).setTopics(topic)
        .setGroupId(System.getenv().getOrDefault("FLINK_GROUP_ID", "ml-feature-engine"))
        .setStartingOffsets(OffsetsInitializer.earliest()).setDeserializer(new SourceProgress.Decode()).build();
    var watermarks = WatermarkStrategy.<org.apache.flink.api.java.tuple.Tuple4<String,Integer,Long,String>>forBoundedOutOfOrderness(Duration.ofSeconds(lateness))
        .withTimestampAssigner((value, previous) -> {
          try { return Instant.parse(JSON.readTree(value.f3).get("eventTimestamp").asText()).toEpochMilli(); }
          catch (Exception invalid) { return Long.MIN_VALUE; }
        });
    var raw = env.fromSource(source, watermarks, "kafka-source")
        .transform("checkpoint-progress", Types.STRING, new SourceProgress(engine,jobId)).setParallelism(1);
    var parsed = raw.process(new Validator());
    var keyed = parsed.keyBy(new EventKeySelector());
    SingleOutputStreamOperator<String> accepted;
    if (jobId != null && !jobId.isBlank()) {
      var http = HttpClient.newHttpClient();
      var jobUrl = engine + "/v1/materializations/" + jobId;
      var job = JSON.readTree(fetch(http,HttpRequest.newBuilder(URI.create(jobUrl)).GET().build()));
      String plan = fetch(http,HttpRequest.newBuilder(URI.create(engine+"/v1/plans/logical")).header("Content-Type","application/json")
          .POST(HttpRequest.BodyPublishers.ofString(job.get("features").toString())).build());
      accepted = keyed.process(new NativeFeatures(jobUrl+"/results",plan,Instant.parse(job.get("start").asText()),Instant.parse(job.get("end").asText()))).name("native-feature-aggregates");
    } else {
      accepted = keyed.process(new DedupeAndForward(engine,retention)).name("unbound-source-forwarder");
    }
    DataStream<String> dlq = parsed.getSideOutput(DEAD_LETTER).union(accepted.getSideOutput(DEAD_LETTER));
    String dlqTopic = System.getenv("KAFKA_DLQ_TOPIC");
    if (dlqTopic != null && !dlqTopic.isBlank()) dlq.sinkTo(KafkaSink.<String>builder().setBootstrapServers(brokers)
        .setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic(dlqTopic).setValueSerializationSchema(new SimpleStringSchema()).build()).build()).name("feature-event-dlq");
    else dlq.printToErr("feature-event-dlq");
    env.execute("ml-feature-engine-streaming-materialization");
  }

  static String fetch(HttpClient client,HttpRequest request) throws Exception {
    var response=client.send(request,HttpResponse.BodyHandlers.ofString());
    if (response.statusCode()/100!=2) throw new IllegalStateException("Plan lookup failed: "+response.statusCode());
    return response.body();
  }

  static final class Validator extends ProcessFunction<String, EventEnvelope> {
    @Override public void processElement(String raw, Context ctx, Collector<EventEnvelope> out) {
      EventEnvelope event;
      try {
        JsonNode node = JSON.readTree(raw);
        String id = text(node, "eventId", "event_id"), entity = text(node, "entity"), entityId = text(node, "entityId", "entity_id"), timestamp = text(node, "eventTimestamp", "event_timestamp");
        if (id == null || entity == null || entityId == null || timestamp == null || node.path("values").isMissingNode()) throw new IllegalArgumentException("eventId, entity, entityId, eventTimestamp and values are required");
        if (!node.path("source").isTextual() || !node.path("values").isObject()) throw new IllegalArgumentException("Invalid SourceEvent");
        event = new EventEnvelope(raw, id, entityId, Instant.parse(timestamp).toEpochMilli());
      } catch (Exception error) { ctx.output(DEAD_LETTER, reason("invalid_event", raw)); return; }
      out.collect(event);
    }
    private static String text(JsonNode node, String... keys) { for (String key : keys) if (node.hasNonNull(key)) return node.get(key).asText(); return null; }
  }

  static final class DedupeAndForward extends KeyedProcessFunction<String, EventEnvelope, String> {
    private final String engine; private final long retentionMillis;
    private transient MapState<String, Long> seen; private transient HttpClient client;
    DedupeAndForward(String engine, long retentionSeconds) { this.engine = engine; this.retentionMillis = retentionSeconds * 1_000L; }
    @Override public void open(org.apache.flink.configuration.Configuration ignored) {
      seen = getRuntimeContext().getMapState(new MapStateDescriptor<>("event-id-deduplication", Types.STRING, Types.LONG));
      client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }
    @Override public void processElement(EventEnvelope event, Context ctx, Collector<String> out) throws Exception {
      if (ctx.timerService().currentWatermark() != Long.MIN_VALUE && event.eventTimeMillis() < ctx.timerService().currentWatermark()) { ctx.output(DEAD_LETTER, reason("late_event", event.raw())); return; }
      if (seen.get(event.eventId()) != null) { ctx.output(DEAD_LETTER, reason("duplicate_event", event.raw())); return; }
      seen.put(event.eventId(), event.eventTimeMillis());
      for (var entry : seen.entries()) if (entry.getValue() + retentionMillis < event.eventTimeMillis()) seen.remove(entry.getKey());
      HttpResponse<Void> response = client.send(HttpRequest.newBuilder(URI.create(engine + "/v1/events")).header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(event.raw())).build(), HttpResponse.BodyHandlers.discarding());
      if (response.statusCode() < 200 || response.statusCode() >= 300) { seen.remove(event.eventId()); ctx.output(DEAD_LETTER, reason("engine_rejected_" + response.statusCode(), event.raw())); return; }
      out.collect(event.raw());
    }
  }
  /** Public fields and a no-arg constructor allow Flink's POJO network serializer. */
  public static class EventEnvelope {
    public String raw, eventId, entityId;
    public long eventTimeMillis;
    public EventEnvelope() { }
    EventEnvelope(String raw, String eventId, String entityId, long eventTimeMillis) {
      this.raw=raw; this.eventId=eventId; this.entityId=entityId; this.eventTimeMillis=eventTimeMillis;
    }
    String raw() { return raw; }
    String eventId() { return eventId; }
    String entityId() { return entityId; }
    long eventTimeMillis() { return eventTimeMillis; }
  }
  static final class EventKeySelector implements KeySelector<EventEnvelope, String> { @Override public String getKey(EventEnvelope event) { return event.entityId(); } }
  static String reason(String reason, String raw) { return "{\"reason\":\"" + reason + "\",\"payload\":" + quote(raw) + "}"; }
  private static String quote(String raw) { try { return JSON.writeValueAsString(raw); } catch (Exception ignored) { return "\"unserializable\""; } }
  private static String escape(String value) { return value.replace("\\", "\\\\").replace("\"", "\\\""); }
  private static String required(String key) { String value = System.getenv(key); if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + key); return value; }
}
