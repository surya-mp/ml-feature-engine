package io.mlfeatureengine.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;

/** Single progress reporter after all Kafka partitions. Associate offsets and the actual
 * input watermark with the barrier that captured them, including on worker restore. */
public final class SourceProgress extends AbstractStreamOperator<String>
    implements OneInputStreamOperator<Tuple4<String,Integer,Long,String>, String> {
    static final ObjectMapper JSON = new ObjectMapper();
    static final class Decode implements KafkaRecordDeserializationSchema<Tuple4<String,Integer,Long,String>> {
        public void deserialize(ConsumerRecord<byte[],byte[]> r, Collector<Tuple4<String,Integer,Long,String>> out) {
            out.collect(Tuple4.of(r.topic(), r.partition(), r.offset(), r.value() == null ? "" : new String(r.value(), StandardCharsets.UTF_8)));
        }
        public TypeInformation<Tuple4<String,Integer,Long,String>> getProducedType() {
            return TypeInformation.of(new TypeHint<Tuple4<String,Integer,Long,String>>() {});
        }
    }
    private final String callback;
    private final Map<String,Long> offsets = new TreeMap<>();
    private final TreeMap<Long,String> pending = new TreeMap<>();
    private long watermark = Long.MIN_VALUE;
    private transient ListState<String> progress;
    private transient HttpClient client;
    SourceProgress(String engine, String jobId) {
        callback = jobId == null || jobId.isBlank() ? null : engine + "/v1/materializations/" + jobId + "/checkpoint";
    }
    @Override public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        progress = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("source-progress", String.class));
        for (String saved : progress.get()) {
            var state = JSON.readTree(saved);
            watermark = state.get("watermarkMillis").asLong();
            state.get("offsets").fields().forEachRemaining(e -> offsets.put(e.getKey(), e.getValue().asLong()));
        }
    }
    @Override public void processElement(StreamRecord<Tuple4<String,Integer,Long,String>> record) {
        var value = record.getValue();
        offsets.put(value.f0 + ":" + value.f1, value.f2 + 1);
        output.collect(record.replace(value.f3));
    }
    @Override public void processWatermark(Watermark mark) throws Exception {
        watermark = Math.max(watermark, mark.getTimestamp());
        super.processWatermark(mark);
    }
    @Override public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        progress.update(List.of(JSON.writeValueAsString(Map.of("watermarkMillis",watermark,"offsets",offsets))));
        var body = JSON.createObjectNode();
        body.put("sourceOffset", JSON.writeValueAsString(Map.of("checkpointId",context.getCheckpointId(),"nextOffsets",offsets)));
        if (watermark != Long.MIN_VALUE) body.put("watermark",Instant.ofEpochMilli(watermark).toString());
        pending.put(context.getCheckpointId(), body.toString());
    }
    @Override public void notifyCheckpointComplete(long id) throws Exception {
        super.notifyCheckpointComplete(id);
        String body = pending.get(id);
        pending.headMap(id,true).clear();
        if (body == null || callback == null) return;
        try {
            var request = HttpRequest.newBuilder(URI.create(callback)).timeout(Duration.ofSeconds(5))
                .header("Content-Type","application/json").PUT(HttpRequest.BodyPublishers.ofString(body)).build();
            int status = client.send(request,HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status / 100 != 2) System.err.printf("Checkpoint %d callback returned HTTP %d%n",id,status);
        } catch (java.io.IOException e) {
            System.err.printf("Checkpoint %d callback unavailable: %s%n",id,e);
        }
    }
    @Override public void notifyCheckpointAborted(long id) throws Exception {
        super.notifyCheckpointAborted(id);
        pending.remove(id);
    }
}
