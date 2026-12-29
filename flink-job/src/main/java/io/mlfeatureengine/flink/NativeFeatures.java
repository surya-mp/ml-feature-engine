package io.mlfeatureengine.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import java.time.*;
import java.net.URI;
import java.net.http.*;
import java.util.*;

/** Checkpointed per-customer event history for the bounded local materialization interval. */
final class NativeFeatures extends KeyedProcessFunction<String,FeatureStreamJob.EventEnvelope,String> {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final String endpoint, plan;
    private final Instant start,end;
    private transient MapState<String,String> history;
    private transient MapState<String,String> latestValues;
    private transient JsonNode nodes;
    private transient HttpClient http;
    private transient long retentionMillis;
    NativeFeatures(String endpoint,String plan, Instant start, Instant end) {
        this.endpoint=endpoint; this.plan=plan; this.start=start; this.end=end;
    }
    @Override public void open(Configuration cfg) throws Exception {
        history=getRuntimeContext().getMapState(new MapStateDescriptor<>("feature-event-history",String.class,String.class));
        latestValues=getRuntimeContext().getMapState(new MapStateDescriptor<>("latest-feature-values",String.class,String.class));
        http=HttpClient.newHttpClient(); nodes=JSON.readTree(plan).get("nodes");
        retentionMillis=Duration.ofHours(24).toMillis();
        for (var node : nodes) {
            var window=node.get("expression").get("window");
            if (window!=null && !window.isNull()) retentionMillis=Math.max(retentionMillis,Duration.parse(window.asText()).toMillis());
        }
    }
    @Override public void processElement(FeatureStreamJob.EventEnvelope e,Context ctx,Collector<String> out) throws Exception {
        var trigger=JSON.readTree(e.raw());
        Instant at=Instant.parse(trigger.get("eventTimestamp").asText());
        if (!at.isBefore(end)) return;
        if (history.contains(e.eventId())) { ctx.output(FeatureStreamJob.DEAD_LETTER,FeatureStreamJob.reason("duplicate_event",e.raw())); return; }
        if (e.eventTimeMillis()<ctx.timerService().currentWatermark()) { ctx.output(FeatureStreamJob.DEAD_LETTER,FeatureStreamJob.reason("late_event",e.raw())); return; }
        List<JsonNode> applicable=new ArrayList<>();
        for (var n:nodes) if (accepts(n,trigger)) applicable.add(n);
        if (applicable.isEmpty()) return;
        history.put(e.eventId(),e.raw());
        ctx.timerService().registerEventTimeTimer(Math.addExact(Math.addExact(e.eventTimeMillis(),retentionMillis),1L));
        if (at.isBefore(start)) return;
        for (var n:applicable) {
            var expression=n.get("expression");
            var window=expression.get("window");
            Instant lower=window==null || window.isNull() ? Instant.MIN : at.minus(Duration.parse(window.asText()));
            List<JsonNode> events=new ArrayList<>();
            String retained=latestValues.get(n.get("feature").asText());
            if (expression.get("operation").asText().equals("LAST_VALUE") && retained!=null) {
                var candidate=JSON.readTree(retained);
                if (!Instant.parse(candidate.get("eventTimestamp").asText()).isAfter(at)) events.add(candidate);
            }
            for (String raw:history.values()) {
                var candidate=JSON.readTree(raw);
                Instant time=Instant.parse(candidate.get("eventTimestamp").asText());
                if (accepts(n,candidate) && !time.isAfter(at) && !time.isBefore(lower)) events.add(candidate);
            }
            events.sort(Comparator.comparing((JsonNode v)->Instant.parse(v.get("eventTimestamp").asText())).thenComparing(v->v.get("eventId").asText()));
            var values=events.stream().map(v->v.path("values").path(expression.get("field").asText())).filter(v->!v.isMissingNode()&&!v.isNull()).toList();
            var result=JSON.createObjectNode();
            result.put("entityId",e.entityId()).put("feature",n.get("feature").asText()).put("version",n.get("version").asInt()).put("eventTimestamp",at.toString());
            result.set("value",JSON.valueToTree(aggregate(expression.get("operation").asText(),values)));
            var request=HttpRequest.newBuilder(URI.create(endpoint)).timeout(Duration.ofSeconds(20)).header("Content-Type","application/json")
                .POST(HttpRequest.BodyPublishers.ofString(result.toString())).build();
            var response=http.send(request,HttpResponse.BodyHandlers.ofString());
            if (response.statusCode()/100!=2) throw new IllegalStateException("Result write failed: "+response.statusCode()+" "+response.body());
        }
        out.collect(e.eventId());
    }
    @Override public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        List<String> expired = new ArrayList<>();
        for (var entry : history.entries()) {
            var event=JSON.readTree(entry.getValue());
            long eventTime=Instant.parse(event.get("eventTimestamp").asText()).toEpochMilli();
            if (eventTime >= timestamp-retentionMillis) continue;
            for (var node:nodes) {
                if (!node.get("expression").get("operation").asText().equals("LAST_VALUE") || !accepts(node,event)) continue;
                String field=node.get("expression").get("field").asText();
                if (event.path("values").path(field).isMissingNode() || event.path("values").path(field).isNull()) continue;
                String feature=node.get("feature").asText();
                String prior=latestValues.get(feature);
                if (prior==null || compareEvents(event,JSON.readTree(prior))>0) latestValues.put(feature,entry.getValue());
            }
            expired.add(entry.getKey());
        }
        for (String id:expired) history.remove(id);
    }
    private static int compareEvents(JsonNode a,JsonNode b) {
        int time=Instant.parse(a.get("eventTimestamp").asText()).compareTo(Instant.parse(b.get("eventTimestamp").asText()));
        return time!=0 ? time : a.get("eventId").asText().compareTo(b.get("eventId").asText());
    }
    private static boolean accepts(JsonNode node,JsonNode event) {
        return node.get("entity").equals(event.get("entity")) && node.get("sources").isArray()
            && java.util.stream.StreamSupport.stream(node.get("sources").spliterator(),false).anyMatch(s->s.equals(event.get("source")));
    }
    private static Object aggregate(String operation,List<JsonNode> values) {
        if (operation.equals("COUNT")) return values.size();
        if (operation.equals("COUNT_DISTINCT")) return values.stream().distinct().count();
        if (operation.equals("LAST_VALUE")) return values.isEmpty()?null:values.get(values.size()-1);
        if (values.stream().anyMatch(v->!v.isNumber())) throw new IllegalArgumentException("Numeric feature received a nonnumeric input");
        var stats=values.stream().mapToDouble(JsonNode::doubleValue).summaryStatistics();
        if (operation.equals("SUM")) return stats.getSum();
        if (values.isEmpty()) return null;
        return switch(operation) {case "AVG"->stats.getAverage(); case "MIN"->stats.getMin(); case "MAX"->stats.getMax();
            default->throw new IllegalArgumentException("Unsupported operation "+operation);};
    }
}
