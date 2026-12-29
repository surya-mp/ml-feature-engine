package io.mlfeatureengine.grpc;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.mlfeatureengine.domain.Contracts.FeatureVector;
import io.mlfeatureengine.integration.EngineIntegrationProperties;
import io.mlfeatureengine.service.FeatureServingService;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Map;

/** Optional protobuf/gRPC serving edge. Authentication remains the deployment gateway's responsibility. */
@Component
@ConditionalOnProperty(name = "feature-engine.grpc.enabled", havingValue = "true")
public class FeatureGrpcServer extends FeatureServiceGrpc.FeatureServiceImplBase {
    private final FeatureServingService serving; private final ObjectMapper json; private final EngineIntegrationProperties.Grpc cfg; private Server server;
    public FeatureGrpcServer(FeatureServingService serving, ObjectMapper json, EngineIntegrationProperties properties) { this.serving = serving; this.json = json; this.cfg = properties.getGrpc(); }
    @PostConstruct void start() throws IOException { server = NettyServerBuilder.forPort(cfg.getPort()).addService(this).build().start(); }
    @PreDestroy void stop() { if (server != null) server.shutdown(); }
    @Override public void getOnlineFeatures(OnlineFeatureRequest request, StreamObserver<OnlineFeatureResponse> observer) {
        try { observer.onNext(map(serving.get(request.getEntity(), request.getEntityId(), request.getFeaturesList()))); observer.onCompleted(); }
        catch (RuntimeException failure) { observer.onError(io.grpc.Status.NOT_FOUND.withDescription(failure.getMessage()).withCause(failure).asRuntimeException()); }
    }
    @Override public void getOnlineFeaturesBatch(OnlineFeatureBatchRequest request, StreamObserver<OnlineFeatureBatchResponse> observer) {
        try {
            OnlineFeatureBatchResponse response = OnlineFeatureBatchResponse.newBuilder().addAllVectors(serving.getBatch(request.getEntity(), request.getEntityIdsList(), request.getFeaturesList()).stream().map(this::map).toList()).build();
            observer.onNext(response); observer.onCompleted();
        } catch (RuntimeException failure) { observer.onError(io.grpc.Status.INTERNAL.withDescription(failure.getMessage()).withCause(failure).asRuntimeException()); }
    }
    private OnlineFeatureResponse map(FeatureVector vector) {
        try {
            OnlineFeatureResponse.Builder response = OnlineFeatureResponse.newBuilder().setEntity(vector.entity()).setEntityId(vector.entityId()).setEventTimestamp(vector.eventTimestamp().toString()).setValuesJson(json.writeValueAsString(vector.values()));
            vector.featureTimestamps().forEach((feature, timestamp) -> response.putFeatureTimestamps(feature, timestamp.toString()));
            return response.build();
        } catch (Exception failure) { throw new IllegalStateException("Could not serialize gRPC feature vector", failure); }
    }
}
