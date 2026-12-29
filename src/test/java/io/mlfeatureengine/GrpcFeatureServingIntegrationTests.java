package io.mlfeatureengine;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.mlfeatureengine.domain.Contracts;
import io.mlfeatureengine.domain.FeatureDefinition;
import io.mlfeatureengine.domain.Contracts.EntityDefinition;
import io.mlfeatureengine.grpc.FeatureServiceGrpc;
import io.mlfeatureengine.grpc.OnlineFeatureRequest;
import io.mlfeatureengine.service.FeatureRegistry;
import io.mlfeatureengine.service.FeatureServingService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {"feature-engine.grpc.enabled=true", "feature-engine.grpc.port=19090"})
class GrpcFeatureServingIntegrationTests {
    @Autowired FeatureRegistry registry;
    @Autowired FeatureServingService serving;
    private ManagedChannel channel;

    @AfterEach void closeChannel() { if (channel != null) channel.shutdownNow(); }

    @Test void servesAFilteredFeatureVectorOverGrpc() {
        registry.register(new EntityDefinition("grpc_customer", "customer_id", ""));
        registry.register(new FeatureDefinition("grpc_spend", "grpc_customer", "double", "sum(amount) over 7d", List.of("orders"), List.of(), FeatureDefinition.ComputeMode.BATCH, "test", null, null, null, null));
        registry.register(new FeatureDefinition("grpc_count", "grpc_customer", "long", "count(amount) over 7d", List.of("orders"), List.of(), FeatureDefinition.ComputeMode.BATCH, "test", null, null, null, null));
        serving.write(new Contracts.WriteVectorRequest("grpc_customer", "c-1", Map.of("grpc_spend", 42.5, "grpc_count", 1), Instant.parse("2026-01-01T00:00:00Z")));

        channel = ManagedChannelBuilder.forAddress("localhost", 19090).usePlaintext().build();
        var response = FeatureServiceGrpc.newBlockingStub(channel).getOnlineFeatures(OnlineFeatureRequest.newBuilder()
                .setEntity("grpc_customer").setEntityId("c-1").addFeatures("grpc_spend").build());

        assertThat(response.getEntity()).isEqualTo("grpc_customer");
        assertThat(response.getValuesJson()).contains("grpc_spend").doesNotContain("grpc_count");
        assertThat(response.getFeatureTimestampsMap()).containsKey("grpc_spend");
    }
}
