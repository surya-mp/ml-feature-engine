package io.mlfeatureengine;

import io.mlfeatureengine.domain.Contracts.EntityDefinition;
import io.mlfeatureengine.domain.FeatureDefinition;
import io.mlfeatureengine.service.FeatureRegistry;
import io.mlfeatureengine.service.FeatureServingService;
import io.mlfeatureengine.service.TrainingDatasetBuilder;
import io.mlfeatureengine.consistency.ConsistencyService;
import io.mlfeatureengine.domain.Contracts;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import java.util.List;
import java.util.Map;
import java.time.Instant;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class FeatureEngineApplicationTests {
    @Autowired FeatureRegistry registry;
    @Autowired FeatureServingService serving;
    @Autowired TrainingDatasetBuilder datasets;
    @Autowired ConsistencyService consistency;
    @Test void registeredFeaturesAreVersioned() {
        registry.register(new EntityDefinition("customer", "customer_id", ""));
        FeatureDefinition request = new FeatureDefinition("customer_30d_spend", "customer", "double", "sum(amount) over 30d",
                List.of("orders"), List.of(), FeatureDefinition.ComputeMode.BATCH, "risk", null, null, null, null);
        assertThat(registry.register(request).version()).isEqualTo(1);
        assertThat(registry.register(request).version()).isEqualTo(2);
    }
    @Test void historicalRowsUseAsOfValuesAndMatchOnlineServing() {
        registry.register(new EntityDefinition("account", "account_id", ""));
        registry.register(new FeatureDefinition("account_7d_spend", "account", "double", "sum(amount) over 7d", List.of("orders"), List.of(), FeatureDefinition.ComputeMode.BATCH, "risk", null, null, null, null));
        serving.write(new Contracts.WriteVectorRequest("account", "a-1", Map.of("account_7d_spend", 10.0), Instant.parse("2026-01-01T00:00:00Z")));
        serving.write(new Contracts.WriteVectorRequest("account", "a-1", Map.of("account_7d_spend", 25.0), Instant.parse("2026-01-02T00:00:00Z")));
        var result = datasets.execute(new Contracts.DatasetExecutionRequest("account", null, List.of("account_7d_spend"), List.of(new Contracts.TrainingEvent("a-1", Instant.parse("2026-01-01T12:00:00Z"), 0, Instant.parse("2026-01-03T00:00:00Z"))), Contracts.MissingValuePolicy.DROP_ROW));
        assertThat(result.rows()).singleElement().extracting(row -> row.features().get("account_7d_spend")).isEqualTo(10.0);
        assertThat(consistency.compare(new Contracts.ConsistencyRequest("account", "a-1", List.of("account_7d_spend"), Instant.parse("2026-01-02T00:00:00Z"), 0d)).status()).isEqualTo("CONSISTENT");
    }
}
