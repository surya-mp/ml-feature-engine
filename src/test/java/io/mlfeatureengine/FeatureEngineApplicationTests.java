package io.mlfeatureengine;

import io.mlfeatureengine.domain.Contracts.EntityDefinition;
import io.mlfeatureengine.domain.FeatureDefinition;
import io.mlfeatureengine.service.FeatureRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import java.util.List;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class FeatureEngineApplicationTests {
    @Autowired FeatureRegistry registry;
    @Test void registeredFeaturesAreVersioned() {
        registry.register(new EntityDefinition("customer", "customer_id", ""));
        FeatureDefinition request = new FeatureDefinition("customer_30d_spend", "customer", "double", "sum(amount)",
                List.of("orders"), List.of(), FeatureDefinition.ComputeMode.BATCH, "risk", null, null, null, null);
        assertThat(registry.register(request).version()).isEqualTo(1);
        assertThat(registry.register(request).version()).isEqualTo(2);
    }
}
