package io.mlfeatureengine.integration.registry;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import javax.sql.DataSource;

@Configuration
@ConditionalOnExpression("'${feature-engine.registry-store:in-memory}' == 'postgres' or '${feature-engine.materialization-store:in-memory}' == 'postgres' or '${feature-engine.offline-store:in-memory}' == 'iceberg'")
class PostgresConfiguration {
    @Bean DataSource registryDataSource(@Value("${spring.datasource.url}") String url,
                                        @Value("${spring.datasource.username}") String username,
                                        @Value("${spring.datasource.password}") String password) {
        var source = new DriverManagerDataSource(); source.setDriverClassName("org.postgresql.Driver");
        source.setUrl(url); source.setUsername(username); source.setPassword(password); return source;
    }
    @Bean JdbcTemplate jdbcTemplate(DataSource registryDataSource) { return new JdbcTemplate(registryDataSource); }
    @Bean DataSourceTransactionManager transactionManager(DataSource registryDataSource) { return new DataSourceTransactionManager(registryDataSource); }
}
