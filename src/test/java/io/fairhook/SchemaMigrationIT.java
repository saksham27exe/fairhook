package io.fairhook;

import io.fairhook.support.EmbeddedPostgresSupport;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext // stop this context\'s background claimer/reaper before the next test class
@SpringBootTest(properties = {
        "fairhook.claimer.enabled=false",
        "fairhook.reaper.enabled=false"
})
class SchemaMigrationIT {

    @DynamicPropertySource
    static void postgresProperties(DynamicPropertyRegistry registry) {
        EmbeddedPostgresSupport.registerProperties(registry);
    }

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void flywayAppliesTablesAndPartialIndexesOnRealPostgres() {
        List<String> tables = jdbcTemplate.queryForList(
                """
                SELECT tablename
                FROM pg_tables
                WHERE schemaname = 'public'
                ORDER BY tablename
                """,
                String.class
        );
        assertThat(tables).contains("endpoints", "deliveries", "delivery_attempts", "flyway_schema_history");

        List<String> partialIndexes = jdbcTemplate.queryForList(
                """
                SELECT indexname
                FROM pg_indexes
                WHERE schemaname = 'public'
                  AND indexdef LIKE '%WHERE%'
                ORDER BY indexname
                """,
                String.class
        );
        assertThat(partialIndexes).containsExactlyInAnyOrder(
                "idx_deliveries_endpoint_inflight",
                "idx_deliveries_endpoint_pending_fifo",
                "idx_deliveries_inflight_lease",
                "idx_deliveries_pending_claim",
                "idx_endpoints_half_open_probe",
                "idx_endpoints_open_cooldown"
        );
    }
}
