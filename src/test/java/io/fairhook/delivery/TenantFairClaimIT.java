package io.fairhook.delivery;

import io.fairhook.domain.ClaimedDelivery;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.repository.DeliveryRepository;
import io.fairhook.service.EndpointService;
import io.fairhook.service.EventIngestionService;
import io.fairhook.support.EmbeddedPostgresSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Fairness is per tenant, not per endpoint: a tenant that registers many endpoints must not get a
 * bigger share of a contended claim batch than a tenant with a single endpoint.
 */
@DirtiesContext // stop this context\'s background claimer/reaper before the next test class
@SpringBootTest(properties = {
        "fairhook.claimer.enabled=false",
        "fairhook.reaper.enabled=false"
})
class TenantFairClaimIT {

    private static final String BIG = "tenant_many_endpoints";
    private static final String SMALL = "tenant_one_endpoint";

    @DynamicPropertySource
    static void postgresProperties(DynamicPropertyRegistry registry) {
        EmbeddedPostgresSupport.registerProperties(registry);
    }

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EndpointService endpointService;

    @Autowired
    private EventIngestionService ingestionService;

    @Autowired
    private DeliveryRepository deliveryRepository;

    @BeforeEach
    void setUp() {
        EmbeddedPostgresSupport.truncateAll(jdbcTemplate);
    }

    @Test
    void tenantWithManyEndpointsGetsSameShareAsTenantWithOne() {
        // The big tenant's events are all older, so ordering by age alone would hand it the whole batch.
        for (int e = 0; e < 10; e++) {
            EndpointRecord endpoint = endpointService.create(
                    BIG, "http://127.0.0.1:9/big-" + e, null, 10, 3);
            ingest(endpoint, "big-" + e, 3);
        }
        EndpointRecord small = endpointService.create(SMALL, "http://127.0.0.1:9/small", null, 10, 3);
        ingest(small, "small", 3);

        List<ClaimedDelivery> batch = deliveryRepository.claimClosedBatch("w1", 4, 5, Duration.ofSeconds(30));

        assertThat(batch).hasSize(4);
        Map<String, Long> perTenant = batch.stream()
                .collect(Collectors.groupingBy(ClaimedDelivery::tenantId, Collectors.counting()));
        assertThat(perTenant).containsEntry(BIG, 2L).containsEntry(SMALL, 2L);

        // Within the big tenant, its endpoints still take turns: two rows from two different endpoints.
        List<UUID> bigEndpoints = batch.stream()
                .filter(c -> c.tenantId().equals(BIG))
                .map(ClaimedDelivery::endpointId)
                .toList();
        assertThat(bigEndpoints).doesNotHaveDuplicates();
    }

    @Test
    void singleBusyTenantStillFillsTheWholeBatch() {
        for (int e = 0; e < 3; e++) {
            EndpointRecord endpoint = endpointService.create(
                    BIG, "http://127.0.0.1:9/solo-" + e, null, 10, 3);
            ingest(endpoint, "solo-" + e, 5);
        }

        List<ClaimedDelivery> batch = deliveryRepository.claimClosedBatch("w1", 12, 5, Duration.ofSeconds(30));

        assertThat(batch).hasSize(12);
        Map<UUID, Long> perEndpoint = batch.stream()
                .collect(Collectors.groupingBy(ClaimedDelivery::endpointId, Collectors.counting()));
        assertThat(perEndpoint.values()).containsOnly(4L);
    }

    private void ingest(EndpointRecord endpoint, String keyPrefix, int count) {
        for (int i = 0; i < count; i++) {
            ingestionService.ingest(endpoint.id(), keyPrefix + "-" + i, "fair.evt",
                    "{}".getBytes(StandardCharsets.UTF_8), "application/json");
        }
    }
}
