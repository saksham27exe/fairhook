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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Stress test for the per-endpoint {@code max_in_flight} limit: many claimers race against the same
 * endpoint while other "workers" complete deliveries, and a sampler watches the IN_FLIGHT count.
 */
@DirtiesContext // stop this context\'s background claimer/reaper before the next test class
@SpringBootTest(properties = {
        "fairhook.claimer.enabled=false",
        "fairhook.reaper.enabled=false",
        "spring.datasource.hikari.maximum-pool-size=24"
})
class ClaimConcurrencyIT {

    private static final int MAX_IN_FLIGHT = 4;
    private static final int CLAIMERS = 8;
    private static final int EVENTS = 3000;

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
    void concurrentClaimersNeverExceedEndpointMaxInFlight() throws Exception {
        EndpointRecord endpoint = endpointService.create(
                "tenant_race", "http://127.0.0.1:9/never-called", null, MAX_IN_FLIGHT, 8);
        for (int i = 0; i < EVENTS; i++) {
            ingestionService.ingest(endpoint.id(), "race-" + i, "race.evt",
                    "{}".getBytes(StandardCharsets.UTF_8), "application/json");
        }

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicInteger maxObserved = new AtomicInteger();
        AtomicInteger totalClaimed = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(CLAIMERS + 1);
        List<java.util.concurrent.Future<?>> futures = new ArrayList<>();

        futures.add(pool.submit(() -> {
            start.await();
            while (running.get()) {
                Integer inFlight = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM deliveries WHERE endpoint_id = ? AND status = 'IN_FLIGHT'",
                        Integer.class, endpoint.id());
                maxObserved.accumulateAndGet(inFlight == null ? 0 : inFlight, Math::max);
            }
            return null;
        }));

        for (int w = 0; w < CLAIMERS; w++) {
            String workerId = "race-worker-" + w;
            futures.add(pool.submit(() -> {
                start.await();
                ThreadLocalRandom rnd = ThreadLocalRandom.current();
                while (running.get()) {
                    List<ClaimedDelivery> claimed = deliveryRepository.claimClosedBatch(
                            workerId, rnd.nextInt(1, 6), rnd.nextInt(1, 5), Duration.ofSeconds(30));
                    totalClaimed.addAndGet(claimed.size());
                    for (ClaimedDelivery d : claimed) {
                        if (rnd.nextInt(4) == 0) {
                            Thread.sleep(rnd.nextInt(0, 3));
                        }
                        deliveryRepository.commitDelivered(d.deliveryId(), d.fenceToken(), 200);
                    }
                }
                return null;
            }));
        }

        start.countDown();
        Thread.sleep(4000);
        running.set(false);
        for (var f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        assertThat(totalClaimed.get()).as("claimers made progress").isGreaterThan(50);
        assertThat(maxObserved.get()).as("max IN_FLIGHT observed for endpoint").isLessThanOrEqualTo(MAX_IN_FLIGHT);
    }
}
