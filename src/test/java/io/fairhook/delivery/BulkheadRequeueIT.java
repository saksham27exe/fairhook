package io.fairhook.delivery;

import com.sun.net.httpserver.HttpServer;
import io.fairhook.domain.ClaimedDelivery;
import io.fairhook.domain.DeliveryRecord;
import io.fairhook.domain.DeliveryStatus;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.repository.DeliveryRepository;
import io.fairhook.service.EndpointService;
import io.fairhook.service.EventIngestionService;
import io.fairhook.support.EmbeddedPostgresSupport;
import io.micrometer.core.instrument.MeterRegistry;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A lease can be reclaimed while the original HTTP call is still running on this worker, so the
 * endpoint's local bulkhead is full when the same delivery is claimed again. The dispatcher must
 * hand the delivery back immediately instead of parking a global permit (and burning the new lease)
 * behind the slow endpoint.
 */
@DirtiesContext // stop this context\'s background claimer/reaper before the next test class
@SpringBootTest(properties = {
        "fairhook.claimer.enabled=false",
        "fairhook.reaper.enabled=false",
        "fairhook.dispatcher.max-in-flight=8",
        "fairhook.http-client.connect-timeout=1s",
        "fairhook.http-client.request-timeout=5s",
        "fairhook.ssrf.block-private-networks=false"
})
class BulkheadRequeueIT {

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

    @Autowired
    private LeaseReaper leaseReaper;

    @Autowired
    private WebhookDispatcher dispatcher;

    @Autowired
    private MeterRegistry meterRegistry;

    private HttpServer mockServer;
    private final CountDownLatch firstCallArrived = new CountDownLatch(1);
    private final CountDownLatch releaseSlowCall = new CountDownLatch(1);

    @BeforeEach
    void setUp() throws IOException {
        EmbeddedPostgresSupport.truncateAll(jdbcTemplate);
        mockServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockServer.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        mockServer.createContext("/slow", ex -> {
            ex.getRequestBody().readAllBytes();
            firstCallArrived.countDown();
            try {
                releaseSlowCall.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        mockServer.start();
    }

    @AfterEach
    void tearDown() {
        releaseSlowCall.countDown();
        if (mockServer != null) {
            mockServer.stop(0);
        }
    }

    @Test
    void fullBulkheadRequeuesDeliveryInsteadOfBlocking() throws Exception {
        EndpointRecord endpoint = endpointService.create(
                "tenant_bulkhead",
                "http://127.0.0.1:" + mockServer.getAddress().getPort() + "/slow",
                null, 1, 8);
        UUID deliveryId = ingestionService.ingest(endpoint.id(), "bh-1", "order.created",
                "{}".getBytes(StandardCharsets.UTF_8), "application/json").delivery().id();
        int permitsAtRest = dispatcher.availableGlobalPermits();

        // 1. Claim with a tiny lease and start the (slow) HTTP call; it now holds the endpoint's only local permit.
        ClaimedDelivery first = claimOne(Duration.ofMillis(150));
        assertThat(dispatcher.tryReservePermits(1)).isEqualTo(1);
        dispatcher.dispatchWithReservedPermit(first);
        assertThat(firstCallArrived.await(5, TimeUnit.SECONDS)).isTrue();

        // 2. Lease expires while that call is still running; the reaper puts the row back to PENDING.
        Awaitility.await().atMost(Duration.ofSeconds(3)).until(() -> leaseReaper.reapOnce() == 1);

        // 3. The same delivery is claimed again and dispatched on this worker: bulkhead is full.
        ClaimedDelivery second = claimOne(Duration.ofSeconds(30));
        assertThat(second.fenceToken()).isGreaterThan(first.fenceToken());
        assertThat(dispatcher.tryReservePermits(1)).isEqualTo(1);
        dispatcher.dispatchWithReservedPermit(second);

        // It must be handed back quickly (the slow call is still blocked), not parked waiting for a permit.
        Awaitility.await().atMost(Duration.ofSeconds(1)).untilAsserted(() -> {
            DeliveryRecord row = deliveryRepository.findById(deliveryId).orElseThrow();
            assertThat(row.status()).isEqualTo(DeliveryStatus.PENDING);
            assertThat(row.claimedBy()).isNull();
            assertThat(row.fenceToken()).isEqualTo(second.fenceToken());
            // Only the reaper's LEASE_EXPIRED counted as an attempt; the hand-back is not an attempt.
            assertThat(row.attemptCount()).isEqualTo(1);
            // Only the stuck first call still holds a global permit.
            assertThat(dispatcher.availableGlobalPermits()).isEqualTo(permitsAtRest - 1);
        });
        assertThat(firstCallArrived.getCount()).isZero();
        assertThat(meterRegistry.counter("fairhook.dispatcher.bulkhead.requeued").count()).isEqualTo(1.0);
    }

    private ClaimedDelivery claimOne(Duration lease) {
        List<ClaimedDelivery> claimed = deliveryRepository.claimClosedBatch("worker-bh", 1, 1, lease);
        assertThat(claimed).hasSize(1);
        return claimed.getFirst();
    }
}
