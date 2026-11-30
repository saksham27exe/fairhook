package io.fairhook.delivery;

import com.sun.net.httpserver.HttpServer;
import io.fairhook.domain.AttemptOutcome;
import io.fairhook.domain.ClaimedDelivery;
import io.fairhook.domain.DeliveryRecord;
import io.fairhook.domain.DeliveryStatus;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.repository.DeliveryAttemptRepository;
import io.fairhook.repository.DeliveryRepository;
import io.fairhook.service.EndpointService;
import io.fairhook.service.EventIngestionService;
import io.fairhook.support.EmbeddedPostgresSupport;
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
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext // stop this context\'s background claimer/reaper before the next test class
@SpringBootTest(properties = {
        "fairhook.claimer.enabled=true",
        "fairhook.claimer.poll-interval=25ms",
        "fairhook.claimer.per-endpoint-cap=4",
        "fairhook.claimer.batch-size=20",
        "fairhook.claimer.lease-duration=5s",
        "fairhook.dispatcher.max-in-flight=32",
        "fairhook.reaper.enabled=false",
        "fairhook.retry.base-delay=40ms",
        "fairhook.retry.max-delay=200ms",
        "fairhook.http-client.connect-timeout=1s",
        "fairhook.http-client.request-timeout=800ms",
        "fairhook.http-client.max-response-bytes=65536",
        "fairhook.ssrf.block-private-networks=false"
})
class FairClaimAndDispatchIT {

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
    private DeliveryAttemptRepository attemptRepository;

    @Autowired
    private FairClaimer fairClaimer;

    @Autowired
    private LeaseReaper leaseReaper;

    @Autowired
    private DeliveryOutcomeRecorder outcomeRecorder;

    private HttpServer mockServer;
    private int serverPort;

    @BeforeEach
    void setUp() throws IOException {
        EmbeddedPostgresSupport.truncateAll(jdbcTemplate);
        mockServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockServer.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        mockServer.start();
        serverPort = mockServer.getAddress().getPort();
    }

    @AfterEach
    void tearDown() {
        if (mockServer != null) {
            mockServer.stop(0);
        }
    }

    @Test
    void deliversWebhookWithValidHmacSignatureOverExactBytes() {
        List<byte[]> receivedBodies = new CopyOnWriteArrayList<>();
        List<String> receivedIds = new CopyOnWriteArrayList<>();
        List<String> receivedTimestamps = new CopyOnWriteArrayList<>();
        List<String> receivedSignatures = new CopyOnWriteArrayList<>();

        mockServer.createContext("/ok", ex -> {
            byte[] body = ex.getRequestBody().readAllBytes();
            receivedBodies.add(body);
            receivedIds.add(ex.getRequestHeaders().getFirst(WebhookSigner.HEADER_WEBHOOK_ID));
            receivedTimestamps.add(ex.getRequestHeaders().getFirst(WebhookSigner.HEADER_WEBHOOK_TIMESTAMP));
            receivedSignatures.add(ex.getRequestHeaders().getFirst(WebhookSigner.HEADER_WEBHOOK_SIGNATURE));
            byte[] resp = "{\"received\":true}".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, resp.length);
            try (OutputStream out = ex.getResponseBody()) {
                out.write(resp);
            }
        });

        EndpointRecord endpoint = endpointService.create(
                "tenant_hmac",
                "http://127.0.0.1:" + serverPort + "/ok",
                null,
                5,
                3
        );
        byte[] exactPayload = "{ \"z\": 9, \"a\": \"fairhook\" }".getBytes(StandardCharsets.UTF_8);
        UUID deliveryId = ingestionService.ingest(
                endpoint.id(), "hmac-1", "payment.captured", exactPayload, "application/json"
        ).delivery().id();

        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            DeliveryRecord d = deliveryRepository.findById(deliveryId).orElseThrow();
            assertThat(d.status()).isEqualTo(DeliveryStatus.DELIVERED);
            assertThat(d.attemptCount()).isEqualTo(1);
            assertThat(d.lastHttpStatus()).isEqualTo(200);
        });

        assertThat(receivedBodies).hasSize(1);
        assertThat(receivedBodies.getFirst()).isEqualTo(exactPayload);
        assertThat(receivedIds.getFirst()).isEqualTo(deliveryId.toString());
        long ts = Long.parseLong(receivedTimestamps.getFirst());
        assertThat(WebhookSigner.verify(
                endpoint.signingSecret(), deliveryId, ts, receivedBodies.getFirst(), receivedSignatures.getFirst()
        )).isTrue();
    }

    @Test
    void slowEndpointDoesNotStarveHealthyEndpointAndRespectsPerEndpointMaxInFlight() {
        AtomicInteger slowConcurrent = new AtomicInteger();
        AtomicInteger slowMaxObserved = new AtomicInteger();
        AtomicInteger fastDelivered = new AtomicInteger();

        mockServer.createContext("/slow", ex -> {
            int cur = slowConcurrent.incrementAndGet();
            slowMaxObserved.accumulateAndGet(cur, Math::max);
            try {
                Thread.sleep(250);
                ex.sendResponseHeaders(200, -1);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            } finally {
                slowConcurrent.decrementAndGet();
                ex.close();
            }
        });

        mockServer.createContext("/fast", ex -> {
            ex.getRequestBody().readAllBytes();
            fastDelivered.incrementAndGet();
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });

        EndpointRecord slowEndpoint = endpointService.create(
                "tenant_slow", "http://127.0.0.1:" + serverPort + "/slow", null, 2, 3);
        EndpointRecord fastEndpoint = endpointService.create(
                "tenant_fast", "http://127.0.0.1:" + serverPort + "/fast", null, 8, 3);

        for (int i = 0; i < 12; i++) {
            ingestionService.ingest(
                    slowEndpoint.id(), "slow-" + i, "slow.evt", "{\"i\":1}".getBytes(StandardCharsets.UTF_8),
                    "application/json");
        }
        for (int i = 0; i < 10; i++) {
            ingestionService.ingest(
                    fastEndpoint.id(), "fast-" + i, "fast.evt", "{\"i\":2}".getBytes(StandardCharsets.UTF_8),
                    "application/json");
        }

        // Fast tenant must finish well before the slow tenant drains (12 / 2 * 250ms = ~1.5s)
        Awaitility.await().atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(fastDelivered.get()).isEqualTo(10)
        );
        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            Integer slowDone = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM deliveries WHERE endpoint_id = ? AND status = 'DELIVERED'",
                    Integer.class, slowEndpoint.id());
            assertThat(slowDone).isEqualTo(12);
        });
        assertThat(slowMaxObserved.get()).isLessThanOrEqualTo(2);
    }

    @Test
    void retriesOn500IntoDlqAndHonors429RetryAfter() {
        AtomicInteger calls429 = new AtomicInteger();

        mockServer.createContext("/always-500", ex -> {
            ex.getRequestBody().readAllBytes();
            byte[] err = "upstream failure".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(500, err.length);
            try (OutputStream out = ex.getResponseBody()) {
                out.write(err);
            }
        });

        mockServer.createContext("/rate-limited", ex -> {
            ex.getRequestBody().readAllBytes();
            if (calls429.incrementAndGet() == 1) {
                ex.getResponseHeaders().add("Retry-After", "1");
                ex.sendResponseHeaders(429, -1);
                ex.close();
            } else {
                ex.sendResponseHeaders(200, -1);
                ex.close();
            }
        });

        EndpointRecord errEndpoint = endpointService.create(
                "tenant_500", "http://127.0.0.1:" + serverPort + "/always-500", null, 4, 3);
        EndpointRecord rlEndpoint = endpointService.create(
                "tenant_429", "http://127.0.0.1:" + serverPort + "/rate-limited", null, 4, 3);

        UUID dlqDeliveryId = ingestionService.ingest(
                errEndpoint.id(), "err-1", "fail.evt", "{\"x\":1}".getBytes(StandardCharsets.UTF_8),
                "application/json").delivery().id();
        UUID rlDeliveryId = ingestionService.ingest(
                rlEndpoint.id(), "rl-1", "rl.evt", "{\"x\":2}".getBytes(StandardCharsets.UTF_8),
                "application/json").delivery().id();

        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            DeliveryRecord dlq = deliveryRepository.findById(dlqDeliveryId).orElseThrow();
            assertThat(dlq.status()).isEqualTo(DeliveryStatus.DLQ);
            assertThat(dlq.attemptCount()).isEqualTo(3);

            DeliveryRecord rl = deliveryRepository.findById(rlDeliveryId).orElseThrow();
            assertThat(rl.status()).isEqualTo(DeliveryStatus.DELIVERED);
            assertThat(rl.attemptCount()).isEqualTo(2);
        });

        assertThat(attemptRepository.findByDeliveryId(dlqDeliveryId))
                .extracting(a -> a.outcome())
                .containsExactly(AttemptOutcome.HTTP_ERROR, AttemptOutcome.HTTP_ERROR, AttemptOutcome.HTTP_ERROR);
        assertThat(attemptRepository.findByDeliveryId(rlDeliveryId))
                .extracting(a -> a.outcome())
                .containsExactly(AttemptOutcome.RATE_LIMITED, AttemptOutcome.DELIVERED);
    }

    @Test
    void enforcesHardDeadlineOnSlowLorisAndResponseCapOnOversizedBody() {
        mockServer.createContext("/slow-loris", ex -> {
            ex.getRequestBody().readAllBytes();
            ex.sendResponseHeaders(200, 0);
            try (OutputStream out = ex.getResponseBody()) {
                for (int i = 0; i < 30; i++) {
                    out.write('a');
                    out.flush();
                    Thread.sleep(150);
                }
            } catch (Exception ignored) {
            }
        });

        mockServer.createContext("/oversized", ex -> {
            ex.getRequestBody().readAllBytes();
            byte[] chunk = new byte[16_384];
            java.util.Arrays.fill(chunk, (byte) 'B');
            ex.sendResponseHeaders(200, chunk.length * 16L);
            try (OutputStream out = ex.getResponseBody()) {
                for (int i = 0; i < 16; i++) {
                    out.write(chunk);
                }
            } catch (IOException ignored) {
            }
        });

        EndpointRecord slowLorisEndpoint = endpointService.create(
                "tenant_loris", "http://127.0.0.1:" + serverPort + "/slow-loris", null, 2, 1);
        EndpointRecord bigBodyEndpoint = endpointService.create(
                "tenant_big", "http://127.0.0.1:" + serverPort + "/oversized", null, 2, 1);

        UUID lorisId = ingestionService.ingest(
                slowLorisEndpoint.id(), "loris-1", "test.loris", "{\"k\":1}".getBytes(StandardCharsets.UTF_8),
                "application/json").delivery().id();
        UUID bigId = ingestionService.ingest(
                bigBodyEndpoint.id(), "big-1", "test.big", "{\"k\":2}".getBytes(StandardCharsets.UTF_8),
                "application/json").delivery().id();

        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            DeliveryRecord loris = deliveryRepository.findById(lorisId).orElseThrow();
            assertThat(loris.status()).isEqualTo(DeliveryStatus.DLQ);
            assertThat(loris.lastErrorCode()).isEqualTo(AttemptOutcome.TIMEOUT.name());

            DeliveryRecord big = deliveryRepository.findById(bigId).orElseThrow();
            assertThat(big.status()).isEqualTo(DeliveryStatus.DLQ);
            assertThat(big.lastErrorCode()).isEqualTo(AttemptOutcome.RESPONSE_TOO_LARGE.name());
        });
    }

    @Test
    void leaseReaperAndFenceTokenRejectStaleWorkerCommit() {
        mockServer.createContext("/reclaimed-ok", ex -> {
            ex.getRequestBody().readAllBytes();
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });

        // Temporarily disable endpoint via SQL or create after stopping claimer? Even simpler:
        // claim manually with short lease (150ms) before letting claimer run, by pausing claimer!
        fairClaimer.stop();
        try {
            EndpointRecord endpoint = endpointService.create(
                    "tenant_fence", "http://127.0.0.1:" + serverPort + "/reclaimed-ok", null, 2, 4);
            UUID deliveryId = ingestionService.ingest(
                    endpoint.id(), "fence-1", "order.created", "{\"v\":1}".getBytes(StandardCharsets.UTF_8),
                    "application/json").delivery().id();

            List<ClaimedDelivery> firstClaim = deliveryRepository.claimClosedBatch(
                    "paused-worker-1", 10, 5, Duration.ofMillis(150));
            assertThat(firstClaim).hasSize(1);
            ClaimedDelivery staleLease = firstClaim.getFirst();
            assertThat(staleLease.fenceToken()).isEqualTo(1L);

            Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> leaseReaper.reapOnce() == 1);

            DeliveryRecord afterReap = deliveryRepository.findById(deliveryId).orElseThrow();
            assertThat(afterReap.status()).isEqualTo(DeliveryStatus.PENDING);
            assertThat(afterReap.fenceToken()).isEqualTo(2L);
            assertThat(afterReap.attemptCount()).isEqualTo(1);

            // Second worker claims with fence_token=3 and delivers
            List<ClaimedDelivery> secondClaim = deliveryRepository.claimClosedBatch(
                    "healthy-worker-2", 10, 5, Duration.ofSeconds(10));
            assertThat(secondClaim).hasSize(1);
            ClaimedDelivery freshLease = secondClaim.getFirst();
            assertThat(freshLease.fenceToken()).isEqualTo(3L);

            DeliveryOutcomeRecorder.CommitStatus freshCommit = outcomeRecorder.record(
                    freshLease,
                    new DeliveryTransportResult(AttemptOutcome.DELIVERED, 200, null, 10, null, null, false, false)
            );
            assertThat(freshCommit).isEqualTo(DeliveryOutcomeRecorder.CommitStatus.COMMITTED);

            // Paused worker wakes up and tries to commit its stale result (say 500 error!) with fence_token=1
            DeliveryOutcomeRecorder.CommitStatus staleCommit = outcomeRecorder.record(
                    staleLease,
                    new DeliveryTransportResult(AttemptOutcome.HTTP_ERROR, 500, null, 900, "stale 500", null, true, true)
            );
            assertThat(staleCommit).isEqualTo(DeliveryOutcomeRecorder.CommitStatus.STALE_FENCE_REJECTED);

            DeliveryRecord finalState = deliveryRepository.findById(deliveryId).orElseThrow();
            assertThat(finalState.status()).isEqualTo(DeliveryStatus.DELIVERED);
            assertThat(finalState.lastHttpStatus()).isEqualTo(200);
            assertThat(attemptRepository.findByDeliveryId(deliveryId))
                    .extracting(a -> a.outcome())
                    .containsExactly(
                            AttemptOutcome.LEASE_EXPIRED,
                            AttemptOutcome.DELIVERED,
                            AttemptOutcome.STALE_FENCE_REJECTED
                    );
        } finally {
            fairClaimer.start();
        }
    }
}
