package io.fairhook.delivery;

import com.sun.net.httpserver.HttpServer;
import io.fairhook.domain.AttemptOutcome;
import io.fairhook.domain.CircuitState;
import io.fairhook.domain.ClaimedDelivery;
import io.fairhook.domain.DeliveryRecord;
import io.fairhook.domain.DeliveryStatus;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.repository.DeliveryAttemptRepository;
import io.fairhook.repository.DeliveryRepository;
import io.fairhook.repository.EndpointRepository;
import io.fairhook.service.EndpointService;
import io.fairhook.service.EventIngestionService;
import io.fairhook.support.EmbeddedPostgresSupport;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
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
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class CircuitBreakerAndSsrfIT {

    @Nested
    @DirtiesContext // stop this context\'s background claimer/reaper before the next test class
    @SpringBootTest(properties = {
            "fairhook.claimer.enabled=true",
            "fairhook.claimer.poll-interval=25ms",
            "fairhook.reaper.enabled=false",
            "fairhook.ssrf.block-private-networks=true"
    })
    class StrictSsrfBlockingIT {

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
        private EndpointRepository endpointRepository;

        @BeforeEach
        void cleanDb() {
            EmbeddedPostgresSupport.truncateAll(jdbcTemplate);
        }

        @Test
        void blocksCloudMetadataAndLoopbackAtConnectLayerWithoutRetryingOrTrippingCircuit() {
            EndpointRecord metadataEndpoint = endpointService.create(
                    "attacker_1", "http://169.254.169.254/latest/meta-data", null, 5, 5);
            EndpointRecord localhostEndpoint = endpointService.create(
                    "attacker_2", "http://127.0.0.1:8080/actuator/env", null, 5, 5);

            UUID metaDeliveryId = ingestionService.ingest(
                    metadataEndpoint.id(), "meta-1", "test.ssrf", "{\"a\":1}".getBytes(StandardCharsets.UTF_8),
                    "application/json").delivery().id();
            UUID localDeliveryId = ingestionService.ingest(
                    localhostEndpoint.id(), "local-1", "test.ssrf", "{\"a\":2}".getBytes(StandardCharsets.UTF_8),
                    "application/json").delivery().id();

            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                DeliveryRecord meta = deliveryRepository.findById(metaDeliveryId).orElseThrow();
                assertThat(meta.status()).isEqualTo(DeliveryStatus.FAILED);
                assertThat(meta.attemptCount()).isEqualTo(1);
                assertThat(meta.lastErrorCode()).isEqualTo(AttemptOutcome.SSRF_BLOCKED.name());

                DeliveryRecord local = deliveryRepository.findById(localDeliveryId).orElseThrow();
                assertThat(local.status()).isEqualTo(DeliveryStatus.FAILED);
                assertThat(local.attemptCount()).isEqualTo(1);
                assertThat(local.lastErrorCode()).isEqualTo(AttemptOutcome.SSRF_BLOCKED.name());
            });

            assertThat(attemptRepository.findByDeliveryId(metaDeliveryId))
                    .singleElement()
                    .satisfies(a -> assertThat(a.outcome()).isEqualTo(AttemptOutcome.SSRF_BLOCKED));
            assertThat(endpointRepository.findById(metadataEndpoint.id()).orElseThrow().circuitState())
                    .isEqualTo(CircuitState.CLOSED);
        }
    }

    @Nested
    @DirtiesContext // stop this context\'s background claimer/reaper before the next test class
    @SpringBootTest(properties = {
            "fairhook.claimer.enabled=false",
            "fairhook.reaper.enabled=false",
            "fairhook.circuit-breaker.failure-threshold=3",
            "fairhook.circuit-breaker.open-duration=400ms",
            "fairhook.circuit-breaker.half-open-probe-lease=5s",
            "fairhook.retry.base-delay=20ms",
            "fairhook.retry.max-delay=50ms",
            "fairhook.ssrf.block-private-networks=false"
    })
    class MultiWorkerCircuitBreakerAndRedirectIT {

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
        private EndpointRepository endpointRepository;

        @Autowired
        private WebhookHttpClient httpClient;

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
        void ignoresRedirectsAndFailsFastOnNon429ClientErrors() {
            AtomicInteger internalAdminHits = new AtomicInteger();
            mockServer.createContext("/admin", ex -> {
                internalAdminHits.incrementAndGet();
                ex.sendResponseHeaders(200, -1);
                ex.close();
            });
            mockServer.createContext("/redirect", ex -> {
                ex.getRequestBody().readAllBytes();
                ex.getResponseHeaders().add("Location", "http://127.0.0.1:" + serverPort + "/admin");
                ex.sendResponseHeaders(302, -1);
                ex.close();
            });
            mockServer.createContext("/bad-request", ex -> {
                ex.getRequestBody().readAllBytes();
                ex.sendResponseHeaders(400, -1);
                ex.close();
            });

            EndpointRecord redirectEndpoint = endpointService.create(
                    "t_redir", "http://127.0.0.1:" + serverPort + "/redirect", null, 4, 5);
            EndpointRecord badReqEndpoint = endpointService.create(
                    "t_400", "http://127.0.0.1:" + serverPort + "/bad-request", null, 4, 5);

            UUID redirId = ingestionService.ingest(
                    redirectEndpoint.id(), "redir-1", "test.redir", "{\"ok\":1}".getBytes(StandardCharsets.UTF_8),
                    "application/json").delivery().id();
            UUID badReqId = ingestionService.ingest(
                    badReqEndpoint.id(), "bad-1", "test.bad", "{\"ok\":2}".getBytes(StandardCharsets.UTF_8),
                    "application/json").delivery().id();

            List<ClaimedDelivery> claimed = deliveryRepository.claimClosedBatch("worker-1", 10, 5, Duration.ofSeconds(10));
            assertThat(claimed).hasSize(2);
            for (ClaimedDelivery d : claimed) {
                outcomeRecorder.record(d, httpClient.send(d));
            }

            DeliveryRecord redir = deliveryRepository.findById(redirId).orElseThrow();
            assertThat(redir.status()).isEqualTo(DeliveryStatus.FAILED);
            assertThat(redir.lastHttpStatus()).isEqualTo(302);
            assertThat(redir.attemptCount()).isEqualTo(1);
            assertThat(internalAdminHits.get()).isZero();

            DeliveryRecord bad = deliveryRepository.findById(badReqId).orElseThrow();
            assertThat(bad.status()).isEqualTo(DeliveryStatus.FAILED);
            assertThat(bad.lastHttpStatus()).isEqualTo(400);
            assertThat(bad.attemptCount()).isEqualTo(1);
        }

        @Test
        void circuitBreakerStateIsSharedAcrossWorkersAndTransitionsOpenHalfOpenClosed() throws Exception {
            AtomicBoolean healthy = new AtomicBoolean(false);
            AtomicInteger serverHits = new AtomicInteger();

            mockServer.createContext("/flaky", ex -> {
                ex.getRequestBody().readAllBytes();
                serverHits.incrementAndGet();
                int code = healthy.get() ? 200 : 500;
                ex.sendResponseHeaders(code, -1);
                ex.close();
            });

            EndpointRecord endpoint = endpointService.create(
                    "t_cb", "http://127.0.0.1:" + serverPort + "/flaky", null, 5, 10);

            for (int i = 0; i < 6; i++) {
                ingestionService.ingest(
                        endpoint.id(), "cb-" + i, "cb.evt", "{\"seq\":1}".getBytes(StandardCharsets.UTF_8),
                        "application/json");
            }

            // Worker A claims 3 deliveries and all 3 fail with HTTP 500 -> trips circuit to OPEN
            List<ClaimedDelivery> firstThree = deliveryRepository.claimClosedBatch("worker-A", 3, 5, Duration.ofSeconds(10));
            assertThat(firstThree).hasSize(3);
            for (ClaimedDelivery d : firstThree) {
                outcomeRecorder.record(d, httpClient.send(d));
            }

            EndpointRecord opened = endpointRepository.findById(endpoint.id()).orElseThrow();
            assertThat(opened.circuitState()).isEqualTo(CircuitState.OPEN);
            assertThat(opened.consecutiveFailures()).isEqualTo(3);
            assertThat(opened.cooldownUntil()).isNotNull();

            // Worker B must see 0 claimable CLOSED deliveries and 0 probes while cooldown is active
            assertThat(deliveryRepository.claimClosedBatch("worker-B", 10, 5, Duration.ofSeconds(10))).isEmpty();
            assertThat(deliveryRepository.claimHalfOpenProbes("worker-B", 10, Duration.ofSeconds(10), Duration.ofSeconds(5)))
                    .isEmpty();

            // Wait for cooldown (400ms) -> only 1 HALF_OPEN probe is claimed across workers
            Thread.sleep(500);
            List<ClaimedDelivery> probeOne = deliveryRepository.claimHalfOpenProbes(
                    "worker-B", 10, Duration.ofSeconds(10), Duration.ofSeconds(5));
            assertThat(probeOne).hasSize(1);
            assertThat(probeOne.getFirst().halfOpenProbe()).isTrue();
            assertThat(endpointRepository.findById(endpoint.id()).orElseThrow().circuitState())
                    .isEqualTo(CircuitState.HALF_OPEN);

            // Second worker polling concurrently gets ZERO probes while probeOne is active
            assertThat(deliveryRepository.claimHalfOpenProbes("worker-A", 10, Duration.ofSeconds(10), Duration.ofSeconds(5)))
                    .isEmpty();

            // Probe 1 still returns 500 -> circuit immediately re-opens
            outcomeRecorder.record(probeOne.getFirst(), httpClient.send(probeOne.getFirst()));
            assertThat(endpointRepository.findById(endpoint.id()).orElseThrow().circuitState())
                    .isEqualTo(CircuitState.OPEN);

            // Endpoint recovers; after second cooldown, HALF_OPEN probe succeeds and closes circuit
            healthy.set(true);
            Thread.sleep(500);

            List<ClaimedDelivery> probeTwo = deliveryRepository.claimHalfOpenProbes(
                    "worker-A", 10, Duration.ofSeconds(10), Duration.ofSeconds(5));
            assertThat(probeTwo).hasSize(1);
            outcomeRecorder.record(probeTwo.getFirst(), httpClient.send(probeTwo.getFirst()));

            EndpointRecord closedAgain = endpointRepository.findById(endpoint.id()).orElseThrow();
            assertThat(closedAgain.circuitState()).isEqualTo(CircuitState.CLOSED);
            assertThat(closedAgain.consecutiveFailures()).isZero();
            assertThat(closedAgain.cooldownUntil()).isNull();

            // Remaining pending rows are now claimable in normal CLOSED batches and succeed
            Thread.sleep(80);
            List<ClaimedDelivery> remaining = deliveryRepository.claimClosedBatch("worker-B", 20, 5, Duration.ofSeconds(10));
            assertThat(remaining).isNotEmpty();
            for (ClaimedDelivery d : remaining) {
                outcomeRecorder.record(d, httpClient.send(d));
            }

            Integer deliveredCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM deliveries WHERE endpoint_id = ? AND status = 'DELIVERED'",
                    Integer.class, endpoint.id());
            assertThat(deliveredCount).isEqualTo(6);
        }
    }
}
