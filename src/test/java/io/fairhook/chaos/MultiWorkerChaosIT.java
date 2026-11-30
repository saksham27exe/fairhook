package io.fairhook.chaos;

import com.sun.net.httpserver.HttpServer;
import io.fairhook.FairhookApplication;
import io.fairhook.domain.AttemptOutcome;
import io.fairhook.domain.DeliveryRecord;
import io.fairhook.domain.DeliveryStatus;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.mock.MockWebhookServer;
import io.fairhook.repository.DeliveryAttemptRepository;
import io.fairhook.repository.DeliveryRepository;
import io.fairhook.service.EndpointService;
import io.fairhook.support.EmbeddedPostgresSupport;
import io.micrometer.core.instrument.MeterRegistry;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Multi-worker chaos integration tests running two independent Spring Boot worker contexts against
 * a single shared PostgreSQL database.
 */
class MultiWorkerChaosIT {

    private ConfigurableApplicationContext worker1;
    private ConfigurableApplicationContext worker2;
    private MockWebhookServer mockServer;

    @BeforeEach
    void resetDb() throws IOException {
        String jdbcUrl = EmbeddedPostgresSupport.jdbcUrl();
        try (ConfigurableApplicationContext migrator = startWorker("migrator", jdbcUrl, false, false, 30_000, 5_000)) {
            JdbcTemplate jdbc = migrator.getBean(JdbcTemplate.class);
            EmbeddedPostgresSupport.truncateAll(jdbc);
        }
        mockServer = new MockWebhookServer(0);
        mockServer.start();
    }

    @AfterEach
    void cleanUp() {
        closeQuietly(worker1);
        closeQuietly(worker2);
        if (mockServer != null) {
            mockServer.close();
        }
    }

    @Test
    void crashOfOneWorkerMidBurstRecoversAllLeasesViaSecondWorkerWithZeroLoss() {
        String jdbcUrl = EmbeddedPostgresSupport.jdbcUrl();
        worker1 = startWorker("worker-1", jdbcUrl, true, true, 600, 200);
        worker2 = startWorker("worker-2", jdbcUrl, true, true, 600, 200);

        EndpointService endpointService = worker2.getBean(EndpointService.class);
        JdbcTemplate jdbc = worker2.getBean(JdbcTemplate.class);

        List<EndpointRecord> endpoints = new ArrayList<>();
        for (int t = 0; t < 4; t++) {
            String key = "chaos-" + t;
            mockServer.setBehavior(key, new MockWebhookServer.TenantBehavior(
                    MockWebhookServer.Mode.SLOW, t == 0 ? 250 : 15, 1));
            endpoints.add(endpointService.create(
                    "chaos_tenant_" + t, mockServer.urlForTenant(key), null, 4, 8));
        }

        int totalEvents = 60;
        byte[] payload = "{\"chaos\":true}".getBytes(StandardCharsets.UTF_8);
        var ingestion = worker2.getBean(io.fairhook.service.EventIngestionService.class);
        for (int i = 0; i < totalEvents; i++) {
            EndpointRecord ep = endpoints.get(i % endpoints.size());
            ingestion.ingest(ep.id(), "crash-evt-" + i, "chaos.crash", payload, "application/json");
        }

        // Wait until some deliveries are already in flight/delivered, then forcibly stop worker-1 mid-burst
        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            Integer started = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM deliveries WHERE status <> 'PENDING'",
                    Integer.class
            );
            assertThat(started).isGreaterThan(4);
        });

        worker1.close();
        worker1 = null;

        // Surviving worker-2 must reclaim any expired leases and deliver 100% of events
        Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            Integer delivered = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM deliveries WHERE status = 'DELIVERED'",
                    Integer.class
            );
            assertThat(delivered).isEqualTo(totalEvents);
        });
    }

    @Test
    void slowPausedWorkerHasStaleCommitRejectedWhileSecondWorkerDelivers() throws Exception {
        HttpServer splitBrainServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        splitBrainServer.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        AtomicInteger callSeq = new AtomicInteger();
        CountDownLatch worker1InFlight = new CountDownLatch(1);
        CountDownLatch allowWorker1Return = new CountDownLatch(1);

        splitBrainServer.createContext("/split", ex -> {
            ex.getRequestBody().readAllBytes();
            int seq = callSeq.incrementAndGet();
            if (seq == 1) {
                worker1InFlight.countDown();
                try {
                    allowWorker1Return.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        splitBrainServer.start();

        try {
            String jdbcUrl = EmbeddedPostgresSupport.jdbcUrl();
            worker1 = startWorker("paused-worker-1", jdbcUrl, true, false, 350, 100);

            EndpointService endpointService = worker1.getBean(EndpointService.class);
            var ingestion = worker1.getBean(io.fairhook.service.EventIngestionService.class);
            DeliveryRepository deliveryRepo = worker1.getBean(DeliveryRepository.class);
            DeliveryAttemptRepository attemptRepo = worker1.getBean(DeliveryAttemptRepository.class);

            EndpointRecord ep = endpointService.create(
                    "split_tenant",
                    "http://127.0.0.1:" + splitBrainServer.getAddress().getPort() + "/split",
                    null, 2, 5
            );
            UUID deliveryId = ingestion.ingest(
                    ep.id(), "split-1", "split.test", "{\"ok\":1}".getBytes(StandardCharsets.UTF_8),
                    "application/json").delivery().id();

            assertThat(worker1InFlight.await(5, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(450); // ensure worker-1's 350ms lease has expired before worker-2 reaps

            worker2 = startWorker("healthy-worker-2", jdbcUrl, true, true, 2_000, 100);

            Awaitility.await().atMost(Duration.ofSeconds(8)).untilAsserted(() ->
                    assertThat(deliveryRepo.findById(deliveryId).orElseThrow().status())
                            .isEqualTo(DeliveryStatus.DELIVERED));

            // Now wake the "paused" worker-1 so it tries to commit with its stale fence_token
            allowWorker1Return.countDown();

            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(attemptRepo.findByDeliveryId(deliveryId))
                        .extracting(a -> a.outcome())
                        .containsExactly(
                                AttemptOutcome.LEASE_EXPIRED,
                                AttemptOutcome.DELIVERED,
                                AttemptOutcome.STALE_FENCE_REJECTED
                        );
            });

            MeterRegistry w1Registry = worker1.getBean(MeterRegistry.class);
            assertThat(w1Registry.counter("fairhook.fenced.commits.rejected").count()).isEqualTo(1.0);
        } finally {
            allowWorker1Return.countDown();
            splitBrainServer.stop(0);
        }
    }

    private static ConfigurableApplicationContext startWorker(
            String workerId,
            String jdbcUrl,
            boolean claimerEnabled,
            boolean reaperEnabled,
            long leaseMillis,
            long reaperMillis
    ) {
        return new SpringApplicationBuilder(FairhookApplication.class)
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=postgres",
                        "--spring.datasource.password=postgres",
                        "--fairhook.worker-id=" + workerId,
                        "--fairhook.claimer.enabled=" + claimerEnabled,
                        "--fairhook.claimer.poll-interval=25ms",
                        "--fairhook.claimer.batch-size=10",
                        "--fairhook.claimer.per-endpoint-cap=3",
                        "--fairhook.claimer.lease-duration=" + leaseMillis + "ms",
                        "--fairhook.dispatcher.max-in-flight=32",
                        "--fairhook.reaper.enabled=" + reaperEnabled,
                        "--fairhook.reaper.interval=" + reaperMillis + "ms",
                        "--fairhook.http-client.connect-timeout=1s",
                        "--fairhook.http-client.request-timeout=4s",
                        "--fairhook.ssrf.block-private-networks=false"
                );
    }

    private static void closeQuietly(ConfigurableApplicationContext ctx) {
        if (ctx != null) {
            ctx.close();
        }
    }
}
