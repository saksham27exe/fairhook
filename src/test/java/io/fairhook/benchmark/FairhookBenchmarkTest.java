package io.fairhook.benchmark;

import com.sun.net.httpserver.HttpServer;
import io.fairhook.FairhookApplication;
import io.fairhook.config.FairhookProperties;
import io.fairhook.delivery.ApacheWebhookHttpClient;
import io.fairhook.domain.CircuitState;
import io.fairhook.domain.ClaimedDelivery;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.mock.MockWebhookServer;
import io.fairhook.repository.EndpointRepository;
import io.fairhook.service.EndpointService;
import io.fairhook.service.EventIngestionService;
import io.fairhook.support.EmbeddedPostgresSupport;
import io.micrometer.core.instrument.MeterRegistry;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Repeatable local benchmark suite (excluded from default {@code mvn test}; run via
 * {@code .\mvnw.cmd test -Dgroups=benchmark}).
 */
@Tag("benchmark")
class FairhookBenchmarkTest {

    private static final Path REPORT_PATH = Path.of("target", "benchmark-results.txt");

    private MockWebhookServer mockServer;

    @BeforeEach
    void setUp() throws IOException {
        resetDatabase();
        mockServer = new MockWebhookServer(0);
        mockServer.start();
    }

    @AfterEach
    void tearDown() {
        if (mockServer != null) {
            mockServer.close();
        }
    }

    @Test
    void benchmark1NoisyNeighborIsolation() throws Exception {
        int healthyTenants = 8;
        int eventsPerHealthy = 30;
        int noisyCount = 40;

        // Configure MockWebhookServer endpoints:
        // Separate routes for naive baseline vs FairHook so per-endpoint stats are isolated
        mockServer.setBehavior("naive-t0", new MockWebhookServer.TenantBehavior(MockWebhookServer.Mode.TARPIT, 3_000, 1));
        mockServer.setBehavior("naive-t1", new MockWebhookServer.TenantBehavior(MockWebhookServer.Mode.HTTP_500, 0, 1));
        mockServer.setBehavior("fair-t0", new MockWebhookServer.TenantBehavior(MockWebhookServer.Mode.TARPIT, 3_000, 1));
        mockServer.setBehavior("fair-t1", new MockWebhookServer.TenantBehavior(MockWebhookServer.Mode.HTTP_500, 0, 1));
        for (int t = 2; t < 2 + healthyTenants; t++) {
            mockServer.setBehavior("naive-t" + t, new MockWebhookServer.TenantBehavior(MockWebhookServer.Mode.SLOW, 5, 1));
            mockServer.setBehavior("fair-t" + t, new MockWebhookServer.TenantBehavior(MockWebhookServer.Mode.SLOW, 5, 1));
        }

        // 1. Naive Shared Fixed-Pool FIFO Baseline (16 threads, no per-endpoint bulkhead, no circuit breaker)
        long[] naiveLatenciesMs = runNaiveFifoBaseline(healthyTenants, eventsPerHealthy, noisyCount);
        Percentiles naiveP = Percentiles.of(naiveLatenciesMs);

        // 2. FairHook Engine (Postgres fair claimer + per-endpoint bulkhead + DB circuit breaker + virtual threads)
        resetDatabase();
        long[] fairhookLatenciesMs;
        CircuitState t1FinalCircuit;
        int t0MaxConcurrent;
        try (ConfigurableApplicationContext ctx = startFairhookContext(
                "bench-hol-worker", 200, 50, 5, 10_000, 5_000, 5, 4_000)) {
            EndpointService endpointService = ctx.getBean(EndpointService.class);
            EventIngestionService ingestionService = ctx.getBean(EventIngestionService.class);
            EndpointRepository endpointRepo = ctx.getBean(EndpointRepository.class);
            JdbcTemplate jdbc = ctx.getBean(JdbcTemplate.class);

            EndpointRecord t0 = endpointService.create("t0", mockServer.urlForTenant("fair-t0"), null, 4, 2);
            EndpointRecord t1 = endpointService.create("t1", mockServer.urlForTenant("fair-t1"), null, 4, 2);
            List<EndpointRecord> healthyEps = new ArrayList<>();
            for (int t = 2; t < 2 + healthyTenants; t++) {
                healthyEps.add(endpointService.create("t" + t, mockServer.urlForTenant("fair-t" + t), null, 8, 3));
            }

            byte[] payload = "{\"bench\":\"hol\"}".getBytes(StandardCharsets.UTF_8);
            // Burst noisy tenants first so a naive FIFO queue would suffer severe Head-of-Line blocking
            for (int i = 0; i < noisyCount; i++) {
                ingestionService.ingest(t0.id(), "t0-" + i, "bench.tarpit", payload, "application/json");
                ingestionService.ingest(t1.id(), "t1-" + i, "bench.err", payload, "application/json");
            }
            for (int i = 0; i < eventsPerHealthy; i++) {
                for (int h = 0; h < healthyEps.size(); h++) {
                    ingestionService.ingest(
                            healthyEps.get(h).id(), "h-" + h + "-" + i, "bench.ok", payload, "application/json");
                }
            }

            int totalHealthy = healthyTenants * eventsPerHealthy;
            Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                Integer delivered = jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM deliveries d
                        JOIN endpoints e ON e.id = d.endpoint_id
                        WHERE e.tenant_id NOT IN ('t0', 't1') AND d.status = 'DELIVERED'
                        """,
                        Integer.class
                );
                assertThat(delivered).isEqualTo(totalHealthy);
            });

            List<Double> latList = jdbc.queryForList(
                    """
                    SELECT EXTRACT(EPOCH FROM (d.completed_at - d.created_at)) * 1000.0
                    FROM deliveries d
                    JOIN endpoints e ON e.id = d.endpoint_id
                    WHERE e.tenant_id NOT IN ('t0', 't1') AND d.status = 'DELIVERED'
                    """,
                    Double.class
            );
            fairhookLatenciesMs = latList.stream().mapToLong(d -> Math.max(1L, Math.round(d))).toArray();
            t1FinalCircuit = endpointRepo.findById(t1.id()).orElseThrow().circuitState();
            t0MaxConcurrent = mockServer.statsFor("fair-t0").maxConcurrentObserved();
        }

        Percentiles fairP = Percentiles.of(fairhookLatenciesMs);
        assertThat(t1FinalCircuit).isEqualTo(CircuitState.OPEN);
        assertThat(t0MaxConcurrent).isLessThanOrEqualTo(4);
        assertThat(fairP.p99()).isLessThan(naiveP.p99());

        appendReport(String.format(Locale.US,
                """
                === Benchmark 1: Noisy Neighbor / HoL Isolation (320 events: 40 tarpit + 40 HTTP-500 + 240 healthy) ===
                Naive Fixed-Pool FIFO (16 threads): p50=%d ms, p95=%d ms, p99=%d ms, max=%d ms
                FairHook (Postgres fair claim + bulkhead + CB): p50=%d ms, p95=%d ms, p99=%d ms, max=%d ms
                Tenant t1 circuit state: %s | Tenant t0 max concurrent observed: %d (cap=4)
                """,
                naiveP.p50(), naiveP.p95(), naiveP.p99(), naiveP.max(),
                fairP.p50(), fairP.p95(), fairP.p99(), fairP.max(),
                t1FinalCircuit, t0MaxConcurrent));
    }

    @Test
    void benchmark2VirtualThreadsVsFixedPoolSlowIo() throws Exception {
        int endpointCount = 20;
        int eventsPerEndpoint = 15; // 300 total slow events
        int totalEvents = endpointCount * eventsPerEndpoint;

        for (int i = 0; i < endpointCount; i++) {
            mockServer.setBehavior("slow-io-" + i,
                    new MockWebhookServer.TenantBehavior(MockWebhookServer.Mode.SLOW, 350, 1));
        }

        // 1. Fixed platform thread pool (20 threads) dispatching the 300 slow deliveries
        FairhookProperties fixedProps = new FairhookProperties();
        fixedProps.getSsrf().setBlockPrivateNetworks(false);
        fixedProps.getHttpClient().setMaxConnectionsTotal(512);
        fixedProps.getHttpClient().setMaxConnectionsPerRoute(256);

        ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
        threadBean.resetPeakThreadCount();

        long fixedStartNanos;
        long fixedElapsedMs;
        int fixedPeakThreads;
        try (ApacheWebhookHttpClient fixedHttp = new ApacheWebhookHttpClient(fixedProps, emptyProvider());
             ExecutorService fixedPool = Executors.newFixedThreadPool(20)) {
            CountDownLatch done = new CountDownLatch(totalEvents);
            fixedStartNanos = System.nanoTime();
            for (int i = 0; i < totalEvents; i++) {
                int epIdx = i % endpointCount;
                ClaimedDelivery sample = dummyDelivery(mockServer.urlForTenant("slow-io-" + epIdx));
                fixedPool.execute(() -> {
                    try {
                        fixedHttp.send(sample);
                    } finally {
                        done.countDown();
                    }
                });
            }
            assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
            fixedElapsedMs = (System.nanoTime() - fixedStartNanos) / 1_000_000L;
            fixedPeakThreads = threadBean.getPeakThreadCount();
        }
        double fixedThroughput = totalEvents / (fixedElapsedMs / 1000.0);

        // 2. FairHook Full Engine (Virtual Threads + Semaphore=200 + Postgres claim/commit)
        resetDatabase();
        threadBean.resetPeakThreadCount();
        long vtElapsedMs;
        int vtPeakThreads;
        long vtHeapDeltaKb;
        try (ConfigurableApplicationContext ctx = startFairhookContext(
                "bench-vt-worker", 200, 100, 15, 10_000, 5_000, 5, 4_000)) {
            EndpointService endpointService = ctx.getBean(EndpointService.class);
            EventIngestionService ingestionService = ctx.getBean(EventIngestionService.class);
            JdbcTemplate jdbc = ctx.getBean(JdbcTemplate.class);

            List<EndpointRecord> eps = new ArrayList<>();
            for (int i = 0; i < endpointCount; i++) {
                eps.add(endpointService.create("vt_" + i, mockServer.urlForTenant("slow-io-" + i), null, 20, 3));
            }
            byte[] payload = "{\"bench\":\"vt\"}".getBytes(StandardCharsets.UTF_8);

            System.gc();
            long heapBefore = usedHeapBytes();
            long vtStartNanos = System.nanoTime();
            for (int i = 0; i < totalEvents; i++) {
                EndpointRecord ep = eps.get(i % endpointCount);
                ingestionService.ingest(ep.id(), "vt-" + i, "bench.vt", payload, "application/json");
            }

            Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                Integer delivered = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM deliveries WHERE status = 'DELIVERED'",
                        Integer.class
                );
                assertThat(delivered).isEqualTo(totalEvents);
            });
            vtElapsedMs = (System.nanoTime() - vtStartNanos) / 1_000_000L;
            vtPeakThreads = threadBean.getPeakThreadCount();
            vtHeapDeltaKb = Math.max(0L, (usedHeapBytes() - heapBefore) / 1024L);
        }
        double vtThroughput = totalEvents / (vtElapsedMs / 1000.0);

        assertThat(vtThroughput).isGreaterThan(fixedThroughput);

        appendReport(String.format(Locale.US,
                """
                === Benchmark 2: Virtual Threads vs Fixed Platform Pool (300 slow 350ms deliveries across 20 endpoints) ===
                Fixed Pool (20 threads): elapsed=%d ms, throughput=%.1f req/s, peakJvmThreads=%d
                FairHook (Virtual Threads + Semaphore=200 + Postgres): elapsed=%d ms, throughput=%.1f req/s, peakJvmThreads=%d, heapDelta=%d KB
                Speedup: %.2fx
                """,
                fixedElapsedMs, fixedThroughput, fixedPeakThreads,
                vtElapsedMs, vtThroughput, vtPeakThreads, vtHeapDeltaKb,
                vtThroughput / fixedThroughput));
    }

    @Test
    void benchmark3MultiWorkerCrashAndPauseRecovery() throws Exception {
        HttpServer chaosServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        chaosServer.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        AtomicInteger splitHits = new AtomicInteger();
        CountDownLatch pauseEntered = new CountDownLatch(1);
        CountDownLatch releasePause = new CountDownLatch(1);

        chaosServer.createContext("/normal", ex -> {
            ex.getRequestBody().readAllBytes();
            try {
                Thread.sleep(25);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        chaosServer.createContext("/pause-one", ex -> {
            ex.getRequestBody().readAllBytes();
            if (splitHits.incrementAndGet() == 1) {
                pauseEntered.countDown();
                try {
                    releasePause.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        chaosServer.start();

        String jdbcUrl = EmbeddedPostgresSupport.jdbcUrl();
        ConfigurableApplicationContext w1 = null;
        ConfigurableApplicationContext w2 = null;
        try {
            w1 = startFairhookWithUrl("chaos-bench-w1", jdbcUrl, true, false, 350, 120);
            EndpointService endpointService = w1.getBean(EndpointService.class);
            EventIngestionService ingestion = w1.getBean(EventIngestionService.class);
            JdbcTemplate jdbc = w1.getBean(JdbcTemplate.class);

            EndpointRecord pauseEp = endpointService.create(
                    "pause_ep", "http://127.0.0.1:" + chaosServer.getAddress().getPort() + "/pause-one",
                    null, 2, 6);
            List<EndpointRecord> normalEps = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                normalEps.add(endpointService.create(
                        "norm_" + i, "http://127.0.0.1:" + chaosServer.getAddress().getPort() + "/normal",
                        null, 6, 6));
            }

            byte[] payload = "{\"chaos\":1}".getBytes(StandardCharsets.UTF_8);
            // Send 1 event to pause_ep first so w1 enters pause-one and stalls past lease TTL
            ingestion.ingest(pauseEp.id(), "pause-0", "chaos.pause", payload, "application/json");
            assertThat(pauseEntered.await(5, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(450);

            // Start worker-2 with reaper enabled and ingest 99 more events across both workers
            w2 = startFairhookWithUrl("chaos-bench-w2", jdbcUrl, true, true, 1_500, 120);
            EventIngestionService w2Ingest = w2.getBean(EventIngestionService.class);
            long recoveryStartNanos = System.nanoTime();

            for (int i = 1; i < 100; i++) {
                w2Ingest.ingest(normalEps.get(i % normalEps.size()).id(),
                        "norm-" + i, "chaos.norm", payload, "application/json");
            }

            // Release stalled w1 call and then simulate killing w1 while w2 finishes recovery
            Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                Integer delivered = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM deliveries WHERE status = 'DELIVERED'",
                        Integer.class
                );
                assertThat(delivered).isGreaterThanOrEqualTo(30);
            });
            releasePause.countDown();
            final ConfigurableApplicationContext stalledWorker1 = w1;
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(stalledWorker1.getBean(MeterRegistry.class)
                            .counter("fairhook.fenced.commits.rejected").count()).isGreaterThanOrEqualTo(1.0));

            double rejectedStale = stalledWorker1.getBean(MeterRegistry.class)
                    .counter("fairhook.fenced.commits.rejected").count();
            stalledWorker1.close();
            w1 = null;

            JdbcTemplate w2Jdbc = w2.getBean(JdbcTemplate.class);
            Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                Integer delivered = w2Jdbc.queryForObject(
                        "SELECT COUNT(*) FROM deliveries WHERE status = 'DELIVERED'",
                        Integer.class
                );
                assertThat(delivered).isEqualTo(100);
            });
            long recoveryElapsedMs = (System.nanoTime() - recoveryStartNanos) / 1_000_000L;
            double leasesReclaimed = w2.getBean(MeterRegistry.class)
                    .counter("fairhook.leases.reclaimed").count();

            assertThat(rejectedStale).isGreaterThanOrEqualTo(1.0);
            assertThat(leasesReclaimed).isGreaterThanOrEqualTo(1.0);

            appendReport(String.format(Locale.US,
                    """
                    === Benchmark 3: Multi-Worker Pause & Crash Recovery (100 events, 2 workers) ===
                    Total events=100, Delivered=100, Lost=0
                    Leases reclaimed=%.0f, Fenced stale commits rejected=%.0f, Burst recovery elapsed=%d ms
                    """,
                    leasesReclaimed, rejectedStale, recoveryElapsedMs));
        } finally {
            releasePause.countDown();
            if (w1 != null) {
                w1.close();
            }
            if (w2 != null) {
                w2.close();
            }
            chaosServer.stop(0);
        }
    }

    private long[] runNaiveFifoBaseline(int healthyTenants, int eventsPerHealthy, int noisyCount) throws Exception {
        FairhookProperties props = new FairhookProperties();
        props.getSsrf().setBlockPrivateNetworks(false);
        props.getHttpClient().setRequestTimeout(Duration.ofSeconds(5));
        int totalHealthy = healthyTenants * eventsPerHealthy;
        List<Long> healthyLatencies = Collections.synchronizedList(new ArrayList<>(totalHealthy));
        CountDownLatch allDone = new CountDownLatch(noisyCount * 2 + totalHealthy);

        try (ApacheWebhookHttpClient client = new ApacheWebhookHttpClient(props, emptyProvider());
             ExecutorService naivePool = Executors.newFixedThreadPool(16)) {
            long submitTimeNanos = System.nanoTime();
            for (int i = 0; i < noisyCount; i++) {
                ClaimedDelivery d0 = dummyDelivery(mockServer.urlForTenant("naive-t0"));
                ClaimedDelivery d1 = dummyDelivery(mockServer.urlForTenant("naive-t1"));
                naivePool.execute(() -> {
                    try {
                        client.send(d0);
                    } finally {
                        allDone.countDown();
                    }
                });
                naivePool.execute(() -> {
                    try {
                        client.send(d1);
                    } finally {
                        allDone.countDown();
                    }
                });
            }
            for (int i = 0; i < eventsPerHealthy; i++) {
                for (int t = 2; t < 2 + healthyTenants; t++) {
                    ClaimedDelivery dh = dummyDelivery(mockServer.urlForTenant("naive-t" + t));
                    naivePool.execute(() -> {
                        try {
                            client.send(dh);
                            healthyLatencies.add(Math.max(1L, (System.nanoTime() - submitTimeNanos) / 1_000_000L));
                        } finally {
                            allDone.countDown();
                        }
                    });
                }
            }
            assertThat(allDone.await(45, TimeUnit.SECONDS)).isTrue();
        }
        return healthyLatencies.stream().mapToLong(Long::longValue).toArray();
    }

    private static void resetDatabase() {
        String jdbcUrl = EmbeddedPostgresSupport.jdbcUrl();
        try (ConfigurableApplicationContext migrator = startFairhookWithUrl(
                "bench-migrator", jdbcUrl, false, false, 30_000, 5_000)) {
            EmbeddedPostgresSupport.truncateAll(migrator.getBean(JdbcTemplate.class));
        }
    }

    private static ConfigurableApplicationContext startFairhookContext(
            String workerId,
            int maxInFlight,
            int batchSize,
            int perEndpointCap,
            long leaseMillis,
            long reaperMillis,
            int cbThreshold,
            long httpTimeoutMs
    ) {
        return new SpringApplicationBuilder(FairhookApplication.class)
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + EmbeddedPostgresSupport.jdbcUrl(),
                        "--spring.datasource.username=postgres",
                        "--spring.datasource.password=postgres",
                        "--fairhook.worker-id=" + workerId,
                        "--fairhook.claimer.enabled=true",
                        "--fairhook.claimer.poll-interval=15ms",
                        "--fairhook.claimer.batch-size=" + batchSize,
                        "--fairhook.claimer.per-endpoint-cap=" + perEndpointCap,
                        "--fairhook.claimer.lease-duration=" + leaseMillis + "ms",
                        "--fairhook.dispatcher.max-in-flight=" + maxInFlight,
                        "--fairhook.reaper.enabled=true",
                        "--fairhook.reaper.interval=" + reaperMillis + "ms",
                        "--fairhook.circuit-breaker.failure-threshold=" + cbThreshold,
                        "--fairhook.http-client.connect-timeout=1s",
                        "--fairhook.http-client.request-timeout=" + httpTimeoutMs + "ms",
                        "--fairhook.http-client.max-connections-total=512",
                        "--fairhook.http-client.max-connections-per-route=256",
                        "--fairhook.ssrf.block-private-networks=false"
                );
    }

    private static ConfigurableApplicationContext startFairhookWithUrl(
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
                        "--fairhook.claimer.poll-interval=15ms",
                        "--fairhook.claimer.batch-size=25",
                        "--fairhook.claimer.per-endpoint-cap=5",
                        "--fairhook.claimer.lease-duration=" + leaseMillis + "ms",
                        "--fairhook.dispatcher.max-in-flight=100",
                        "--fairhook.reaper.enabled=" + reaperEnabled,
                        "--fairhook.reaper.interval=" + reaperMillis + "ms",
                        "--fairhook.http-client.connect-timeout=1s",
                        "--fairhook.http-client.request-timeout=5s",
                        "--fairhook.ssrf.block-private-networks=false"
                );
    }

    private static ClaimedDelivery dummyDelivery(String url) {
        return new ClaimedDelivery(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "bench",
                url,
                "whsec_0123456789abcdef0123456789abcdef",
                10,
                3,
                "k-" + UUID.randomUUID(),
                "bench.evt",
                "{\"ok\":true}".getBytes(StandardCharsets.UTF_8),
                "application/json",
                0,
                1L,
                Instant.now().plusSeconds(30),
                false
        );
    }

    private static long usedHeapBytes() {
        Runtime rt = Runtime.getRuntime();
        return rt.totalMemory() - rt.freeMemory();
    }

    private static void appendReport(String text) throws IOException {
        System.out.println(text);
        Files.createDirectories(REPORT_PATH.getParent());
        Files.writeString(
                REPORT_PATH,
                text + System.lineSeparator(),
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
        );
    }

    private static <T> ObjectProvider<T> emptyProvider() {
        return new ObjectProvider<>() {
            @Override
            public T getObject() {
                return null;
            }

            @Override
            public T getObject(Object... args) {
                return null;
            }

            @Override
            public T getIfAvailable() {
                return null;
            }

            @Override
            public T getIfUnique() {
                return null;
            }

            @Override
            public Iterator<T> iterator() {
                return Stream.<T>empty().iterator();
            }

            @Override
            public Stream<T> stream() {
                return Stream.empty();
            }
        };
    }

    private record Percentiles(long p50, long p95, long p99, long max) {
        static Percentiles of(long[] raw) {
            long[] sorted = Arrays.copyOf(raw, raw.length);
            Arrays.sort(sorted);
            return new Percentiles(
                    pct(sorted, 0.50),
                    pct(sorted, 0.95),
                    pct(sorted, 0.99),
                    sorted[sorted.length - 1]
            );
        }

        private static long pct(long[] sorted, double p) {
            int idx = Math.min(sorted.length - 1, Math.max(0, (int) Math.ceil(p * sorted.length) - 1));
            return sorted[idx];
        }
    }
}
