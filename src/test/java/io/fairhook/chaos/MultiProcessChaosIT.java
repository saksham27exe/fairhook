package io.fairhook.chaos;

import com.sun.net.httpserver.HttpServer;
import io.fairhook.FairhookApplication;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.service.EndpointService;
import io.fairhook.service.EventIngestionService;
import io.fairhook.support.EmbeddedPostgresSupport;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Chaos tests with real, separate worker JVMs (not Spring contexts in one JVM) sharing one PostgreSQL.
 * <ul>
 *   <li>A worker is hard-killed mid-burst: nothing is lost, its leases are reclaimed by the survivor, and
 *       requests it had already sent are re-sent with the same {@code X-Webhook-Id} (at-least-once).</li>
 *   <li>A worker is frozen with SIGSTOP past its lease (a long GC pause / VM stall), then resumed: its
 *       late commits are rejected by the fence token and never overwrite the survivor's result.</li>
 * </ul>
 * Worker logs are written to {@code target/chaos-processes/}.
 */
class MultiProcessChaosIT {

    private static final int RESPONSE_DELAY_MS = 1_000;
    private static final String LEASE = "2500ms";

    private final List<Process> workers = new ArrayList<>();
    private final Map<String, AtomicInteger> receivedById = new ConcurrentHashMap<>();
    private ConfigurableApplicationContext control;
    private HttpServer customer;

    @BeforeEach
    void setUp() throws IOException {
        // Control context: runs Flyway, creates endpoints and ingests events. Claimer and reaper are off.
        control = new SpringApplicationBuilder(FairhookApplication.class)
                .web(WebApplicationType.NONE)
                .run(commonArgs("control", false, false, 32).toArray(String[]::new));
        EmbeddedPostgresSupport.truncateAll(control.getBean(JdbcTemplate.class));

        // The "customer": counts every request per X-Webhook-Id at arrival, then answers 200 after a delay.
        customer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        customer.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        customer.createContext("/hook", ex -> {
            String id = ex.getRequestHeaders().getFirst("X-Webhook-Id");
            receivedById.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
            ex.getRequestBody().readAllBytes();
            try {
                Thread.sleep(RESPONSE_DELAY_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        customer.start();
    }

    @AfterEach
    void tearDown() {
        for (Process p : workers) {
            p.destroyForcibly(); // SIGKILL also ends a SIGSTOPped process
        }
        if (customer != null) {
            customer.stop(0);
        }
        if (control != null) {
            control.close();
        }
    }

    @Test
    void hardKilledWorkerLosesNothingAndItsInFlightRequestsAreRedeliveredWithSameId() throws Exception {
        Process victim = startWorker("proc-victim", 32);
        Process survivor = startWorker("proc-survivor", 32);
        int total = seedEvents("kill", 48); // both workers are up, so the burst is shared between them
        JdbcTemplate jdbc = control.getBean(JdbcTemplate.class);

        // Kill only once the customer has actually received a request the victim still holds a lease on,
        // i.e. the victim dies between "request sent" and "result committed".
        Awaitility.await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(20)).until(() ->
                jdbc.queryForList("SELECT id::text FROM deliveries WHERE status = 'IN_FLIGHT' AND claimed_by = 'proc-victim'",
                        String.class).stream().anyMatch(receivedById::containsKey));
        victim.destroyForcibly(); // kill -9 / TerminateProcess: no shutdown hooks, leases left dangling
        assertThat(victim.waitFor(10, TimeUnit.SECONDS)).isTrue();

        Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(250)).untilAsserted(() ->
                assertThat(count(jdbc, "SELECT COUNT(*) FROM deliveries WHERE status = 'DELIVERED'")).isEqualTo(total));

        assertThat(survivor.isAlive()).isTrue();
        assertThat(count(jdbc, "SELECT COUNT(*) FROM delivery_attempts WHERE outcome = 'LEASE_EXPIRED'"))
                .as("the survivor's reaper reclaimed the dead worker's leases").isPositive();
        assertThat(receivedById).as("every event reached the customer").hasSize(total);
        assertThat(receivedById.values().stream().filter(c -> c.get() > 1).count())
                .as("requests the dead worker had already sent were re-sent, with the same X-Webhook-Id")
                .isPositive();
    }

    @Test
    @DisabledOnOs(value = OS.WINDOWS, disabledReason = "freezing a process uses SIGSTOP/SIGCONT")
    void frozenWorkerResumedAfterLeaseExpiryHasItsLateCommitsRejected() throws Exception {
        // Only 4 dispatch permits: once all 4 are waiting on the customer's 1 s reply, the claimer has no
        // permits and stops polling, so the process is frozen outside any database transaction.
        Process frozen = startWorker("proc-frozen", 4);
        JdbcTemplate jdbc = control.getBean(JdbcTemplate.class);
        int total = seedEvents("freeze", 24);

        Awaitility.await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(20)).until(() ->
                count(jdbc, "SELECT COUNT(*) FROM deliveries WHERE status = 'IN_FLIGHT' AND claimed_by = 'proc-frozen'") == 4);
        signal("STOP", frozen);
        int stranded = count(jdbc,
                "SELECT COUNT(*) FROM deliveries WHERE status = 'IN_FLIGHT' AND claimed_by = 'proc-frozen'");
        assertThat(stranded).isPositive();

        // The healthy worker starts while the other is frozen, reaps the expired leases and delivers everything.
        startWorker("proc-healthy", 32);
        Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(250)).untilAsserted(() ->
                assertThat(count(jdbc, "SELECT COUNT(*) FROM deliveries WHERE status = 'DELIVERED'")).isEqualTo(total));

        // Wake the frozen worker: it finishes its old requests and tries to commit with stale fence tokens.
        signal("CONT", frozen);
        Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(count(jdbc, "SELECT COUNT(*) FROM delivery_attempts WHERE outcome = 'STALE_FENCE_REJECTED'"))
                        .isEqualTo(stranded));

        assertThat(count(jdbc, "SELECT COUNT(*) FROM deliveries WHERE status = 'DELIVERED'"))
                .as("stale commits never overwrote a delivered row").isEqualTo(total);
        assertThat(receivedById).hasSize(total);
    }

    // ---------------------------------------------------------------------------------------------

    private int seedEvents(String prefix, int events) {
        EndpointService endpoints = control.getBean(EndpointService.class);
        EventIngestionService ingestion = control.getBean(EventIngestionService.class);
        String url = "http://127.0.0.1:" + customer.getAddress().getPort() + "/hook";
        List<EndpointRecord> eps = new ArrayList<>();
        for (int t = 0; t < 4; t++) {
            eps.add(endpoints.create(prefix + "_tenant_" + t, url, null, 4, 8));
        }
        for (int i = 0; i < events; i++) {
            ingestion.ingest(eps.get(i % eps.size()).id(), prefix + "-" + i, "chaos.evt",
                    "{\"n\":1}".getBytes(StandardCharsets.UTF_8), "application/json");
        }
        return events;
    }

    private Process startWorker(String workerId, int maxInFlight) throws IOException {
        Path dir = Path.of("target", "chaos-processes");
        Files.createDirectories(dir);
        Path log = dir.resolve(workerId + ".log");
        Files.deleteIfExists(log);

        // An @argfile keeps the (long) classpath off the command line, which Windows limits to 32K chars.
        List<String> jvmArgs = new ArrayList<>(List.of(
                "-Xmx256m", "-cp", testClasspath(), FairhookApplication.class.getName()));
        jvmArgs.addAll(commonArgs(workerId, true, true, maxInFlight));
        Path argFile = dir.resolve(workerId + ".args");
        Files.write(argFile, jvmArgs.stream().map(MultiProcessChaosIT::quoteArg).toList());

        String java = ProcessHandle.current().info().command().orElse("java");
        Process p = new ProcessBuilder(java, "@" + argFile.toAbsolutePath())
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        workers.add(p);

        Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200)).until(() -> {
            if (!p.isAlive()) {
                throw new IllegalStateException(workerId + " exited early, see " + log.toAbsolutePath());
            }
            return Files.exists(log) && Files.readString(log).contains("Started FairhookApplication");
        });
        return p;
    }

    private static List<String> commonArgs(String workerId, boolean claimer, boolean reaper, int maxInFlight) {
        return List.of(
                "--spring.datasource.url=" + EmbeddedPostgresSupport.jdbcUrl(),
                "--spring.datasource.username=postgres",
                "--spring.datasource.password=postgres",
                "--server.port=0", // workers run as real web apps; the control context is built with web NONE
                "--fairhook.worker-id=" + workerId,
                "--fairhook.claimer.enabled=" + claimer,
                "--fairhook.claimer.poll-interval=50ms",
                "--fairhook.claimer.batch-size=10",
                "--fairhook.claimer.per-endpoint-cap=4",
                "--fairhook.claimer.lease-duration=" + LEASE,
                "--fairhook.dispatcher.max-in-flight=" + maxInFlight,
                "--fairhook.reaper.enabled=" + reaper,
                "--fairhook.reaper.interval=250ms",
                "--fairhook.http-client.connect-timeout=1s",
                "--fairhook.http-client.request-timeout=30s",
                "--fairhook.ssrf.block-private-networks=false"
        );
    }

    private static String testClasspath() {
        // Surefire may put a manifest-only jar on java.class.path; it exposes the real one separately.
        String cp = System.getProperty("surefire.test.class.path");
        return cp != null && !cp.isBlank() ? cp : System.getProperty("java.class.path");
    }

    private static String quoteArg(String arg) {
        return "\"" + arg.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }


    private static void signal(String sig, Process p) throws Exception {
        Process kill = new ProcessBuilder("kill", "-" + sig, Long.toString(p.pid())).inheritIO().start();
        assertThat(kill.waitFor(10, TimeUnit.SECONDS)).isTrue();
        assertThat(kill.exitValue()).isZero();
    }

    private static int count(JdbcTemplate jdbc, String sql) {
        Integer n = jdbc.queryForObject(sql, Integer.class);
        return n == null ? 0 : n;
    }
}
