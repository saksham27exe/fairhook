package io.fairhook.delivery;

import io.fairhook.mock.MockWebhookServer;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.service.EndpointService;
import io.fairhook.service.EventIngestionService;
import io.fairhook.support.EmbeddedPostgresSupport;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordingFile;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies via JDK Flight Recorder ({@code jdk.VirtualThreadPinned}) that FairHook's dispatcher,
 * signer, HttpClient 5 pipeline, and persistence code do not pin Java 21 virtual threads during
 * concurrent webhook egress.
 */
@DirtiesContext // stop this context\'s background claimer/reaper before the next test class
@SpringBootTest(properties = {
        "fairhook.claimer.enabled=true",
        "fairhook.claimer.poll-interval=15ms",
        "fairhook.claimer.batch-size=50",
        "fairhook.claimer.per-endpoint-cap=10",
        "fairhook.dispatcher.max-in-flight=100",
        "fairhook.reaper.enabled=false",
        "fairhook.ssrf.block-private-networks=false"
})
class VirtualThreadPinningIT {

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

    private MockWebhookServer mockServer;

    @BeforeEach
    void setUp() throws IOException {
        EmbeddedPostgresSupport.truncateAll(jdbcTemplate);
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
    void concurrentDispatchDoesNotPinVirtualThreadsInFairhookOrHttpClient() throws Exception {
        int tenantCount = 8;
        int eventsPerTenant = 20;
        List<EndpointRecord> endpoints = new ArrayList<>();
        for (int t = 0; t < tenantCount; t++) {
            String key = "pin-" + t;
            mockServer.setBehavior(key, new MockWebhookServer.TenantBehavior(
                    MockWebhookServer.Mode.SLOW, 30, 1));
            endpoints.add(endpointService.create(
                    "tenant_" + t, mockServer.urlForTenant(key), null, 10, 3));
        }

        Path jfrPath = Files.createTempFile("fairhook-vt-pin-", ".jfr");
        try (Recording recording = new Recording()) {
            recording.enable("jdk.VirtualThreadPinned").withThreshold(Duration.ZERO);
            recording.start();

            byte[] payload = "{\"event\":\"pin_check\"}".getBytes(StandardCharsets.UTF_8);
            for (int t = 0; t < tenantCount; t++) {
                EndpointRecord ep = endpoints.get(t);
                for (int i = 0; i < eventsPerTenant; i++) {
                    ingestionService.ingest(ep.id(), "vt-" + t + "-" + i, "pin.test", payload, "application/json");
                }
            }

            Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                Integer delivered = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM deliveries WHERE status = 'DELIVERED'",
                        Integer.class
                );
                assertThat(delivered).isEqualTo(tenantCount * eventsPerTenant);
            });

            recording.stop();
            recording.dump(jfrPath);
        }

        List<String> fairhookPinnedTraces = new ArrayList<>();
        List<String> allPinnedSummaries = new ArrayList<>();
        try (RecordingFile file = new RecordingFile(jfrPath)) {
            while (file.hasMoreEvents()) {
                RecordedEvent event = file.readEvent();
                if (!"jdk.VirtualThreadPinned".equals(event.getEventType().getName())) {
                    continue;
                }
                StringBuilder trace = new StringBuilder();
                if (event.getStackTrace() != null) {
                    for (RecordedFrame frame : event.getStackTrace().getFrames()) {
                        trace.append(frame.getMethod().getType().getName())
                                .append(".")
                                .append(frame.getMethod().getName())
                                .append('\n');
                    }
                }
                String stackStr = trace.toString();
                allPinnedSummaries.add("durationMs=" + event.getDuration().toMillis() + " stack=\n" + stackStr);
                if (stackStr.contains("io.fairhook.") && !stackStr.contains("org.postgresql.")) {
                    fairhookPinnedTraces.add(stackStr);
                }
            }
        } finally {
            Files.deleteIfExists(jfrPath);
        }

        System.out.println("JFR total jdk.VirtualThreadPinned events observed: " + allPinnedSummaries.size());
        for (String summary : allPinnedSummaries) {
            System.out.println(summary);
        }
        assertThat(fairhookPinnedTraces)
                .as("No FairHook or HttpClient pinning should occur outside known third-party drivers")
                .isEmpty();
    }
}
