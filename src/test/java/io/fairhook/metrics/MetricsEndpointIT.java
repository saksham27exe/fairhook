package io.fairhook.metrics;

import com.sun.net.httpserver.HttpServer;
import io.fairhook.domain.DeliveryStatus;
import io.fairhook.domain.EndpointRecord;
import io.fairhook.repository.DeliveryRepository;
import io.fairhook.service.EndpointService;
import io.fairhook.service.EventIngestionService;
import io.fairhook.support.EmbeddedPostgresSupport;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@DirtiesContext // stop this context\'s background claimer/reaper before the next test class
@SpringBootTest(properties = {
        "fairhook.claimer.enabled=true",
        "fairhook.claimer.poll-interval=25ms",
        "fairhook.reaper.enabled=false",
        "fairhook.ssrf.block-private-networks=false"
})
@AutoConfigureMockMvc
@AutoConfigureMetrics
class MetricsEndpointIT {

    @DynamicPropertySource
    static void postgresProperties(DynamicPropertyRegistry registry) {
        EmbeddedPostgresSupport.registerProperties(registry);
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EndpointService endpointService;

    @Autowired
    private EventIngestionService ingestionService;

    @Autowired
    private DeliveryRepository deliveryRepository;

    private HttpServer mockServer;
    private int serverPort;

    @BeforeEach
    void setUp() throws IOException {
        EmbeddedPostgresSupport.truncateAll(jdbcTemplate);
        mockServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockServer.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        mockServer.createContext("/ok", ex -> {
            ex.getRequestBody().readAllBytes();
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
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
    void exposesActuatorHealthAndPrometheusMetrics() throws Exception {
        EndpointRecord endpoint = endpointService.create(
                "tenant_metrics", "http://127.0.0.1:" + serverPort + "/ok", null, 5, 3);
        UUID deliveryId = ingestionService.ingest(
                endpoint.id(), "m-1", "test.metrics", "{\"ok\":true}".getBytes(StandardCharsets.UTF_8),
                "application/json").delivery().id();

        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(deliveryRepository.findById(deliveryId).orElseThrow().status())
                        .isEqualTo(DeliveryStatus.DELIVERED));

        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("UP")));

        mockMvc.perform(get("/actuator/metrics/fairhook.events.ingested"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("fairhook.events.ingested")));

        mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("fairhook_events_ingested_total")))
                .andExpect(content().string(containsString("fairhook_delivery_attempts_total")))
                .andExpect(content().string(containsString("fairhook_dispatcher_inflight")));
    }
}
