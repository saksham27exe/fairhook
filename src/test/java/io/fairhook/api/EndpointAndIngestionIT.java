package io.fairhook.api;

import io.fairhook.repository.DeliveryRepository;
import io.fairhook.support.EmbeddedPostgresSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@DirtiesContext // stop this context\'s background claimer/reaper before the next test class
@SpringBootTest(properties = {
        "fairhook.claimer.enabled=false",
        "fairhook.reaper.enabled=false"
})
@AutoConfigureMockMvc
class EndpointAndIngestionIT {

    @DynamicPropertySource
    static void postgresProperties(DynamicPropertyRegistry registry) {
        EmbeddedPostgresSupport.registerProperties(registry);
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private DeliveryRepository deliveryRepository;

    @BeforeEach
    void cleanDb() {
        EmbeddedPostgresSupport.truncateAll(jdbcTemplate);
    }

    @Test
    void createListAndUpdateEndpoint() throws Exception {
        MvcResult createResult = mockMvc.perform(post("/endpoints")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "tenantId": "merchant_1",
                                  "url": "https://example.com/webhooks",
                                  "maxInFlight": 12,
                                  "maxAttempts": 6
                                }
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.tenantId").value("merchant_1"))
                .andExpect(jsonPath("$.signingSecret").isNotEmpty())
                .andExpect(jsonPath("$.maxInFlight").value(12))
                .andExpect(jsonPath("$.maxAttempts").value(6))
                .andExpect(jsonPath("$.circuitState").value("CLOSED"))
                .andReturn();

        JsonNode created = objectMapper.readTree(createResult.getResponse().getContentAsString());
        String endpointId = created.get("id").asString();

        mockMvc.perform(get("/endpoints/{id}", endpointId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.signingSecret").doesNotExist())
                .andExpect(jsonPath("$.signingSecretHint").isNotEmpty());

        mockMvc.perform(patch("/endpoints/{id}", endpointId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"status": "DISABLED", "maxInFlight": 4}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DISABLED"))
                .andExpect(jsonPath("$.maxInFlight").value(4));
    }

    @Test
    void ingestEventIsIdempotentStoresExactBytesAndInspectsDelivery() throws Exception {
        UUID endpointId = createActiveEndpoint("merchant_idem", "https://example.com/hook");
        String exactPayload = "{ \"b\" : 2 , \"a\" : \"hello\" }";
        String body = """
                {
                  "endpointId": "%s",
                  "idempotencyKey": "idem-key-001",
                  "eventType": "invoice.paid",
                  "payload": %s
                }
                """.formatted(endpointId, exactPayload);

        MvcResult first = mockMvc.perform(post("/events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.deduplicated").value(false))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andReturn();

        UUID deliveryId = UUID.fromString(
                objectMapper.readTree(first.getResponse().getContentAsString()).get("deliveryId").asString());

        // Duplicate request returns same deliveryId and deduplicated=true
        mockMvc.perform(post("/events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.deliveryId").value(deliveryId.toString()))
                .andExpect(jsonPath("$.deduplicated").value(true));

        var stored = deliveryRepository.findById(deliveryId).orElseThrow();
        assertThat(new String(stored.payload(), StandardCharsets.UTF_8)).isEqualTo(exactPayload);

        mockMvc.perform(get("/deliveries/{id}", deliveryId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(deliveryId.toString()))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.payloadBytes").value(exactPayload.getBytes(StandardCharsets.UTF_8).length));
    }

    @Test
    void concurrentDuplicateEventsProduceExactlyOneRow() throws Exception {
        UUID endpointId = createActiveEndpoint("merchant_race", "https://example.com/race");
        String body = """
                {
                  "endpointId": "%s",
                  "idempotencyKey": "race-key-999",
                  "eventType": "payout.created",
                  "payload": {"amount": 4200}
                }
                """.formatted(endpointId);

        int threads = 16;
        List<UUID> ids = new ArrayList<>();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<UUID>> tasks = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                tasks.add(() -> {
                    MvcResult res = mockMvc.perform(post("/events")
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content(body))
                            .andExpect(status().isAccepted())
                            .andReturn();
                    return UUID.fromString(objectMapper.readTree(res.getResponse().getContentAsString())
                            .get("deliveryId").asString());
                });
            }
            for (Future<UUID> future : pool.invokeAll(tasks)) {
                ids.add(future.get());
            }
        }

        assertThat(ids).hasSize(threads);
        assertThat(ids.stream().distinct().count()).isEqualTo(1);
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM deliveries WHERE endpoint_id = ?",
                Integer.class,
                endpointId
        );
        assertThat(count).isEqualTo(1);
    }

    @Test
    void rejectsOversizedPayloadAndDisabledOrUnknownEndpoint() throws Exception {
        UUID endpointId = createActiveEndpoint("merchant_err", "https://example.com/err");

        String hugeBlob = "a".repeat(270_000);
        String oversizedBody = """
                {
                  "endpointId": "%s",
                  "idempotencyKey": "oversized-1",
                  "eventType": "test.oversized",
                  "payload": {"data": "%s"}
                }
                """.formatted(endpointId, hugeBlob);

        mockMvc.perform(post("/events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(oversizedBody))
                .andExpect(status().isContentTooLarge())
                .andExpect(jsonPath("$.error").value("PAYLOAD_TOO_LARGE"));

        mockMvc.perform(patch("/endpoints/{id}", endpointId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"status\": \"DISABLED\"}"))
                .andExpect(status().isOk());

        mockMvc.perform(post("/events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "endpointId": "%s",
                                  "idempotencyKey": "disabled-1",
                                  "eventType": "test.disabled",
                                  "payload": {"ok": true}
                                }
                                """.formatted(endpointId)))
                .andExpect(status().isConflict());

        mockMvc.perform(post("/events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "endpointId": "%s",
                                  "idempotencyKey": "unknown-1",
                                  "eventType": "test.unknown",
                                  "payload": {"ok": true}
                                }
                                """.formatted(UUID.randomUUID())))
                .andExpect(status().isNotFound());
    }

    private UUID createActiveEndpoint(String tenantId, String url) throws Exception {
        MvcResult res = mockMvc.perform(post("/endpoints")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "tenantId": "%s",
                                  "url": "%s"
                                }
                                """.formatted(tenantId, url)))
                .andExpect(status().isCreated())
                .andReturn();
        return UUID.fromString(objectMapper.readTree(res.getResponse().getContentAsString()).get("id").asString());
    }
}
