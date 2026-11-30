package io.fairhook.api;

import io.fairhook.service.DomainExceptions.BadRequestException;
import io.fairhook.service.DomainExceptions.PayloadTooLargeException;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RawEventRequestParserTest {

    private final RawEventRequestParser parser = new RawEventRequestParser(new ObjectMapper());

    @Test
    void preservesExactRawPayloadBytesIncludingWhitespaceKeyOrderAndUtf8() {
        UUID endpointId = UUID.randomUUID();
        String rawPayload = "{ \"z_last\":  [1, 2, \"a}b\\\"c\"],  \"a_first\" : \"नमस्ते 🚀\" }";
        String body = """
                {
                  "endpointId": "%s",
                  "idempotencyKey": "evt_exact_1",
                  "eventType": "payment.captured",
                  "payload": %s
                }
                """.formatted(endpointId, rawPayload);

        RawEventRequestParser.ParsedEvent parsed =
                parser.parse(body.getBytes(StandardCharsets.UTF_8), 262_144);

        assertThat(parsed.endpointId()).isEqualTo(endpointId);
        assertThat(parsed.idempotencyKey()).isEqualTo("evt_exact_1");
        assertThat(parsed.eventType()).isEqualTo("payment.captured");
        assertThat(new String(parsed.rawPayloadBytes(), StandardCharsets.UTF_8)).isEqualTo(rawPayload);
    }

    @Test
    void extractsPayloadRegardlessOfFieldOrderAndScalarTypes() {
        UUID endpointId = UUID.randomUUID();
        String body = """
                {
                  "payload": [10, 20, {"nested": true}],
                  "eventType": "order.paid",
                  "idempotencyKey": "k-2",
                  "endpointId": "%s"
                }
                """.formatted(endpointId);

        RawEventRequestParser.ParsedEvent parsed =
                parser.parse(body.getBytes(StandardCharsets.UTF_8), 262_144);

        assertThat(new String(parsed.rawPayloadBytes(), StandardCharsets.UTF_8))
                .isEqualTo("[10, 20, {\"nested\": true}]");
    }

    @Test
    void rejectsPayloadExceedingConfiguredLimit() {
        UUID endpointId = UUID.randomUUID();
        String largeValue = "x".repeat(2048);
        String body = """
                {
                  "endpointId": "%s",
                  "idempotencyKey": "evt_big",
                  "eventType": "test.large",
                  "payload": {"blob": "%s"}
                }
                """.formatted(endpointId, largeValue);

        assertThatThrownBy(() -> parser.parse(body.getBytes(StandardCharsets.UTF_8), 1024))
                .isInstanceOf(PayloadTooLargeException.class);
    }

    @Test
    void rejectsNullOrMissingPayloadAndMalformedJson() {
        UUID endpointId = UUID.randomUUID();
        String nullPayload = """
                {"endpointId":"%s","idempotencyKey":"k","eventType":"e","payload":null}
                """.formatted(endpointId);

        assertThatThrownBy(() -> parser.parse(nullPayload.getBytes(StandardCharsets.UTF_8), 1024))
                .isInstanceOf(BadRequestException.class);

        assertThatThrownBy(() -> parser.parse("{not-json".getBytes(StandardCharsets.UTF_8), 1024))
                .isInstanceOf(BadRequestException.class);
    }
}
