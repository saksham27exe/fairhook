package io.fairhook.delivery;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class WebhookSignerTest {

    @Test
    void signsAndVerifiesExactPayloadBytes() {
        String secret = "whsec_0123456789abcdef0123456789abcdef";
        UUID webhookId = UUID.randomUUID();
        long timestamp = 1_796_025_600L;
        byte[] payload = "{ \"b\": 1, \"a\": \"hello\" }".getBytes(StandardCharsets.UTF_8);

        String signature = WebhookSigner.sign(secret, webhookId, timestamp, payload);

        assertThat(signature).startsWith("v1=");
        assertThat(WebhookSigner.verify(secret, webhookId, timestamp, payload, signature)).isTrue();
        assertThat(WebhookSigner.verify(secret, webhookId, timestamp + 1, payload, signature)).isFalse();
        assertThat(WebhookSigner.verify("wrong_secret_123456", webhookId, timestamp, payload, signature)).isFalse();
        assertThat(WebhookSigner.verify(secret, webhookId, timestamp,
                "{\"a\":\"hello\",\"b\":1}".getBytes(StandardCharsets.UTF_8), signature)).isFalse();
        assertThat(WebhookSigner.verify(secret, webhookId, timestamp, payload, "invalid")).isFalse();
    }
}
