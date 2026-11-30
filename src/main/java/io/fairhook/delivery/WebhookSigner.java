package io.fairhook.delivery;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.UUID;

/**
 * Computes and verifies FairHook HMAC-SHA256 webhook signatures over exact raw payload bytes.
 *
 * <p>Signed message format: {@code <webhookId>.<timestampEpochSeconds>.<rawPayloadBytes>}.
 * Header format: {@code v1=<lowercase-hex>}.
 */
public final class WebhookSigner {

    public static final String HEADER_WEBHOOK_ID = "X-Webhook-Id";
    public static final String HEADER_WEBHOOK_TIMESTAMP = "X-Webhook-Timestamp";
    public static final String HEADER_WEBHOOK_SIGNATURE = "X-Webhook-Signature";

    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final String SIGNATURE_PREFIX = "v1=";
    private static final HexFormat HEX = HexFormat.of();

    private WebhookSigner() {
    }

    public static String sign(String secret, UUID webhookId, long timestampSeconds, byte[] rawPayload) {
        byte[] prefix = (webhookId.toString() + "." + timestampSeconds + ".").getBytes(StandardCharsets.UTF_8);
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), HMAC_ALGORITHM));
            mac.update(prefix);
            mac.update(rawPayload);
            return SIGNATURE_PREFIX + HEX.formatHex(mac.doFinal());
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("Failed to compute HMAC-SHA256 signature", ex);
        }
    }

    public static boolean verify(
            String secret,
            UUID webhookId,
            long timestampSeconds,
            byte[] rawPayload,
            String signatureHeader
    ) {
        if (signatureHeader == null || !signatureHeader.startsWith(SIGNATURE_PREFIX)) {
            return false;
        }
        String expected = sign(secret, webhookId, timestampSeconds, rawPayload);
        return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                signatureHeader.getBytes(StandardCharsets.UTF_8)
        );
    }
}
