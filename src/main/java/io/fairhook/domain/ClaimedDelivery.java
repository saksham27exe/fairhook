package io.fairhook.domain;

import java.time.Instant;
import java.util.UUID;

/**
 * A delivery row leased to a worker along with the endpoint configuration required for dispatch.
 */
public record ClaimedDelivery(
        UUID deliveryId,
        UUID endpointId,
        String tenantId,
        String targetUrl,
        String signingSecret,
        int maxInFlight,
        int maxAttempts,
        String idempotencyKey,
        String eventType,
        byte[] payload,
        String contentType,
        int currentAttemptCount,
        long fenceToken,
        Instant leaseUntil,
        boolean halfOpenProbe
) {
}
