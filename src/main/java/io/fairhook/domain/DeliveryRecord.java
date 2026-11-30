package io.fairhook.domain;

import java.time.Instant;
import java.util.UUID;

public record DeliveryRecord(
        UUID id,
        UUID endpointId,
        String idempotencyKey,
        String eventType,
        byte[] payload,
        String contentType,
        DeliveryStatus status,
        int attemptCount,
        Instant nextAttemptAt,
        Instant leaseUntil,
        long fenceToken,
        String claimedBy,
        Integer lastHttpStatus,
        String lastErrorCode,
        Instant createdAt,
        Instant updatedAt,
        Instant completedAt
) {
}
