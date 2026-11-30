package io.fairhook.domain;

import java.time.Instant;
import java.util.UUID;

public record DeliveryAttemptRecord(
        long id,
        UUID deliveryId,
        UUID endpointId,
        int attemptNumber,
        long fenceToken,
        String workerId,
        AttemptOutcome outcome,
        Integer httpStatus,
        long durationMs,
        String errorMessage,
        String responseSnippet,
        Instant attemptedAt
) {
}
