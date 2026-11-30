package io.fairhook.delivery;

import io.fairhook.domain.AttemptOutcome;

/**
 * Outcome of an outbound webhook HTTP attempt before persistence.
 */
public record DeliveryTransportResult(
        AttemptOutcome outcome,
        Integer httpStatus,
        String retryAfterHeader,
        long durationMs,
        String errorMessage,
        String responseSnippet,
        boolean retryable,
        boolean countsTowardCircuitBreaker
) {

    public boolean isSuccess() {
        return outcome == AttemptOutcome.DELIVERED;
    }
}
