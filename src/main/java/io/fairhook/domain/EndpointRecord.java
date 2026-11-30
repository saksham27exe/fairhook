package io.fairhook.domain;

import java.time.Instant;
import java.util.UUID;

public record EndpointRecord(
        UUID id,
        String tenantId,
        String url,
        String signingSecret,
        EndpointStatus status,
        int maxInFlight,
        int maxAttempts,
        CircuitState circuitState,
        int consecutiveFailures,
        Instant cooldownUntil,
        Instant halfOpenProbeUntil,
        Instant createdAt,
        Instant updatedAt
) {
}
