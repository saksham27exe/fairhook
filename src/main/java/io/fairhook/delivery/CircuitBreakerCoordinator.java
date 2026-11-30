package io.fairhook.delivery;

import java.util.UUID;

/**
 * Coordinates endpoint circuit-breaker transitions after a fenced delivery outcome commits.
 */
public interface CircuitBreakerCoordinator {

    void recordSuccess(UUID endpointId, boolean wasHalfOpenProbe);

    void recordFailure(UUID endpointId, boolean wasHalfOpenProbe);
}
