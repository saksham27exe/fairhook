package io.fairhook.delivery;

import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

/**
 * Per-endpoint concurrency bulkhead ensuring a slow or tarpitted endpoint cannot consume more than
 * its configured {@code maxInFlight} permits on a worker JVM.
 *
 * <p>Acquisition never blocks. A delivery reaching the dispatcher already holds a row lease and one
 * global in-flight permit; waiting here would burn its lease and park a global permit behind a slow
 * endpoint, which is the head-of-line blocking this bulkhead exists to prevent. When no permit is
 * free, the caller hands the delivery back to the queue instead.
 */
@Component
public class PerEndpointBulkhead {

    private record Slot(int limit, Semaphore semaphore) {
    }

    private final ConcurrentHashMap<UUID, Slot> slots = new ConcurrentHashMap<>();

    /**
     * Returns the acquired semaphore (the caller must release it), or {@code null} if the endpoint
     * is already at its local limit.
     */
    public Semaphore tryAcquire(UUID endpointId, int maxInFlight) {
        int effectiveLimit = Math.max(1, maxInFlight);
        Slot slot = slots.compute(endpointId, (id, existing) -> {
            if (existing == null || existing.limit() != effectiveLimit) {
                return new Slot(effectiveLimit, new Semaphore(effectiveLimit));
            }
            return existing;
        });
        return slot.semaphore().tryAcquire() ? slot.semaphore() : null;
    }
}
