package io.fairhook.delivery;

import io.fairhook.config.FairhookProperties;
import io.fairhook.domain.CircuitState;
import io.fairhook.domain.ClaimedDelivery;
import io.fairhook.metrics.FairhookMetrics;
import io.fairhook.repository.DeliveryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.locks.LockSupport;

/**
 * Single platform-thread poller per worker JVM that reserves global dispatch permits before querying
 * PostgreSQL and leases fair round-robin batches using {@code SKIP LOCKED}.
 */
@Component
public class FairClaimer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(FairClaimer.class);

    private final FairhookProperties properties;
    private final DeliveryRepository deliveryRepository;
    private final WebhookDispatcher dispatcher;
    private final FairhookMetrics metrics;
    private volatile boolean running;
    private volatile Thread claimerThread;

    public FairClaimer(
            FairhookProperties properties,
            DeliveryRepository deliveryRepository,
            WebhookDispatcher dispatcher,
            FairhookMetrics metrics
    ) {
        this.properties = properties;
        this.deliveryRepository = deliveryRepository;
        this.dispatcher = dispatcher;
        this.metrics = metrics;
    }

    /**
     * Executes a single claim-and-dispatch cycle synchronously. Useful both in the poll loop and
     * in deterministic integration tests.
     */
    public int pollOnce() {
        int desired = properties.getClaimer().getBatchSize();
        int reserved = dispatcher.tryReservePermits(desired);
        if (reserved == 0) {
            return 0;
        }

        List<ClaimedDelivery> claimed;
        int closedCount = 0;
        int probeCount = 0;
        try {
            List<ClaimedDelivery> closedClaimed = deliveryRepository.claimClosedBatch(
                    properties.getWorkerId(),
                    reserved,
                    properties.getClaimer().getPerEndpointCap(),
                    properties.getClaimer().getLeaseDuration()
            );
            closedCount = closedClaimed.size();
            int remaining = reserved - closedCount;
            if (remaining > 0) {
                int maxProbes = Math.min(remaining, 10);
                List<ClaimedDelivery> probes = deliveryRepository.claimHalfOpenProbes(
                        properties.getWorkerId(),
                        maxProbes,
                        properties.getClaimer().getLeaseDuration(),
                        properties.getCircuitBreaker().getHalfOpenProbeLease()
                );
                probeCount = probes.size();
                if (probes.isEmpty()) {
                    claimed = closedClaimed;
                } else {
                    claimed = new java.util.ArrayList<>(closedCount + probeCount);
                    claimed.addAll(closedClaimed);
                    claimed.addAll(probes);
                }
            } else {
                claimed = closedClaimed;
            }
        } catch (RuntimeException ex) {
            dispatcher.releasePermits(reserved);
            throw ex;
        }

        metrics.recordClaimedBatch(closedCount, probeCount);
        for (int i = 0; i < probeCount; i++) {
            metrics.recordCircuitTransition(CircuitState.HALF_OPEN);
        }

        int unusedPermits = reserved - claimed.size();
        if (unusedPermits > 0) {
            dispatcher.releasePermits(unusedPermits);
        }

        for (ClaimedDelivery delivery : claimed) {
            dispatcher.dispatchWithReservedPermit(delivery);
        }
        return claimed.size();
    }

    public void wakeUp() {
        Thread t = claimerThread;
        if (t != null) {
            LockSupport.unpark(t);
        }
    }

    private void pollLoop() {
        long pollIntervalNanos = Math.max(1_000_000L, properties.getClaimer().getPollInterval().toNanos());
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                int claimed = pollOnce();
                if (claimed == properties.getClaimer().getBatchSize()
                        && dispatcher.availableGlobalPermits() > 0) {
                    // Drain backlog immediately without sleeping a full poll interval when busy.
                    continue;
                }
            } catch (Exception ex) {
                log.warn("Error during claim poll loop for worker={}", properties.getWorkerId(), ex);
            }
            LockSupport.parkNanos(pollIntervalNanos);
        }
    }

    @Override
    public synchronized void start() {
        if (running || !properties.getClaimer().isEnabled()) {
            return;
        }
        running = true;
        Thread thread = new Thread(this::pollLoop, "fairhook-claimer-" + properties.getWorkerId());
        thread.setDaemon(true);
        this.claimerThread = thread;
        thread.start();
    }

    @Override
    public synchronized void stop() {
        running = false;
        Thread t = this.claimerThread;
        if (t != null) {
            t.interrupt();
            try {
                t.join(3000);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            this.claimerThread = null;
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 100;
    }
}
