package io.fairhook.delivery;

import io.fairhook.config.FairhookProperties;
import io.fairhook.metrics.FairhookMetrics;
import io.fairhook.repository.DeliveryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodically reclaims expired {@code IN_FLIGHT} leases so crashed or GC-paused workers never
 * strand deliveries.
 */
@Component
public class LeaseReaper implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(LeaseReaper.class);

    private final FairhookProperties properties;
    private final DeliveryRepository deliveryRepository;
    private final FairhookMetrics metrics;
    private volatile ScheduledExecutorService scheduler;
    private volatile boolean running;

    public LeaseReaper(
            FairhookProperties properties,
            DeliveryRepository deliveryRepository,
            FairhookMetrics metrics
    ) {
        this.properties = properties;
        this.deliveryRepository = deliveryRepository;
        this.metrics = metrics;
    }

    public int reapOnce() {
        int reclaimed = deliveryRepository.reclaimExpiredLeases(
                properties.getWorkerId() + "-reaper",
                properties.getReaper().getBatchSize()
        );
        if (reclaimed > 0) {
            metrics.recordLeasesReclaimed(reclaimed);
            log.info("Reclaimed {} expired in-flight delivery leases", reclaimed);
        }
        return reclaimed;
    }

    private void safeReap() {
        try {
            reapOnce();
        } catch (Exception ex) {
            log.warn("Error in lease reaper cycle", ex);
        }
    }

    @Override
    public synchronized void start() {
        if (running || !properties.getReaper().isEnabled()) {
            return;
        }
        long intervalMs = Math.max(50L, properties.getReaper().getInterval().toMillis());
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "fairhook-reaper");
            t.setDaemon(true);
            return t;
        });
        this.running = true;
        this.scheduler.scheduleWithFixedDelay(this::safeReap, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public synchronized void stop() {
        running = false;
        if (scheduler != null) {
            scheduler.shutdownNow();
            try {
                scheduler.awaitTermination(3, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            scheduler = null;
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
