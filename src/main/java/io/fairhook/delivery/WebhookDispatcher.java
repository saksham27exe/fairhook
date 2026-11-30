package io.fairhook.delivery;

import io.fairhook.config.FairhookProperties;
import io.fairhook.domain.ClaimedDelivery;
import io.fairhook.metrics.FairhookMetrics;
import io.fairhook.repository.DeliveryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Executes claimed webhook deliveries on Java 21 Virtual Threads, bounded by both a worker-wide
 * in-flight {@link Semaphore} (backpressure) and per-endpoint {@link PerEndpointBulkhead} limits.
 */
@Component
public class WebhookDispatcher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WebhookDispatcher.class);

    /** How long a delivery bounced by a full bulkhead waits before it can be claimed again. */
    static final Duration BULKHEAD_FULL_REQUEUE_DELAY = Duration.ofMillis(250);

    private final Semaphore globalInFlightSemaphore;
    private final PerEndpointBulkhead perEndpointBulkhead;
    private final WebhookHttpClient httpClient;
    private final DeliveryOutcomeRecorder outcomeRecorder;
    private final DeliveryRepository deliveryRepository;
    private final FairhookMetrics metrics;
    private volatile ExecutorService executor;
    private volatile boolean running;

    public WebhookDispatcher(
            FairhookProperties properties,
            PerEndpointBulkhead perEndpointBulkhead,
            WebhookHttpClient httpClient,
            DeliveryOutcomeRecorder outcomeRecorder,
            DeliveryRepository deliveryRepository,
            FairhookMetrics metrics
    ) {
        this.globalInFlightSemaphore = new Semaphore(properties.getDispatcher().getMaxInFlight());
        this.perEndpointBulkhead = perEndpointBulkhead;
        this.httpClient = httpClient;
        this.outcomeRecorder = outcomeRecorder;
        this.deliveryRepository = deliveryRepository;
        this.metrics = metrics;
    }

    public int tryReservePermits(int desired) {
        int acquired = 0;
        while (acquired < desired && globalInFlightSemaphore.tryAcquire()) {
            acquired++;
        }
        return acquired;
    }

    public void releasePermits(int count) {
        if (count > 0) {
            globalInFlightSemaphore.release(count);
        }
    }

    public int availableGlobalPermits() {
        return globalInFlightSemaphore.availablePermits();
    }

    /**
     * Dispatches a single claimed delivery asynchronously, assuming 1 global permit was already
     * reserved by the caller and will be released when execution finishes.
     */
    public void dispatchWithReservedPermit(ClaimedDelivery delivery) {
        ExecutorService exec = this.executor;
        if (!running || exec == null || exec.isShutdown()) {
            globalInFlightSemaphore.release();
            return;
        }
        try {
            exec.execute(() -> executeOne(delivery));
        } catch (RuntimeException ex) {
            globalInFlightSemaphore.release();
            throw ex;
        }
    }

    void executeOne(ClaimedDelivery delivery) {
        Semaphore endpointSemaphore = null;
        metrics.incrementInFlight();
        try {
            endpointSemaphore = perEndpointBulkhead.tryAcquire(delivery.endpointId(), delivery.maxInFlight());
            if (endpointSemaphore == null) {
                // Endpoint is at its local limit (e.g. a reclaimed lease whose old HTTP call is still
                // running here). Don't wait: give the row back and free the global permit.
                deliveryRepository.releaseClaim(
                        delivery.deliveryId(), delivery.fenceToken(), BULKHEAD_FULL_REQUEUE_DELAY);
                metrics.recordBulkheadRequeue();
                return;
            }
            DeliveryTransportResult result = httpClient.send(delivery);
            metrics.recordAttempt(result.outcome(), result.durationMs());
            outcomeRecorder.record(delivery, result);
        } catch (Exception ex) {
            log.error("Unexpected error dispatching delivery={}", delivery.deliveryId(), ex);
        } finally {
            metrics.decrementInFlight();
            if (endpointSemaphore != null) {
                endpointSemaphore.release();
            }
            globalInFlightSemaphore.release();
        }
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
        this.running = true;
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(8, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 50;
    }
}
