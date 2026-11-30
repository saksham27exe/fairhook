package io.fairhook.delivery;

import io.fairhook.config.FairhookProperties;
import io.fairhook.domain.AttemptOutcome;
import io.fairhook.domain.ClaimedDelivery;
import io.fairhook.domain.DeliveryStatus;
import io.fairhook.metrics.FairhookMetrics;
import io.fairhook.repository.DeliveryAttemptRepository;
import io.fairhook.repository.DeliveryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * Persists delivery attempt outcomes using monotonic {@code fence_token} CAS checks.
 *
 * <p>If a paused worker returns after its lease expired and another worker (or the reaper) has
 * incremented {@code fence_token}, the update matches 0 rows and is discarded without corrupting
 * delivery state or endpoint circuit-breaker counters.
 */
@Service
public class DeliveryOutcomeRecorder {

    private static final Logger log = LoggerFactory.getLogger(DeliveryOutcomeRecorder.class);

    public enum CommitStatus {
        COMMITTED,
        STALE_FENCE_REJECTED
    }

    private static final CircuitBreakerCoordinator NOOP_CIRCUIT_BREAKER = new CircuitBreakerCoordinator() {
        @Override
        public void recordSuccess(UUID endpointId, boolean wasHalfOpenProbe) {
        }

        @Override
        public void recordFailure(UUID endpointId, boolean wasHalfOpenProbe) {
        }
    };

    private final FairhookProperties properties;
    private final DeliveryRepository deliveryRepository;
    private final DeliveryAttemptRepository attemptRepository;
    private final BackoffCalculator backoffCalculator;
    private final TransactionTemplate transactionTemplate;
    private final CircuitBreakerCoordinator circuitBreaker;
    private final FairhookMetrics metrics;

    public DeliveryOutcomeRecorder(
            FairhookProperties properties,
            DeliveryRepository deliveryRepository,
            DeliveryAttemptRepository attemptRepository,
            BackoffCalculator backoffCalculator,
            TransactionTemplate transactionTemplate,
            ObjectProvider<CircuitBreakerCoordinator> circuitBreakerProvider,
            FairhookMetrics metrics
    ) {
        this.properties = properties;
        this.deliveryRepository = deliveryRepository;
        this.attemptRepository = attemptRepository;
        this.backoffCalculator = backoffCalculator;
        this.transactionTemplate = transactionTemplate;
        this.circuitBreaker = circuitBreakerProvider.getIfAvailable(() -> NOOP_CIRCUIT_BREAKER);
        this.metrics = metrics;
    }

    public CommitStatus record(ClaimedDelivery delivery, DeliveryTransportResult result) {
        int attemptNumber = delivery.currentAttemptCount() + 1;
        String workerId = properties.getWorkerId();

        CommitStatus status = transactionTemplate.execute(tx -> {
            int updatedRows = applyFencedDeliveryUpdate(delivery, result, attemptNumber);
            if (updatedRows == 0) {
                attemptRepository.append(
                        delivery.deliveryId(),
                        delivery.endpointId(),
                        attemptNumber,
                        delivery.fenceToken(),
                        workerId,
                        AttemptOutcome.STALE_FENCE_REJECTED,
                        result.httpStatus(),
                        result.durationMs(),
                        "Stale fence_token=" + delivery.fenceToken() + " rejected",
                        result.responseSnippet()
                );
                return CommitStatus.STALE_FENCE_REJECTED;
            }

            attemptRepository.append(
                    delivery.deliveryId(),
                    delivery.endpointId(),
                    attemptNumber,
                    delivery.fenceToken(),
                    workerId,
                    result.outcome(),
                    result.httpStatus(),
                    result.durationMs(),
                    result.errorMessage(),
                    result.responseSnippet()
            );

            if (result.isSuccess()) {
                circuitBreaker.recordSuccess(delivery.endpointId(), delivery.halfOpenProbe());
            } else if (delivery.halfOpenProbe()
                    && result.outcome() == AttemptOutcome.HTTP_ERROR
                    && !result.retryable()) {
                // Non-retryable 4xx/3xx means the endpoint responded over HTTP cleanly; close HALF_OPEN.
                circuitBreaker.recordSuccess(delivery.endpointId(), true);
            } else if (result.countsTowardCircuitBreaker()
                    || (delivery.halfOpenProbe() && result.outcome() != AttemptOutcome.SSRF_BLOCKED)) {
                circuitBreaker.recordFailure(delivery.endpointId(), delivery.halfOpenProbe());
            }

            return CommitStatus.COMMITTED;
        });

        if (status == CommitStatus.STALE_FENCE_REJECTED) {
            metrics.recordFencedCommitRejected();
            log.warn("Rejected stale delivery commit for delivery={} endpoint={} fenceToken={}",
                    delivery.deliveryId(), delivery.endpointId(), delivery.fenceToken());
        }
        return status != null ? status : CommitStatus.STALE_FENCE_REJECTED;
    }

    private int applyFencedDeliveryUpdate(
            ClaimedDelivery delivery,
            DeliveryTransportResult result,
            int attemptNumber
    ) {
        if (result.isSuccess()) {
            return deliveryRepository.commitDelivered(
                    delivery.deliveryId(),
                    delivery.fenceToken(),
                    result.httpStatus()
            );
        }

        if (!result.retryable()) {
            return deliveryRepository.commitTerminalFailure(
                    delivery.deliveryId(),
                    delivery.fenceToken(),
                    DeliveryStatus.FAILED,
                    result.httpStatus(),
                    result.outcome().name()
            );
        }

        if (attemptNumber >= delivery.maxAttempts()) {
            return deliveryRepository.commitTerminalFailure(
                    delivery.deliveryId(),
                    delivery.fenceToken(),
                    DeliveryStatus.DLQ,
                    result.httpStatus(),
                    result.outcome().name()
            );
        }

        Duration delay = resolveRetryDelay(result, attemptNumber);
        return deliveryRepository.commitRetry(
                delivery.deliveryId(),
                delivery.fenceToken(),
                delay,
                result.httpStatus(),
                result.outcome().name()
        );
    }

    private Duration resolveRetryDelay(DeliveryTransportResult result, int attemptNumber) {
        if (result.outcome() == AttemptOutcome.RATE_LIMITED) {
            return backoffCalculator.parseRetryAfter(result.retryAfterHeader(), Instant.now())
                    .orElseGet(() -> backoffCalculator.computeBackoff(attemptNumber));
        }
        return backoffCalculator.computeBackoff(attemptNumber);
    }
}
