package io.fairhook.metrics;

import io.fairhook.domain.AttemptOutcome;
import io.fairhook.domain.CircuitState;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Low-cardinality Micrometer metrics for FairHook ingestion, fair claiming, dispatch saturation,
 * fenced commits, lease recovery, and circuit breaker transitions.
 */
@Component
public class FairhookMetrics {

    private final Counter ingestedCreated;
    private final Counter ingestedDeduplicated;
    private final Counter claimedClosed;
    private final Counter claimedHalfOpenProbes;
    private final DistributionSummary claimBatchSize;
    private final Counter fencedCommitsRejected;
    private final Counter leasesReclaimed;
    private final Counter bulkheadRequeues;
    private final AtomicInteger inFlightGaugeValue = new AtomicInteger(0);
    private final Map<AttemptOutcome, Counter> attemptCounters = new EnumMap<>(AttemptOutcome.class);
    private final Map<AttemptOutcome, Timer> attemptTimers = new EnumMap<>(AttemptOutcome.class);
    private final Map<CircuitState, Counter> circuitTransitionCounters = new EnumMap<>(CircuitState.class);

    public FairhookMetrics(MeterRegistry registry) {
        this.ingestedCreated = Counter.builder("fairhook.events.ingested")
                .description("Accepted webhook events")
                .tag("deduplicated", "false")
                .register(registry);
        this.ingestedDeduplicated = Counter.builder("fairhook.events.ingested")
                .description("Deduplicated webhook events")
                .tag("deduplicated", "true")
                .register(registry);

        this.claimedClosed = Counter.builder("fairhook.claimer.claimed")
                .description("Deliveries claimed from CLOSED endpoints")
                .tag("kind", "closed")
                .register(registry);
        this.claimedHalfOpenProbes = Counter.builder("fairhook.claimer.claimed")
                .description("Deliveries claimed as HALF_OPEN circuit probes")
                .tag("kind", "half_open_probe")
                .register(registry);
        this.claimBatchSize = DistributionSummary.builder("fairhook.claimer.batch.size")
                .description("Number of deliveries claimed per non-empty poll")
                .register(registry);

        Gauge.builder("fairhook.dispatcher.inflight", inFlightGaugeValue, AtomicInteger::get)
                .description("Current in-flight webhook deliveries on this worker")
                .register(registry);

        this.fencedCommitsRejected = Counter.builder("fairhook.fenced.commits.rejected")
                .description("Stale worker commits rejected by fence_token CAS")
                .register(registry);
        this.leasesReclaimed = Counter.builder("fairhook.leases.reclaimed")
                .description("Expired IN_FLIGHT leases reclaimed by the lease reaper")
                .register(registry);
        this.bulkheadRequeues = Counter.builder("fairhook.dispatcher.bulkhead.requeued")
                .description("Claimed deliveries handed back to the queue because their endpoint bulkhead was full")
                .register(registry);

        for (AttemptOutcome outcome : AttemptOutcome.values()) {
            attemptCounters.put(outcome, Counter.builder("fairhook.delivery.attempts")
                    .description("Webhook delivery attempts by outcome")
                    .tag("outcome", outcome.name())
                    .register(registry));
            attemptTimers.put(outcome, Timer.builder("fairhook.delivery.duration")
                    .description("Outbound webhook attempt duration")
                    .tag("outcome", outcome.name())
                    .publishPercentileHistogram()
                    .register(registry));
        }

        for (CircuitState state : CircuitState.values()) {
            circuitTransitionCounters.put(state, Counter.builder("fairhook.circuit.transitions")
                    .description("Endpoint circuit-breaker state transitions")
                    .tag("to_state", state.name())
                    .register(registry));
        }
    }

    public void recordIngested(boolean deduplicated) {
        if (deduplicated) {
            ingestedDeduplicated.increment();
        } else {
            ingestedCreated.increment();
        }
    }

    public void recordClaimedBatch(int closedCount, int probeCount) {
        if (closedCount > 0) {
            claimedClosed.increment(closedCount);
        }
        if (probeCount > 0) {
            claimedHalfOpenProbes.increment(probeCount);
        }
        int total = closedCount + probeCount;
        if (total > 0) {
            claimBatchSize.record(total);
        }
    }

    public void incrementInFlight() {
        inFlightGaugeValue.incrementAndGet();
    }

    public void decrementInFlight() {
        inFlightGaugeValue.decrementAndGet();
    }

    public void recordAttempt(AttemptOutcome outcome, long durationMs) {
        Counter counter = attemptCounters.get(outcome);
        if (counter != null) {
            counter.increment();
        }
        Timer timer = attemptTimers.get(outcome);
        if (timer != null) {
            timer.record(Duration.ofMillis(Math.max(0L, durationMs)));
        }
    }

    public void recordBulkheadRequeue() {
        bulkheadRequeues.increment();
    }

    public void recordFencedCommitRejected() {
        fencedCommitsRejected.increment();
    }

    public void recordLeasesReclaimed(int count) {
        if (count > 0) {
            leasesReclaimed.increment(count);
        }
    }

    public void recordCircuitTransition(CircuitState toState) {
        Counter counter = circuitTransitionCounters.get(toState);
        if (counter != null) {
            counter.increment();
        }
    }
}
