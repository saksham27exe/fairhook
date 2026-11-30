package io.fairhook.delivery;

import io.fairhook.config.FairhookProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongUnaryOperator;

/**
 * Exponential backoff with AWS-style full jitter and safe {@code Retry-After} header parsing.
 */
@Component
public class BackoffCalculator {

    private final FairhookProperties properties;
    private final LongUnaryOperator randomBoundExclusive;

    @Autowired
    public BackoffCalculator(FairhookProperties properties) {
        this(properties, bound -> ThreadLocalRandom.current().nextLong(bound));
    }

    BackoffCalculator(FairhookProperties properties, LongUnaryOperator randomBoundExclusive) {
        this.properties = properties;
        this.randomBoundExclusive = randomBoundExclusive;
    }

    public Duration computeBackoff(int failedAttemptNumber) {
        long baseMs = Math.max(1L, properties.getRetry().getBaseDelay().toMillis());
        long maxMs = Math.max(baseMs, properties.getRetry().getMaxDelay().toMillis());
        int exponent = Math.max(0, Math.min(30, failedAttemptNumber - 1));
        double rawCap = baseMs * Math.pow(2.0, exponent);
        long capMs = (long) Math.min(maxMs, rawCap);
        long jitteredMs = randomBoundExclusive.applyAsLong(capMs + 1L);
        return Duration.ofMillis(Math.clamp(jitteredMs, 0L, maxMs));
    }

    public Optional<Duration> parseRetryAfter(String headerValue, Instant now) {
        if (headerValue == null || headerValue.isBlank()) {
            return Optional.empty();
        }
        String trimmed = headerValue.trim();
        Duration maxAllowed = properties.getRetry().getMaxRetryAfter();

        try {
            long seconds = Long.parseLong(trimmed);
            Duration parsed = Duration.ofSeconds(Math.max(1L, seconds));
            return Optional.of(clamp(parsed, Duration.ofSeconds(1), maxAllowed));
        } catch (NumberFormatException ignored) {
            // Try HTTP-date (RFC 1123)
        }

        try {
            Instant retryInstant = ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
            Duration delta = Duration.between(now, retryInstant);
            return Optional.of(clamp(delta, Duration.ofSeconds(1), maxAllowed));
        } catch (DateTimeParseException ignored) {
            return Optional.empty();
        }
    }

    private static Duration clamp(Duration value, Duration min, Duration max) {
        if (value.compareTo(min) < 0) {
            return min;
        }
        if (value.compareTo(max) > 0) {
            return max;
        }
        return value;
    }
}
