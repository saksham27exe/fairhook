package io.fairhook.delivery;

import io.fairhook.config.FairhookProperties;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

import static org.assertj.core.api.Assertions.assertThat;

class BackoffCalculatorTest {

    @Test
    void computesExponentialCapWithFullJitter() {
        FairhookProperties props = new FairhookProperties();
        props.getRetry().setBaseDelay(Duration.ofMillis(500));
        props.getRetry().setMaxDelay(Duration.ofSeconds(10));

        BackoffCalculator maxJitter = new BackoffCalculator(props, bound -> bound - 1);
        assertThat(maxJitter.computeBackoff(1)).isEqualTo(Duration.ofMillis(500));
        assertThat(maxJitter.computeBackoff(2)).isEqualTo(Duration.ofMillis(1000));
        assertThat(maxJitter.computeBackoff(3)).isEqualTo(Duration.ofMillis(2000));
        assertThat(maxJitter.computeBackoff(6)).isEqualTo(Duration.ofSeconds(10));

        BackoffCalculator zeroJitter = new BackoffCalculator(props, bound -> 0L);
        assertThat(zeroJitter.computeBackoff(4)).isEqualTo(Duration.ZERO);
    }

    @Test
    void parsesNumericAndHttpDateRetryAfterClampedToBounds() {
        FairhookProperties props = new FairhookProperties();
        props.getRetry().setMaxRetryAfter(Duration.ofSeconds(60));
        BackoffCalculator calc = new BackoffCalculator(props);
        Instant now = Instant.parse("2026-11-30T09:00:00Z");

        assertThat(calc.parseRetryAfter("7", now)).contains(Duration.ofSeconds(7));
        assertThat(calc.parseRetryAfter("999", now)).contains(Duration.ofSeconds(60));
        assertThat(calc.parseRetryAfter("0", now)).contains(Duration.ofSeconds(1));

        String httpDate = DateTimeFormatter.RFC_1123_DATE_TIME
                .format(now.plusSeconds(15).atZone(ZoneOffset.UTC));
        assertThat(calc.parseRetryAfter(httpDate, now)).contains(Duration.ofSeconds(15));
        assertThat(calc.parseRetryAfter("not-a-date", now)).isEmpty();
    }
}
