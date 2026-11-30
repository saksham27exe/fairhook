package io.fairhook.delivery;

import io.fairhook.config.FairhookProperties;
import io.fairhook.domain.CircuitState;
import io.fairhook.metrics.FairhookMetrics;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

/**
 * PostgreSQL-backed per-endpoint circuit breaker shared across all worker JVMs.
 */
@Service
public class PostgresCircuitBreakerService implements CircuitBreakerCoordinator {

    private final FairhookProperties properties;
    private final NamedParameterJdbcTemplate jdbc;
    private final FairhookMetrics metrics;

    public PostgresCircuitBreakerService(
            FairhookProperties properties,
            NamedParameterJdbcTemplate jdbc,
            FairhookMetrics metrics
    ) {
        this.properties = properties;
        this.jdbc = jdbc;
        this.metrics = metrics;
    }

    @Override
    public void recordSuccess(UUID endpointId, boolean wasHalfOpenProbe) {
        if (wasHalfOpenProbe) {
            String sql = """
                    UPDATE endpoints
                    SET circuit_state = 'CLOSED',
                        consecutive_failures = 0,
                        cooldown_until = NULL,
                        half_open_probe_until = NULL,
                        updated_at = NOW()
                    WHERE id = :endpointId
                      AND circuit_state = 'HALF_OPEN'
                    """;
            int updated = jdbc.update(sql, new MapSqlParameterSource("endpointId", endpointId));
            if (updated > 0) {
                metrics.recordCircuitTransition(CircuitState.CLOSED);
            }
            return;
        }

        String sql = """
                UPDATE endpoints
                SET consecutive_failures = 0,
                    updated_at = NOW()
                WHERE id = :endpointId
                  AND circuit_state = 'CLOSED'
                  AND consecutive_failures > 0
                """;
        jdbc.update(sql, new MapSqlParameterSource("endpointId", endpointId));
    }

    @Override
    public void recordFailure(UUID endpointId, boolean wasHalfOpenProbe) {
        double openDurationSeconds = Math.max(1L, properties.getCircuitBreaker().getOpenDuration().toMillis()) / 1000.0d;
        int threshold = properties.getCircuitBreaker().getFailureThreshold();

        if (wasHalfOpenProbe) {
            String sql = """
                    UPDATE endpoints
                    SET circuit_state = 'OPEN',
                        consecutive_failures = GREATEST(consecutive_failures + 1, :threshold),
                        cooldown_until = NOW() + make_interval(secs => :openDurationSeconds),
                        half_open_probe_until = NULL,
                        updated_at = NOW()
                    WHERE id = :endpointId
                      AND circuit_state = 'HALF_OPEN'
                    """;
            int updated = jdbc.update(sql, new MapSqlParameterSource()
                    .addValue("endpointId", endpointId)
                    .addValue("threshold", threshold)
                    .addValue("openDurationSeconds", openDurationSeconds));
            if (updated > 0) {
                metrics.recordCircuitTransition(CircuitState.OPEN);
            }
            return;
        }

        String sql = """
                UPDATE endpoints
                SET consecutive_failures = consecutive_failures + 1,
                    circuit_state = CASE
                        WHEN consecutive_failures + 1 >= :threshold THEN 'OPEN'
                        ELSE 'CLOSED'
                    END,
                    cooldown_until = CASE
                        WHEN consecutive_failures + 1 >= :threshold
                            THEN NOW() + make_interval(secs => :openDurationSeconds)
                        ELSE NULL
                    END,
                    half_open_probe_until = NULL,
                    updated_at = NOW()
                WHERE id = :endpointId
                  AND circuit_state = 'CLOSED'
                RETURNING circuit_state
                """;
        List<String> states = jdbc.queryForList(sql, new MapSqlParameterSource()
                .addValue("endpointId", endpointId)
                .addValue("threshold", threshold)
                .addValue("openDurationSeconds", openDurationSeconds), String.class);
        if (!states.isEmpty() && CircuitState.OPEN.name().equals(states.getFirst())) {
            metrics.recordCircuitTransition(CircuitState.OPEN);
        }
    }
}
